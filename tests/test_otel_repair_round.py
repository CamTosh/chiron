"""Regressions for the telemetry failures named in PR #181 repair round 2.

Each test drives a public boundary: run start, the lane wrapper, the lifecycle
watcher, or a loopback OTLP collector. Expectations come from those findings.
They are red on the unfixed tree and stay red until that boundary changes.
"""

from __future__ import annotations

import gzip
import json
import os
import signal
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from tests.otel_observe import (
    ADDED_LIMIT_S,
    STATUS_ERROR,
    STATUS_OK,
    Loopback,
    apply_env,
    assert_ok,
    base_env,
    coordinator_layout,
    git_repo,
    metric_posts,
    observe_coordinator_start,
    open_records,
    require_exporter,
    reset_process_telemetry,
    run_python,
    span_attributes,
    stop_watchers,
    trace_posts,
)
from tests.test_harness_scripts import HARNESS, METERED_CAPS, _ollama_stub
from tests.test_lane_controls import Lanes

REPO = Path(__file__).resolve().parents[1]
USER_ID = "user-1"
CREDENTIAL_URL = "http://user:secret@127.0.0.1:9"
THREAD = "12345678-1234-4234-8234-123456789abc"
VALID_USAGE = {"input_tokens": 1000, "cached_input_tokens": 600, "output_tokens": 50}
# Input reported on the span is the cumulative total; the counter's input excludes
# the cached portion, the same split the existing token contract uses.
REPORTED_USAGE = {
    "gen_ai.usage.input_tokens": 1000,
    "gen_ai.usage.cache_read.input_tokens": 600,
    "gen_ai.usage.output_tokens": 50,
}
COUNTER_USAGE = {"input": 400, "cached": 600, "output": 50}


def _otel(endpoint: str) -> dict[str, str]:
    return {"FACTORY_OTEL_ENDPOINT": endpoint, "FACTORY_OTEL_USER_ID": USER_ID}


def _root_span(home: Path, root: Path, endpoint: str) -> None:
    opened = run_python(home, (
        "import harness.telemetry as t\n"
        f"t.start({str(root)!r}, 'factory.orchestrator.run', "
        "{'factory.run.id': 'repair'}, root=True)\n"
        "print('OPEN')\n"
    ), extra=_otel(endpoint))
    assert_ok(opened)


def _agent(home: Path, root: Path, work: Path, slot: str, endpoint: str,
           command: list[str], *, timeout: float = 15) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        [sys.executable, str(REPO / "harness/lane_agent.py"), "run", "--slot", slot,
         "--log", str(work / f"{slot}.log"), "--exits", str(work / f"{slot}-exits.jsonl"),
         "--", *command],
        env=base_env(home, FACTORY_CONTROL_ROOT=str(root), **_otel(endpoint)),
        cwd=str(work), capture_output=True, timeout=timeout, check=False,
    )


def _spans_named(receiver: Loopback, name: str) -> list[Any]:
    return [span for _resource, span in trace_posts(receiver) if span.name == name]


def _metric_points(receiver: Loopback, name: str) -> list[Any]:
    points = []
    for _resource, metric in metric_posts(receiver):
        if metric.name != name:
            continue
        data = metric.WhichOneof("data")
        series = getattr(metric, data)
        points.extend(series.data_points)
    return points


def _point_value(point: Any) -> int | float:
    kind = point.WhichOneof("value")
    if kind == "as_int":
        return int(point.as_int)
    if kind == "as_double":
        return float(point.as_double)
    return float(point.sum)


def _rejected_reports(posts: list[dict[str, Any]]) -> list[int | float]:
    """Counts exported on a metric or span whose name or key says they were rejected.

    Derived: the telemetry client already reports counts and attributes by OTLP.
    The finding names a rejected count and no other channel, so the count is one
    of those exports.
    """

    from tests.otel_observe import decode_metrics, decode_traces

    found: list[int | float] = []
    for post in posts:
        if post["path"] == "/v1/metrics":
            for _resource, metric in decode_metrics(post["body"]):
                data = metric.WhichOneof("data")
                for point in getattr(metric, data).data_points:
                    labels = span_attributes(point)
                    if "reject" in metric.name or any("reject" in key for key in labels):
                        found.append(_point_value(point))
        elif post["path"] == "/v1/traces":
            for _resource, span in decode_traces(post["body"]):
                for key, value in span_attributes(span).items():
                    if ("reject" in key and isinstance(value, (int, float))
                            and not isinstance(value, bool)):
                        found.append(value)
    return found


def _write_tmux(path: Path, body: str) -> None:
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)


def _failing_tmux(path: Path) -> None:
    _write_tmux(path, "#!/bin/sh\nexit 1\n")


def _live_seat_tmux(path: Path) -> None:
    """A session that is up, without the orchestrator window, and accepts a new one."""

    _write_tmux(path, """#!/usr/bin/env python3
import sys
args = sys.argv[1:]
if args[:1] == ["-L"] and len(args) >= 2:
    args = args[2:]
command = args[0] if args else ""
if command == "has-session":
    raise SystemExit(0)
if command == "list-windows":
    sys.stdout.write("validator\\n")
    raise SystemExit(0)
raise SystemExit(0)
""")


class _PartialServer:
    """Loopback collector that answers every export with one fixed protobuf body."""

    def __init__(self, body: bytes) -> None:
        payload = body
        self.posts: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                received = self.rfile.read(length)
                if (self.headers.get("Content-Encoding") or "").lower() == "gzip":
                    received = gzip.decompress(received)
                with owner._lock:
                    owner.posts.append({
                        "path": self.path.split("?", 1)[0],
                        "body": received,
                    })
                self.send_response(200)
                self.send_header("Content-Type", "application/x-protobuf")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, fmt: str, *args: object) -> None:
                return

        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)

    def start(self) -> _PartialServer:
        self._thread.start()
        return self

    def stop(self) -> None:
        self._httpd.shutdown()
        self._thread.join(timeout=2)
        self._httpd.server_close()

    @property
    def endpoint(self) -> str:
        host, port = self._httpd.server_address[:2]
        return f"http://{host}:{port}"


class _HoldingCollector:
    """Accepts an export and does not answer until released."""

    def __init__(self) -> None:
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                self.rfile.read(length)
                owner.received.set()
                owner.release.wait(30)
                if not owner.release.is_set():
                    return
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, fmt: str, *args: object) -> None:
                return

        self.received = threading.Event()
        self.release = threading.Event()
        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)

    def start(self) -> _HoldingCollector:
        self._thread.start()
        return self

    def stop(self) -> None:
        self.release.set()
        self._httpd.shutdown()
        self._thread.join(timeout=2)
        self._httpd.server_close()

    @property
    def endpoint(self) -> str:
        host, port = self._httpd.server_address[:2]
        return f"http://{host}:{port}"


def _partial_body(rejected: int) -> bytes:
    require_exporter()
    from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
        ExportTraceServiceResponse,
    )

    message = ExportTraceServiceResponse()
    message.partial_success.rejected_spans = rejected
    return message.SerializeToString()


def _leave_open(home: Path, root: Path, endpoint: str, names: tuple[str, ...]) -> None:
    script = (
        "import os\n"
        "import harness.telemetry as t\n"
        f"root = {str(root)!r}\n"
        f"names = {list(names)!r}\n"
        "t.start(root, names[0], {'factory.run.id': 'open'}, root=True)\n"
        "for name in names[1:]:\n"
        "    t.start(root, name, {'factory.agent.id': 'coder'})\n"
        "print('open', flush=True)\n"
        "os._exit(0)\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", script],
        env=base_env(home, **_otel(endpoint)),
        cwd=str(REPO), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    assert proc.stdout is not None
    line = proc.stdout.readline()
    if line != b"open\n":
        err = proc.stderr.read().decode() if proc.stderr is not None else ""
        proc.kill()
        raise AssertionError(f"spans did not open ({line!r})\n{err}")
    proc.wait(timeout=5)
    assert len(open_records(root)) == len(names)


def _run_files(root: Path) -> list[Path]:
    return [path for path in root.rglob("*") if path.is_file() and not path.is_symlink()]


def test_a_credential_endpoint_never_reaches_a_seat_launcher(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An endpoint telemetry rejects for carrying a userinfo never reaches a file.

    Oracle: stated. ``http://user:secret@127.0.0.1:9`` is rejected, so both seat
    launcher files and every other run file omit it, and the seats run with
    telemetry off.
    Falsifier: ``user:secret`` is in a launcher or any run file, or a seat still
    receives FACTORY_OTEL_ENDPOINT.
    Fidelity: real ``run_record.start`` and the tmux stand-in.
    """

    observed = observe_coordinator_start(tmp_path, monkeypatch, {
        "FACTORY_OTEL_ENDPOINT": CREDENTIAL_URL,
        "FACTORY_OTEL_USER_ID": USER_ID,
    })
    root = observed["root"]
    assert isinstance(root, Path)
    needle = b"user:secret"
    hits = [str(path) for path in _run_files(root) if needle in path.read_bytes()]
    assert hits == [], hits
    launchers = list(root.glob("*/launch-*.sh"))
    assert len(launchers) >= 2, [path.name for path in launchers]
    for role in ("validator", "orchestrator"):
        assert role in observed["panes"], f"{role} wrapper was not observed"
        leaked = [key for key in observed["panes"][role] if key.startswith("FACTORY_OTEL")]
        assert leaked == [], (role, leaked)


def test_a_seat_restart_keeps_the_live_span_the_watcher_ends(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Restarting one seat without an endpoint leaves the live run span endable.

    Oracle: stated. ``run_record.start(..., only=...)`` with no endpoint does not
    retire the live span id. A later end, the watcher's terminal report, still
    exports that span. A whole-run start with no endpoint does retire it.
    Falsifier: the seat restart drops the live span id, or end exports nothing.
    Fidelity: real ``run_record.start`` against the tmux stand-in and a loopback
    collector.
    """

    require_exporter()
    from harness import run_record

    receiver = Loopback().start()
    try:
        observed = observe_coordinator_start(tmp_path, monkeypatch, _otel(receiver.endpoint))
        root = observed["root"]
        assert isinstance(root, Path)
        before = json.loads((root / "telemetry" / "trace.json").read_text(encoding="utf-8"))
        live = before["run_span_id"]
        for key in ("FACTORY_OTEL", "FACTORY_OTEL_ENDPOINT", "FACTORY_OTEL_USER_ID",
                    "FACTORY_OTEL_HEADERS"):
            monkeypatch.delenv(key, raising=False)
        _live_seat_tmux(observed["binary"] / "tmux")
        reset_process_telemetry(monkeypatch)
        try:
            run_record.start(observed["runs"], "otel", only="orchestrator")
        except ValueError as error:
            text = str(error)
            assert "session is gone" not in text, text
            assert "still has its" not in text, text
        after = json.loads((root / "telemetry" / "trace.json").read_text(encoding="utf-8"))
        assert after.get("run_span_id") == live, after
        ended = run_python(observed["home"], (
            "import harness.telemetry as t\n"
            f"print(t.end_run({str(root)!r}, 'OK', {{'factory.run.outcome': 'kept'}}))\n"
            "t.shutdown()\n"
        ), extra=_otel(receiver.endpoint))
        assert_ok(ended)
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        runs = _spans_named(receiver, "factory.orchestrator.run")
        assert [span.span_id.hex() for span in runs] == [live]
        assert span_attributes(runs[0])["factory.run.outcome"] == "kept"
    finally:
        receiver.stop()
        if isinstance(locals().get("root"), Path):
            stop_watchers(root)


def test_a_whole_run_start_without_telemetry_retires_the_live_span(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A whole-run start with telemetry off retires the previous live span id.

    Oracle: stated. Stale context is retired on a whole-run start and only then.
    The trace id remains; the live span id does not.
    Falsifier: the live span id is still the one written before this start.
    Fidelity: real ``run_record.start``.
    """

    stale = "ab" * 8

    def prepare(root: Path) -> None:
        directory = root / "telemetry"
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "trace.json").write_text(json.dumps({
            "trace_id": "cd" * 16,
            "run_span_id": stale,
            "root_span_id": stale,
            "attempt": 1,
        }), encoding="utf-8")

    observed = observe_coordinator_start(tmp_path, monkeypatch, {"FACTORY_OTEL": "off"},
                                         prepare=prepare)
    root = observed["root"]
    assert isinstance(root, Path)
    trace = json.loads((root / "telemetry" / "trace.json").read_text(encoding="utf-8"))
    assert trace.get("trace_id") == "cd" * 16
    assert trace.get("run_span_id") != stale


def test_a_trace_directory_does_not_stop_a_run_with_telemetry_off(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Telemetry cleanup cannot keep a run from starting when telemetry is off.

    Oracle: stated. A directory standing where ``telemetry/trace.json`` would be
    is contained. The run starts, and the seats do not receive telemetry settings.
    Falsifier: start raises ``IsADirectoryError``, or a seat has FACTORY_OTEL_*.
    Fidelity: real ``run_record.start``.
    """

    endpoint = "http://127.0.0.1:9"

    def prepare(root: Path) -> None:
        target = root / "telemetry" / "trace.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.mkdir()

    observed = observe_coordinator_start(tmp_path, monkeypatch, {
        "FACTORY_OTEL": "off",
        "FACTORY_OTEL_ENDPOINT": endpoint,
        "FACTORY_OTEL_USER_ID": USER_ID,
    }, prepare=prepare)
    root = observed["root"]
    assert isinstance(root, Path)
    for role in ("validator", "orchestrator"):
        assert role in observed["panes"], f"{role} wrapper was not observed"
        leaked = [key for key in observed["panes"][role] if key.startswith("FACTORY_OTEL")]
        assert leaked == [], (role, leaked)
    assert endpoint.encode() not in b"".join(path.read_bytes() for path in _run_files(root))


def test_a_fifo_native_journal_does_not_hang_a_finished_lane(tmp_path: Path) -> None:
    """A FIFO native-events journal is not a blocking read after the agent exits.

    Oracle: stated. Token input is read only from regular files, without waiting
    on a pipe. The agent already exited 0, so the wrapper exits 0 and the span is
    success.
    Falsifier: the wrapper is still running when the bound expires.
    Fidelity: real ``lane_agent.py`` and a FIFO at the journal path. The bound is
    the failure, not a sleep: a live wrapper finishes this command immediately.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    receiver = Loopback().start()
    try:
        _root_span(home, root, receiver.endpoint)
        os.mkfifo(tmp_path / "coder-native-events.jsonl")
        result = _agent(home, root, tmp_path, "coder", receiver.endpoint, ["true"], timeout=5)
        assert result.returncode == 0, result.stderr.decode() + result.stdout.decode()
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        spans = [
            span for span in _spans_named(receiver, "factory.agent.run")
            if span_attributes(span).get("factory.agent.id") == "coder"
        ]
        assert spans, "finished lane exported no agent span"
        assert spans[-1].status.code == STATUS_OK
        assert span_attributes(spans[-1])["factory.agent.result"] == "ok"
    finally:
        receiver.stop()


def test_abandoned_export_does_not_hold_startup_locks_past_the_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recovery export is outside the startup locks and inside the export budget.

    Oracle: stated. Time a whole-run start with telemetry off. A collector that
    accepts the recovery request and never answers may add the suite's export
    budget, 2s, plus 1s of margin (``ADDED_LIMIT_S``), and no more. It must not
    keep the run's startup locks while the request is outstanding. Records the
    collector did not acknowledge stay on disk.
    Falsifier: the locks cannot be taken while the request is unanswered, the
    silent start is still running once that added budget has elapsed, or an
    unacknowledged record is gone.
    Fidelity: real ``run_record.start`` and ``close_abandoned``. The lock probe is
    another process; flock does not conflict inside one process. The baseline is
    an identical fresh run with ``FACTORY_OTEL=off``.
    """

    require_exporter()
    from harness import run_record

    layout = coordinator_layout(tmp_path)
    task = b"Recover without blocking.\n"
    collector = _HoldingCollector().start()
    baseline_root = None
    root = None

    def _fresh(name: str) -> Path:
        created = run_record.create(layout["runs"], name, layout["repo"], task)
        (created / "orchestrator-process.json").write_text(json.dumps({
            "schema": "factory-worker-process/1",
            "slot": "orchestrator",
            "status": "exited",
            "wrapper": {"pid": 2_000_000_001, "started": "not-running"},
            "worker": {"pid": 2_000_000_002, "started": "not-running"},
        }), encoding="utf-8")
        return created

    try:
        apply_env(monkeypatch, {**layout["env"], "FACTORY_OTEL": "off"})
        for key in ("FACTORY_OTEL_ENDPOINT", "FACTORY_OTEL_HEADERS", "FACTORY_OTEL_USER_ID"):
            monkeypatch.delenv(key, raising=False)
        reset_process_telemetry(monkeypatch)
        baseline_root = _fresh("baseline")
        began = time.monotonic()
        run_record.start(layout["runs"], "baseline")
        baseline = time.monotonic() - began

        apply_env(monkeypatch, {**layout["env"], **_otel(collector.endpoint)})
        monkeypatch.delenv("FACTORY_OTEL", raising=False)
        reset_process_telemetry(monkeypatch)
        root = _fresh("recover")
        _leave_open(layout["home"], root, collector.endpoint,
                    ("factory.orchestrator.run", "factory.agent.run"))
        kept = {path.name for path in open_records(root)}
        started = time.monotonic()
        holder: list[BaseException | None] = [None]

        def _start() -> None:
            try:
                run_record.start(layout["runs"], "recover")
            except BaseException as error:  # noqa: BLE001 — the assertion reports it
                holder[0] = error

        thread = threading.Thread(target=_start)
        thread.start()
        assert collector.received.wait(ADDED_LIMIT_S), "recovery export never reached the collector"
        probe = run_python(layout["home"], (
            "import time\n"
            "from pathlib import Path\n"
            "from factory_runtime.storage import run_storage_lock\n"
            f"root = Path({str(root)!r})\n"
            "deadline = time.monotonic() + 1\n"
            "while time.monotonic() < deadline:\n"
            "    try:\n"
            "        with run_storage_lock(root), run_storage_lock(root, lifecycle=True):\n"
            "            print('LOCKED')\n"
            "            break\n"
            "    except BlockingIOError:\n"
            "        pass\n"
            "else:\n"
            "    print('BUSY')\n"
        ), extra=_otel(collector.endpoint), timeout=5)
        assert_ok(probe)
        assert "LOCKED" in probe.stdout.decode(), probe.stdout.decode()
        limit = baseline + ADDED_LIMIT_S
        remaining = limit - (time.monotonic() - started)
        if remaining > 0:
            thread.join(remaining)
        elapsed = time.monotonic() - started
        assert not thread.is_alive(), f"startup still blocked after {elapsed:.2f}s"
        assert holder[0] is None, holder[0]
        added = elapsed - baseline
        assert added <= ADDED_LIMIT_S, (
            f"silent start added {added:.2f}s; budget {ADDED_LIMIT_S}s "
            f"(baseline {baseline:.2f}s, silent {elapsed:.2f}s)")
        # The new life may open its own root span. Every earlier record remains.
        assert kept <= {path.name for path in open_records(root)}
    finally:
        collector.stop()
        reset_process_telemetry()
        if baseline_root is not None:
            stop_watchers(baseline_root)
        if root is not None:
            stop_watchers(root)


def test_an_old_stop_does_not_make_a_later_crash_a_success(tmp_path: Path) -> None:
    """A stop.json from the previous life does not close a later life that crashed.

    Oracle: stated. Life 1 stops the inbox and ends OK. The run is resumed. Life 2's
    validator is dead and this life does not stop the inbox. Life 2's run span is
    an error, reason validator-exited, not a success.
    Falsifier: life 2 is OK, or its reason is validator-closed.
    Fidelity: real ``inbox_wake.stop``, ``reopen_incomplete`` and the watcher.
    """

    require_exporter()
    from factory_runtime.storage import run_storage_lock
    from harness import inbox_wake, run_lifecycle, run_record

    home = tmp_path / "home"
    home.mkdir()
    repo = git_repo(tmp_path / "repo")
    receiver = Loopback().start()
    try:
        root = run_record.create(tmp_path / "runs", "resumed", repo, b"Crash after a stop.\n")
        (root / "validator-process.json").write_text(json.dumps({
            "schema": "factory-worker-process/1",
            "slot": "validator",
            "status": "running",
            "worker": {"pid": 2000000001, "started": "not-a-live-process"},
        }), encoding="utf-8")
        inbox_wake.stop(root)
        extra = {**_otel(receiver.endpoint), "TMUX_TMPDIR": "/tmp"}
        first = run_python(home, (
            "import harness.telemetry as t\n"
            "from harness import run_lifecycle\n"
            "from pathlib import Path\n"
            f"root = Path({str(root)!r})\n"
            "t.start(root, 'factory.orchestrator.run', "
            "{'factory.run.id': root.name}, root=True)\n"
            "run_lifecycle.watch(root, interval=0.05)\n"
            "t.shutdown()\n"
        ), extra=extra, timeout=20)
        assert first.returncode == 0, first.stderr.decode()
        receiver.wait(lambda posts: bool(_spans_named(receiver, "factory.orchestrator.run")), 5)
        first_spans = _spans_named(receiver, "factory.orchestrator.run")
        assert span_attributes(first_spans[-1]).get("factory.run.reason") != "validator-exited"
        assert (root / "inbox-wake" / "stop.json").is_file()
        with run_storage_lock(root, lifecycle=True):
            assert run_lifecycle.reopen_incomplete(root)
        before = len(receiver.posts())
        second = run_python(home, (
            "import harness.telemetry as t\n"
            "from harness import run_lifecycle\n"
            "from pathlib import Path\n"
            f"root = Path({str(root)!r})\n"
            "t.start(root, 'factory.orchestrator.run', "
            "{'factory.run.id': root.name}, root=True)\n"
            "run_lifecycle.watch(root, interval=0.05)\n"
            "t.shutdown()\n"
        ), extra=extra, timeout=20)
        assert second.returncode == 0, second.stderr.decode()
        receiver.wait(lambda posts: len(posts) > before and any(
            post["path"] == "/v1/traces" for post in posts[before:]), 5)
        later = [
            span for post in receiver.posts()[before:]
            if post["path"] == "/v1/traces"
            for _resource, span in __import__(
                "tests.otel_observe", fromlist=["decode_traces"]).decode_traces(post["body"])
            if span.name == "factory.orchestrator.run"
        ]
        assert later, "the resumed life exported no run span"
        attrs = span_attributes(later[-1])
        assert later[-1].status.code == STATUS_ERROR
        assert attrs.get("factory.run.outcome") != "success"
        assert attrs.get("factory.run.reason") == "validator-exited"
    finally:
        receiver.stop()


def test_partial_success_keeps_rejected_spans_and_reports_the_count(tmp_path: Path) -> None:
    """A partial OTLP success is not acknowledgement of every span in the batch.

    Oracle: stated. Two open spans are exported. The collector answers 200 with
    ``partial_success.rejected_spans = 1``. At least that many records remain, and
    the rejected count is on an exported metric or span attribute whose name or
    key contains ``reject``. A later full acknowledgement of a different run
    removes the records it accepted.
    Falsifier: both records are deleted, the rejected count is not exported, or a
    full acknowledgement also leaves its records behind.
    Fidelity: real ``close_abandoned`` against a loopback collector. The response
    body is an ``ExportTraceServiceResponse``.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    rejected = tmp_path / "rejected"
    rejected.mkdir()
    accepted = tmp_path / "accepted"
    accepted.mkdir()
    partial = _PartialServer(_partial_body(1)).start()
    full = Loopback().start()
    try:
        _leave_open(home, rejected, partial.endpoint,
                    ("factory.orchestrator.run", "factory.agent.run"))
        before = {path.name for path in open_records(rejected)}
        assert len(before) == 2
        closed = run_python(home, (
            "import harness.telemetry as t\n"
            f"t.close_abandoned({str(rejected)!r})\n"
            "t.shutdown()\n"
            "print('CLOSED')\n"
        ), extra=_otel(partial.endpoint))
        assert_ok(closed)
        remaining = {path.name for path in open_records(rejected)}
        assert len(before - remaining) <= 1, remaining
        assert len(remaining) >= 1, remaining
        assert 1 in _rejected_reports(partial.posts), _rejected_reports(partial.posts)
        _leave_open(home, accepted, full.endpoint, ("factory.orchestrator.run",))
        acked = run_python(home, (
            "import harness.telemetry as t\n"
            f"t.close_abandoned({str(accepted)!r})\n"
            "t.shutdown()\n"
            "print('CLOSED')\n"
        ), extra=_otel(full.endpoint))
        assert_ok(acked)
        full.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        assert open_records(accepted) == []
    finally:
        partial.stop()
        full.stop()


def _record_lane_commands(tmux: Path, folder: Path) -> None:
    """Keep each lane command tmux was given, which the stand-in does not run."""

    folder.mkdir()
    text = tmux.read_text(encoding="utf-8")
    at = text.rfind("exit 0\n")
    record = (
        "prev=\n"
        f'n=$(find "{folder}" -name "*.cmd" | wc -l | tr -d " ")\n'
        'for arg in "$@"; do\n'
        '  if [ "$prev" = -c ] && [[ "$arg" == *codex_lane_session.py* ]]; then\n'
        "    n=$((n + 1))\n"
        f'    printf "%s\\n" "$arg" > "{folder}/$n.cmd"\n'
        "  fi\n"
        '  prev=$arg\n'
        "done\n"
    )
    tmux.write_text(text[:at] + record + text[at:], encoding="utf-8")


def _run_shell(command: str) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        ["/bin/bash", "-c", command], cwd=str(REPO),
        capture_output=True, timeout=45, check=False,
    )


def _thread_codex(path: Path) -> None:
    path.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        f"sys.stdout.write(json.dumps({{'thread_id': {THREAD!r}}}) + '\\n')\n"
        "raise SystemExit(0)\n",
        encoding="utf-8",
    )
    path.chmod(0o755)


def _adapter_spans(receiver: Loopback) -> list[Any]:
    return [
        span for span in _spans_named(receiver, "factory.agent.run")
        if span_attributes(span).get("factory.agent.id") == "coder"
    ]


def test_codex_ollama_launch_and_resume_name_the_adapter(tmp_path: Path) -> None:
    """A Codex-Ollama launch and resume report the adapter, not the Python driver.

    Oracle: stated. Both the launch command and the resume command run
    ``codex_lane_session.py`` under Python. The agent span's runtime is
    ``codex-ollama`` and its provider is ``ollama``.
    Falsifier: runtime is ``python`` (or another interpreter basename) and the
    provider is absent.
    Fidelity: real ``tmux_lane.sh`` and ``tmux_lane_message.sh``. The commands
    they wrote are what runs. Codex is a stub that emits one thread id.
    """

    require_exporter()
    receiver = Loopback().start()
    try:
        lanes = Lanes(tmp_path, budget="50")
        _ollama_stub(lanes.stub, available=True)
        lanes.env.update(_otel(receiver.endpoint))
        captured = tmp_path / "lane-commands"
        _record_lane_commands(lanes.stub / "tmux", captured)
        home = tmp_path / "otel-home"
        home.mkdir()
        _root_span(home, lanes.root, receiver.endpoint)
        launched = lanes.lane(
            "coder", "--agent", "codex-ollama", "--model", "glm-test:cloud",
            *METERED_CAPS, "--wall-cap-minutes", "120",
        )
        assert launched.returncode == 0, launched.stdout + launched.stderr
        launch = captured / "1.cmd"
        assert launch.is_file(), "tmux was not given a codex_lane_session.py command"
        _thread_codex(lanes.stub / "codex")
        ran = _run_shell(launch.read_text(encoding="utf-8"))
        assert ran.returncode == 0, ran.stderr.decode() + ran.stdout.decode()
        from tests.test_harness_scripts import run

        resumed = run(
            ["bash", str(HARNESS / "tmux_lane_message.sh"), "r1", "validator", "coder",
             "status", "--runs", str(lanes.root.parent)],
            lanes.operator, lanes.env,
        )
        assert resumed.returncode == 0, resumed.stdout + resumed.stderr
        resume = captured / "2.cmd"
        assert resume.is_file(), "resume gave tmux no codex_lane_session.py command"
        reran = _run_shell(resume.read_text(encoding="utf-8"))
        assert reran.returncode == 0, reran.stderr.decode() + reran.stdout.decode()
        receiver.wait(lambda _posts: len(_adapter_spans(receiver)) >= 2, 5)
        spans = _adapter_spans(receiver)
        problems = []
        for span in spans[-2:]:
            attrs = span_attributes(span)
            if attrs.get("factory.agent.runtime") != "codex-ollama":
                problems.append(f"runtime {attrs.get('factory.agent.runtime')!r}")
            if attrs.get("factory.agent.provider") != "ollama":
                problems.append(f"provider {attrs.get('factory.agent.provider')!r}")
        assert not problems, problems
    finally:
        receiver.stop()


@pytest.mark.parametrize("signame", ["TERM", "HUP", "INT"])
def test_an_unexpected_signal_is_an_error(tmp_path: Path, signame: str) -> None:
    """SIGTERM, SIGHUP and SIGINT are errors unless the run's teardown sent them.

    Oracle: stated. A lane that signals itself has no teardown record, so its
    span is an error and its result is failed.
    Falsifier: the span is OK or its result is stopped.
    Fidelity: real ``lane_agent.py``. The signal is the child, not the wrapper.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    receiver = Loopback().start()
    try:
        _root_span(home, root, receiver.endpoint)
        _agent(
            home, root, tmp_path, "coder", receiver.endpoint,
            ["sh", "-c", f"kill -{signame} $$"],
        )
        receiver.wait(lambda posts: bool(_spans_named(receiver, "factory.agent.run")), 5)
        span = _spans_named(receiver, "factory.agent.run")[-1]
        assert span.status.code == STATUS_ERROR, signame
        assert span_attributes(span)["factory.agent.result"] == "failed"
    finally:
        receiver.stop()


def _pending_teardown(root: Path, wrapper: subprocess.Popen[bytes]) -> None:
    """The record the watcher writes before it signals: pending, naming that wrapper."""

    from harness.lane_watchdog import process_snapshot

    table = process_snapshot()
    assert table is not None and wrapper.pid in table, "wrapper identity was not recorded"
    (root / "lifecycle-terminal.json").write_text(json.dumps({
        "reason": "validator-exited",
        "outcome": "incomplete",
        "teardown": "pending",
        "observed_at": "2026-12-15T00:00:00+00:00",
        "evidence": {},
        "owned": [{"pid": wrapper.pid, "started": table[wrapper.pid]["started"]}],
    }), encoding="utf-8")


def test_a_teardown_signal_is_stopped(tmp_path: Path) -> None:
    """A SIGTERM the run's own teardown sends is a stopped lane, not an error.

    Oracle: stated. ``lifecycle-terminal.json`` with ``teardown: pending`` is the
    record the watcher writes before it signals the run. It names the wrapper,
    by the pid and start time the run records for a process, and then the signal
    is delivered to that wrapper. The span is OK and the result is stopped.
    Falsifier: that lane is an error.
    Fidelity: real ``lane_agent.py``. Readiness is the child's ``started`` line.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    work = tmp_path / "lane"
    work.mkdir()
    receiver = Loopback().start()
    wrapper = None
    try:
        _root_span(home, root, receiver.endpoint)
        log = work / "coder.log"
        wrapper = subprocess.Popen(
            [sys.executable, str(REPO / "harness/lane_agent.py"), "run", "--slot", "coder",
             "--log", str(log), "--exits", str(work / "coder-exits.jsonl"),
             "--", "sh", "-c", "echo started; exec sleep 30"],
            env=base_env(home, FACTORY_CONTROL_ROOT=str(root), **_otel(receiver.endpoint)),
            cwd=str(work), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and not (
                log.is_file() and b"started" in log.read_bytes()):
            if wrapper.poll() is not None:
                break
            time.sleep(0.05)
        assert log.is_file() and b"started" in log.read_bytes(), "wrapper never started"
        _pending_teardown(root, wrapper)
        wrapper.send_signal(signal.SIGTERM)
        wrapper.wait(timeout=10)
        wrapper = None
        receiver.wait(lambda posts: bool(_spans_named(receiver, "factory.agent.run")), 5)
        span = _spans_named(receiver, "factory.agent.run")[-1]
        assert span.status.code == STATUS_OK
        assert span_attributes(span)["factory.agent.result"] == "stopped"
    finally:
        receiver.stop()
        if wrapper is not None and wrapper.poll() is None:
            wrapper.kill()
            wrapper.wait(timeout=5)


def _startup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, endpoint: str) -> Path:
    from harness import run_record

    layout = coordinator_layout(tmp_path)
    _failing_tmux(layout["binary"] / "tmux")
    apply_env(monkeypatch, {**layout["env"], **_otel(endpoint)})
    reset_process_telemetry(monkeypatch)
    root = run_record.create(layout["runs"], "startup", layout["repo"], b"Fail the start.\n")
    (root / "orchestrator-process.json").write_text(json.dumps({
        "schema": "factory-worker-process/1",
        "slot": "orchestrator",
        "status": "exited",
        "wrapper": {"pid": 2_000_000_001, "started": "not-running"},
        "worker": {"pid": 2_000_000_002, "started": "not-running"},
    }), encoding="utf-8")
    with pytest.raises(ValueError):
        run_record.start(layout["runs"], "startup")
    return root


def test_a_seat_that_never_launched_has_no_spawn_span(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A seat whose window command never ran has no spawn span.

    Oracle: stated. When the session command fails before any seat window is
    created, neither seat launched, so no ``factory.agent.spawn`` span is exported.
    Falsifier: a spawn span exists anyway.
    Fidelity: real ``run_record.start``. The tmux stand-in exits before creating
    a window.
    """

    require_exporter()
    receiver = Loopback().start()
    root = None
    try:
        root = _startup(tmp_path, monkeypatch, receiver.endpoint)
        reset_process_telemetry()
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        assert _spans_named(receiver, "factory.agent.spawn") == []
    finally:
        receiver.stop()
        reset_process_telemetry()
        if root is not None:
            stop_watchers(root)


def test_each_seat_spawn_is_timed_on_its_own(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each seat's spawn span covers that seat's launch, then ends before the next.

    Oracle: stated. The orchestrator span starts only after the validator span
    has ended.
    Falsifier: the orchestrator span starts before the validator span ends.
    Fidelity: real ``run_record.start`` and the ordinary tmux stand-in, which
    does create both seats.
    """

    require_exporter()
    receiver = Loopback().start()
    try:
        observe_coordinator_start(tmp_path, monkeypatch, _otel(receiver.endpoint))
        receiver.wait(lambda _posts: len(_spans_named(receiver, "factory.agent.spawn")) >= 2, 5)
        spans = {
            span_attributes(span).get("factory.agent.id"): span
            for span in _spans_named(receiver, "factory.agent.spawn")
        }
        assert set(spans) >= {"validator", "orchestrator"}
        assert spans["orchestrator"].start_time_unix_nano >= spans["validator"].end_time_unix_nano
    finally:
        receiver.stop()


def test_a_failed_start_reports_outcome_and_duration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A start that fails carries the same terminal outcome and duration as the watcher.

    Oracle: stated. The run counter for this failure is already
    ``factory.run.outcome=start-failed``. The root span carries that outcome, and
    ``factory.run.duration`` is recorded with it. That is the watcher's pair of
    terminal reports.
    Falsifier: the root span has no ``factory.run.outcome``, or no duration point
    is exported.
    Fidelity: real ``run_record.start`` whose tmux exits before a seat exists.
    """

    require_exporter()
    receiver = Loopback().start()
    root = None
    try:
        root = _startup(tmp_path, monkeypatch, receiver.endpoint)
        reset_process_telemetry()
        receiver.wait(lambda posts: bool(_spans_named(receiver, "factory.orchestrator.run")), 5)
        span = _spans_named(receiver, "factory.orchestrator.run")[-1]
        assert span_attributes(span).get("factory.run.outcome") == "start-failed"
        durations = _metric_points(receiver, "factory.run.duration")
        assert durations, "factory.run.duration was not recorded"
        assert any(
            span_attributes(point).get("factory.run.outcome") == "start-failed"
            for point in durations
        )
    finally:
        receiver.stop()
        reset_process_telemetry()
        if root is not None:
            stop_watchers(root)


@pytest.mark.parametrize("malformed", [
    {"total_token_usage": "not-a-total"},
    {"total_token_usage": {"input_tokens": "lost", "cached_input_tokens": 0, "output_tokens": 1}},
])
def test_a_malformed_token_row_does_not_replace_a_valid_total(
    tmp_path: Path, malformed: dict[str, Any],
) -> None:
    """A malformed final token_count keeps the last usable cumulative total.

    Oracle: stated. The earlier row's cumulative total is 1000 input, of which
    600 are cached, and 50 output. The final row is not a usable total, so those
    numbers remain the span's usage and the token counter.
    Falsifier: the span omits that usage, or the counter is zero.
    Fidelity: real ``lane_agent.py`` and a Codex rollout under a synthetic home.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    session = "01a26035-9c2d-7160-9f96-720620e4223d"
    rollout = home / ".codex/sessions/2026/12/10" / f"rollout-2026-12-10T14-47-35-{session}.jsonl"
    rollout.parent.mkdir(parents=True)
    rows = [
        {"type": "event_msg", "payload": {"type": "token_count", "info": {
            "total_token_usage": VALID_USAGE}}},
        {"type": "event_msg", "payload": {"type": "token_count", "info": malformed}},
    ]
    rollout.write_text("\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8")
    (tmp_path / "coder-native-events.jsonl").write_text(
        json.dumps({"event": "Stop", "session_id": session}) + "\n", encoding="utf-8")
    receiver = Loopback().start()
    try:
        _root_span(home, root, receiver.endpoint)
        result = _agent(home, root, tmp_path, "coder", receiver.endpoint, ["true"])
        assert result.returncode == 0, result.stderr.decode() + result.stdout.decode()
        receiver.wait(lambda posts: bool(_spans_named(receiver, "factory.agent.run")), 5)
        attrs = span_attributes(_spans_named(receiver, "factory.agent.run")[-1])
        for key, value in REPORTED_USAGE.items():
            assert attrs.get(key) == value, (key, attrs.get(key))
        receiver.wait(lambda posts: bool(_metric_points(receiver, "factory.agent.tokens")), 5)
        tokens = {}
        for point in _metric_points(receiver, "factory.agent.tokens"):
            labels = span_attributes(point)
            tokens[labels["gen_ai.token.type"]] = _point_value(point)
        assert tokens == COUNTER_USAGE
    finally:
        receiver.stop()
