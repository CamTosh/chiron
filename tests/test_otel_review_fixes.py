"""Observable contracts for the PR #181 review fixes (TOOL-1342).

Oracle: stated. Each expectation is the behaviour the fixed code must have, not a
reading of the current implementation. The outcome is what a loopback collector
receives, or the label on an exported counter. A double's call log is not the
evidence.

These tests fail on the unfixed tree. That failure is the negative control.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from harness.lane_dialogue import plan_message, record_delivery
from tests.otel_observe import (
    STATUS_ERROR,
    STATUS_OK,
    Loopback,
    assert_ok,
    base_env,
    coordinator_layout,
    decode_metrics,
    decode_traces,
    git_repo,
    metric_posts,
    observe_coordinator_start,
    require_exporter,
    run_python,
    span_attributes,
    trace_posts,
)

REPO = Path(__file__).resolve().parents[1]
# Input excludes cached input, the same accounting the token counter already uses.
# Life 2's cumulative transcript minus life 1's is the tokens added this life.
_LIFE1 = {"input_tokens": 1000, "cached_input_tokens": 600, "output_tokens": 50}
_LIFE2 = {"input_tokens": 1500, "cached_input_tokens": 800, "output_tokens": 90}
_LIFE1_REPORTED = {"input": 400, "cached": 600, "output": 50}
_LIFE2_ADDED = {"input": 300, "cached": 200, "output": 40}


def _seed_trace(home: Path, root: Path, endpoint: str) -> None:
    home.mkdir(parents=True, exist_ok=True)
    result = run_python(home, (
        "import harness.telemetry as t\n"
        f"t.start({str(root)!r}, 'factory.orchestrator.run', {{}}, root=True)\n"
        f"t.end_run({str(root)!r})\n"
    ), extra={"FACTORY_OTEL_ENDPOINT": endpoint, "FACTORY_OTEL_USER_ID": "user-1"})
    assert_ok(result)


def _run_wrapper(
    env: dict[str, str], work: Path, slot: str, *, run_root: Path | None = None,
) -> subprocess.CompletedProcess[bytes]:
    work.mkdir(parents=True, exist_ok=True)
    argv = [
        sys.executable, str(REPO / "harness/lane_agent.py"), "run", "--slot", slot,
        "--log", str(work / "lane.log"), "--exits", str(work / "exits.jsonl"),
    ]
    if run_root is not None:
        argv.extend(["--run-root", str(run_root)])
    argv.extend(["--", "true"])
    return subprocess.run(
        argv, env=env, cwd=str(work), capture_output=True, timeout=30, check=False)


def _review(root: Path, lane: str, verdict: str, *, deliver: bool) -> None:
    row = plan_message(
        root, sender="validator", lane=lane, message_kind="progress-review",
        text=f"FACTORY_REVIEW verdict={verdict}\nChecked against the task.",
        basis="the task's required behaviour", authority="task-specification")
    if deliver:
        record_delivery(
            root, message_id=str(row["message_id"]), thread_id=str(uuid.uuid4()),
            transport="resume")


def _age_earlier_life(root: Path) -> None:
    """Move the earlier life's journal timestamps out of this life.

    The dialogue clock records whole seconds. A fixed past instant cannot fall
    inside the root span this test opens afterwards.
    """

    path = root / "dialogue" / "journal.jsonl"
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]
    for row in rows:
        row["ts"] = "2020-01-01T00:00:00+00:00"
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


def _report(home: Path, root: Path) -> None:
    # No endpoint in this process: the run end adopts the one the run recorded.
    result = run_python(home, (
        "from pathlib import Path\n"
        "from harness import run_lifecycle\n"
        f"run_lifecycle._report(Path({str(root)!r}), "
        "{'outcome': 'ci-green', 'reason': 'checks-green'})\n"
    ), extra={"FACTORY_OTEL_USER_ID": "user-1"})
    assert_ok(result)


def _open_root(home: Path, root: Path, endpoint: str) -> None:
    result = run_python(home, (
        "import harness.telemetry as t\n"
        f"t.start({str(root)!r}, 'factory.orchestrator.run', {{}}, root=True)\n"
    ), extra={"FACTORY_OTEL_ENDPOINT": endpoint, "FACTORY_OTEL_USER_ID": "user-1"})
    assert_ok(result)


def _token_points(receiver: Loopback, start: int) -> dict[str, int]:
    totals: dict[str, int] = {}
    for post in receiver.posts()[start:]:
        if post["path"] != "/v1/metrics":
            continue
        for _resource, metric in decode_metrics(post["body"]):
            if metric.name != "factory.agent.tokens":
                continue
            for point in metric.sum.data_points:
                kind = span_attributes(point).get("gen_ai.token.type")
                if isinstance(kind, str):
                    totals[kind] = point.as_int
    return totals


def _rollout(path: Path, totals: list[dict[str, int]]) -> None:
    lines = [json.dumps({"type": "event_msg", "payload": {
        "type": "token_count", "info": {"total_token_usage": total}}}) for total in totals]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _lane(
    home: Path, root: Path, work: Path, slot: str, extra: dict[str, str], command: list[str],
    *, session_file: Path | None = None, terminal: bool = False,
) -> subprocess.CompletedProcess[bytes]:
    argv = [
        sys.executable, str(REPO / "harness/lane_agent.py"), "run", "--slot", slot,
        "--log", str(work / f"{slot}.log"), "--exits", str(work / f"{slot}-exits.jsonl"),
    ]
    if session_file is not None:
        argv.extend(["--session-file", str(session_file)])
    if terminal:
        argv.append("--terminal")
    argv.append("--")
    argv.extend(command)
    return subprocess.run(
        argv, env=base_env(home, FACTORY_CONTROL_ROOT=str(root), **extra), cwd=str(work),
        capture_output=True, timeout=30, check=False)


def test_a_run_resumed_with_telemetry_off_exports_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run started again with FACTORY_OTEL=off exports nothing from a cleared shell.

    Oracle: stated. An earlier life had telemetry on and left ``telemetry/trace.json``
    naming a collector. The run is started again through ``run_record.start`` with
    FACTORY_OTEL=off. A seat wrapper and a lane wrapper then start from an agent's
    cleared shell: no FACTORY_OTEL* variable is set. The collector receives nothing
    from that resume.
    Falsifier: either wrapper adopts the endpoint the earlier life recorded and posts.
    Fidelity: the trace file is written by a real telemetry-on life. The resume is
    real ``run_record.start`` after the incomplete-run terminal that start reopens.
    The wrappers are real ``lane_agent.py`` processes.
    """

    require_exporter()
    receiver = Loopback().start()
    try:
        def prepare(root: Path) -> None:
            _seed_trace(tmp_path / "seed-home", root, receiver.endpoint)
            receiver.wait(lambda _posts: len(trace_posts(receiver)) >= 1, 5)
            trace = json.loads((root / "telemetry" / "trace.json").read_text(encoding="utf-8"))
            assert trace.get("endpoint") == receiver.endpoint
            # The terminal the public start path reopens: this start is a resume.
            (root / "lifecycle-terminal.json").write_text(json.dumps({
                "reason": "validator-exited",
                "outcome": "incomplete",
                "teardown": "stopped",
                "observed_at": "2026-12-04T20:39:21.880639+00:00",
                "evidence": {},
                "owned": [],
            }), encoding="utf-8")

        observed = observe_coordinator_start(tmp_path / "resume", monkeypatch, {
            "FACTORY_OTEL": "off",
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
            "FACTORY_OTEL_USER_ID": "user-1",
        }, prepare=prepare)
        root = observed["root"]
        assert isinstance(root, Path)
        before = len(receiver.posts())
        home = tmp_path / "cleared-home"
        home.mkdir()
        # A seat learns its run from FACTORY_CONTROL_ROOT. A lane learns it from
        # --run-root. Neither environment carries a FACTORY_OTEL* variable.
        seat_env = base_env(home, FACTORY_CONTROL_ROOT=str(root))
        lane_env = base_env(home)
        for env in (seat_env, lane_env):
            assert [key for key in env if key.startswith("FACTORY_OTEL")] == []
        seat = _run_wrapper(seat_env, tmp_path / "seat", "validator")
        assert seat.returncode == 0, seat.stderr.decode() + seat.stdout.decode()
        lane = _run_wrapper(lane_env, tmp_path / "lane", "coder", run_root=root)
        assert lane.returncode == 0, lane.stderr.decode() + lane.stdout.decode()
        try:
            receiver.wait(lambda posts: len(posts) > before, 2)
        except AssertionError:
            arrived: list[str] = []
        else:
            arrived = [str(post["path"]) for post in receiver.posts()[before:]]
        assert arrived == [], arrived
    finally:
        receiver.stop()


def _header_carried(posts: list[dict[str, object]]) -> bool:
    for post in posts:
        headers = post["headers"]
        assert isinstance(headers, dict)
        if any("operator-secret" in str(value) for value in headers.values()):
            return True
    return False


def test_headers_are_not_sent_to_an_endpoint_taken_from_trace_json(tmp_path: Path) -> None:
    """Operator headers never ride an endpoint an agent wrote into trace.json.

    Oracle: stated. Headers come from ``~/.harness/secrets/FACTORY_OTEL_HEADERS`` or
    from FACTORY_OTEL_HEADERS. They are sent to an endpoint the operator configured.
    A child span that adopts a different http endpoint from trace.json, under that
    file's run_span_id, does not put the headers on a request to it.
    Falsifier: the operator's collector never sees the header, the adopted collector
    sees no request (the adoption path did not run), or that request carries the header.
    Fidelity: real telemetry export to loopback collectors. No SDK double.
    """

    require_exporter()
    secret_value = "x-factory-auth=operator-secret"
    problems: list[str] = []
    operator = Loopback().start()
    try:
        home = tmp_path / "operator" / "home"
        home.mkdir(parents=True)
        root = tmp_path / "operator" / "run"
        root.mkdir()
        result = run_python(home, (
            "import harness.telemetry as t\n"
            f"t.start({str(root)!r}, 'factory.orchestrator.run', {{}}, root=True)\n"
            "t.count('factory.runs', attributes={'factory.run.event': 'started'})\n"
            f"t.end_run({str(root)!r})\n"
        ), extra={
            "FACTORY_OTEL_ENDPOINT": operator.endpoint,
            "FACTORY_OTEL_HEADERS": secret_value,
            "FACTORY_OTEL_USER_ID": "user-1",
        })
        assert_ok(result)
        operator.wait(lambda posts: bool(posts), 5)
        if not _header_carried(operator.posts()):
            problems.append("operator-configured collector did not receive the header")
    finally:
        operator.stop()

    for name in ("secrets-file", "environment"):
        home = tmp_path / name / "home"
        home.mkdir(parents=True)
        root = tmp_path / name / "run"
        root.mkdir()
        extra: dict[str, str] = {"FACTORY_OTEL_USER_ID": "user-1"}
        if name == "secrets-file":
            secret = home / ".harness" / "secrets" / "FACTORY_OTEL_HEADERS"
            secret.parent.mkdir(parents=True)
            secret.write_text(secret_value + "\n", encoding="utf-8")
            secret.chmod(0o600)
        else:
            extra["FACTORY_OTEL_HEADERS"] = secret_value
        adopted = Loopback().start()
        try:
            (root / "telemetry").mkdir(parents=True)
            (root / "telemetry" / "trace.json").write_text(json.dumps({
                "trace_id": "cd" * 16,
                "run_span_id": "ab" * 8,
                "endpoint": adopted.endpoint,
                "user_id": "user-1",
                "attributes": {},
            }), encoding="utf-8")
            result = run_python(home, (
                "import harness.telemetry as t\n"
                f"span = t.start({str(root)!r}, 'factory.agent.run', {{}}, root=False)\n"
                "assert span, 'child span was not opened from trace.json'\n"
                f"assert t.end({str(root)!r}, span) is not None\n"
            ), extra=extra)
            assert_ok(result)
            try:
                adopted.wait(lambda posts: bool(posts), 5)
            except AssertionError as error:
                problems.append(f"{name}: {error}")
                continue
            if _header_carried(adopted.posts()):
                problems.append(f"{name}: adopted endpoint received the header")
        finally:
            adopted.stop()
    assert problems == [], problems


def _secret(home: Path, name: str, value: str) -> None:
    path = home / ".harness" / "secrets" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(value + "\n", encoding="utf-8")
    path.chmod(0o600)


def _trace_names(root: Path, endpoint: str) -> None:
    (root / "telemetry").mkdir(parents=True, exist_ok=True)
    (root / "telemetry" / "trace.json").write_text(json.dumps({
        "trace_id": "cd" * 16,
        "run_span_id": "ab" * 8,
        "endpoint": endpoint,
        "user_id": "user-1",
        "attributes": {},
    }), encoding="utf-8")


def _wait_posts(receiver: Loopback, timeout: float) -> list[dict[str, object]]:
    try:
        receiver.wait(lambda posts: bool(posts), timeout)
    except AssertionError:
        return []
    return receiver.posts()


def test_a_cleared_lane_sends_headers_only_to_the_configured_endpoint(tmp_path: Path) -> None:
    """A lane with no FACTORY_OTEL* variables sends headers only to the operator endpoint.

    Oracle: stated. The operator can name the endpoint in
    ``~/.harness/secrets/FACTORY_OTEL_ENDPOINT``; a trailing slash is not part of it.
    The lane starts from a cleared shell and HOME is a synthetic home. It learns the
    run's endpoint from ``trace.json``. When that name is the endpoint the file
    configures, the lane's request to it carries the headers. When ``trace.json``
    names a different endpoint than ``FACTORY_OTEL_ENDPOINT`` or than that file, the
    different endpoint gets no request carrying the headers, and the configured
    collector still receives them.
    Falsifier: the matching collector never sees the header, so the lane's spans are
    lost, or the other endpoint receives a request that carries the header.
    Fidelity: real ``lane_agent.py`` and loopback collectors. The shell is
    ``base_env`` of the synthetic home, not the parent process environment.
    """

    require_exporter()
    secret_value = "x-factory-auth=operator-secret"
    problems: list[str] = []

    # The file's trailing slash is ignored, so trace.json names the endpoint it configures.
    matched = Loopback().start()
    try:
        home = tmp_path / "match" / "home"
        home.mkdir(parents=True)
        root = tmp_path / "match" / "run"
        root.mkdir()
        _secret(home, "FACTORY_OTEL_ENDPOINT", matched.endpoint + "/")
        _secret(home, "FACTORY_OTEL_HEADERS", secret_value)
        _trace_names(root, matched.endpoint)
        env = base_env(home)
        assert [key for key in env if key.startswith("FACTORY_OTEL")] == []
        ran = _run_wrapper(env, tmp_path / "match" / "work", "coder", run_root=root)
        assert ran.returncode == 0, ran.stderr.decode() + ran.stdout.decode()
        posts = _wait_posts(matched, 5)
        if not _header_carried(posts):
            problems.append("secrets endpoint matching trace.json received no header")
    finally:
        matched.stop()

    # trace.json names somewhere else. The file's collector must still get the spans.
    configured = Loopback().start()
    other = Loopback().start()
    try:
        home = tmp_path / "file-differs" / "home"
        home.mkdir(parents=True)
        root = tmp_path / "file-differs" / "run"
        root.mkdir()
        _secret(home, "FACTORY_OTEL_ENDPOINT", configured.endpoint + "/")
        _secret(home, "FACTORY_OTEL_HEADERS", secret_value)
        _trace_names(root, other.endpoint)
        env = base_env(home)
        assert [key for key in env if key.startswith("FACTORY_OTEL")] == []
        ran = _run_wrapper(env, tmp_path / "file-differs" / "work", "coder", run_root=root)
        assert ran.returncode == 0, ran.stderr.decode() + ran.stdout.decode()
        if _header_carried(_wait_posts(other, 2)):
            problems.append("secrets file: the other endpoint received the header")
        if not _header_carried(_wait_posts(configured, 5)):
            problems.append("secrets file: configured endpoint received no header")
    finally:
        configured.stop()
        other.stop()

    # Same rule for the environment value. The lane's shell carries that value and
    # nothing else under FACTORY_OTEL*; headers still come from the synthetic home.
    configured = Loopback().start()
    other = Loopback().start()
    try:
        home = tmp_path / "env-differs" / "home"
        home.mkdir(parents=True)
        root = tmp_path / "env-differs" / "run"
        root.mkdir()
        _secret(home, "FACTORY_OTEL_HEADERS", secret_value)
        _trace_names(root, other.endpoint)
        env = base_env(home, FACTORY_OTEL_ENDPOINT=configured.endpoint)
        assert [key for key in env if key.startswith("FACTORY_OTEL")] == ["FACTORY_OTEL_ENDPOINT"]
        ran = _run_wrapper(env, tmp_path / "env-differs" / "work", "coder", run_root=root)
        assert ran.returncode == 0, ran.stderr.decode() + ran.stdout.decode()
        if _header_carried(_wait_posts(other, 2)):
            problems.append("env endpoint: the other endpoint received the header")
        if not _header_carried(_wait_posts(configured, 5)):
            problems.append("env endpoint: configured endpoint received no header")
    finally:
        configured.stop()
        other.stop()
    assert problems == [], problems


def test_repository_counter_uses_the_folder_for_a_path_origin(tmp_path: Path) -> None:
    """A path or file:// origin labels factory.repository with the folder name.

    Oracle: stated. A filesystem path or ``file://`` origin uses the repository
    folder's name. An https or scp-style origin keeps owner/name.
    Derivation: the folder created here is ``booking``. The path origin's last
    two directories are ``acme/widget``, which is the label the unfixed naming
    produces and not the folder. Host URLs name ``wandercom/booking``.
    Falsifier: the counter's factory.repository label is ``acme/widget`` for a
    path origin, or the bare folder for a host URL.
    Fidelity: real ``git``, real ``repository_name``, real counter export.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    repo = tmp_path / "booking"
    subprocess.run(["git", "init", "-q", str(repo)], check=True, env=base_env(home))
    subprocess.run(
        ["git", "-C", str(repo), "remote", "add", "origin", "https://example.invalid/x/y.git"],
        check=True, env=base_env(home))
    path_origin = "/srv/acme/widget"
    expected = {
        path_origin: "booking",
        "file:///srv/acme/widget": "booking",
        "https://github.com/wandercom/booking.git": "wandercom/booking",
        "git@github.com:wandercom/booking.git": "wandercom/booking",
    }
    receiver = Loopback().start()
    try:
        got: dict[str, str | None] = {}
        for origin, label in expected.items():
            subprocess.run(
                ["git", "-C", str(repo), "remote", "set-url", "origin", origin],
                check=True, env=base_env(home))
            root = tmp_path / f"run-{len(got)}"
            root.mkdir()
            before = len(receiver.posts())
            result = run_python(home, (
                "import harness.telemetry as t\n"
                f"root = {str(root)!r}\n"
                f"name = t.repository_name({str(repo)!r})\n"
                "t.start(root, 'factory.orchestrator.run', "
                "{'factory.repository': name}, root=True)\n"
                "t.count('factory.runs', attributes={'factory.run.event': 'started'})\n"
                "t.end_run(root)\n"
            ), extra={"FACTORY_OTEL_ENDPOINT": receiver.endpoint,
                      "FACTORY_OTEL_USER_ID": "user-1"})
            assert_ok(result)
            receiver.wait(lambda posts, start=before: len(posts) > start, 5)
            found: list[str | None] = []
            for post in receiver.posts()[before:]:
                if post["path"] != "/v1/metrics":
                    continue
                for _resource, metric in decode_metrics(post["body"]):
                    if metric.name != "factory.runs":
                        continue
                    for point in metric.sum.data_points:
                        found.append(span_attributes(point).get("factory.repository"))
            got[origin] = found[-1] if found else None
            assert got[origin] == label, (origin, got[origin], label)
        assert got == expected
    finally:
        receiver.stop()


def test_role_instance_slots_report_role_and_model(tmp_path: Path) -> None:
    """Slots coder-2 and tester.q1 report coder/tester and the model on agent metrics.

    Oracle: stated. ``coder-2`` is a coder instance and ``tester.q1`` is a tester
    round. factory.agent.* counters carry that role and the role's model
    (FACTORY_CODER_MODEL / FACTORY_TESTER_MODEL).
    Falsifier: the counter is emitted with the role or the model absent, which is
    what a slot outside the four bare role names does today.
    Fidelity: real ``lane_agent.py run`` and a loopback collector.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    receiver = Loopback().start()
    extra = {"FACTORY_OTEL_ENDPOINT": receiver.endpoint, "FACTORY_OTEL_USER_ID": "user-1",
             "FACTORY_CODER_MODEL": "gpt-slot", "FACTORY_TESTER_MODEL": "claude-slot"}
    try:
        _open_root(home, root, receiver.endpoint)
        for slot, command in (("coder-2", ["true"]), ("tester.q1", ["true"])):
            ran = _lane(home, root, tmp_path, slot, extra, command)
            assert ran.returncode == 0, ran.stderr.decode() + ran.stdout.decode()
        receiver.wait(lambda _posts: any(
            metric.name == "factory.agent.runs" for _r, metric in metric_posts(receiver)), 5)
        found = set()
        for _resource, metric in metric_posts(receiver):
            if metric.name != "factory.agent.runs":
                continue
            for point in metric.sum.data_points:
                labels = span_attributes(point)
                found.add((labels.get("factory.agent.role"), labels.get("gen_ai.request.model")))
        assert found == {("coder", "gpt-slot"), ("tester", "claude-slot")}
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


def test_an_exception_before_exit_is_an_error_after_a_stopped_life(tmp_path: Path) -> None:
    """A life that raises before recording an exit is an error, even after SIGTERM.

    Oracle: stated. The previous life of the slot was stopped by the run's own
    teardown: ``lifecycle-terminal.json`` says teardown is pending and names
    that wrapper, by the pid and start time the run records for a process, and
    the wrapper then receives SIGTERM. This life raises before it records an exit
    code. The span for this life is an error, not a stop.
    Falsifier: the new span is OK with factory.agent.result ``stopped``, because
    the previous life's stop record was read as this life's outcome.
    Fidelity: real ``lane_agent.py`` twice against one exits journal. The second
    command is empty, which the wrapper rejects before it records an exit.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    receiver = Loopback().start()
    extra = {"FACTORY_OTEL_ENDPOINT": receiver.endpoint, "FACTORY_OTEL_USER_ID": "user-1"}
    try:
        _open_root(home, root, receiver.endpoint)
        # Teardown signals the wrapper. The child's own SIGTERM is a different record.
        log = tmp_path / "coder.log"
        exits = tmp_path / "coder-exits.jsonl"
        wrapper = subprocess.Popen(
            [sys.executable, str(REPO / "harness/lane_agent.py"), "run", "--slot", "coder",
             "--log", str(log), "--exits", str(exits), "--",
             "sh", "-c", "echo started; exec sleep 30"],
            env=base_env(home, FACTORY_CONTROL_ROOT=str(root), **extra),
            cwd=str(tmp_path), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        try:
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and not (
                    log.is_file() and b"started" in log.read_bytes()):
                if wrapper.poll() is not None:
                    break
                time.sleep(0.05)
            assert log.is_file() and b"started" in log.read_bytes(), "wrapper never started"
            _pending_teardown(root, wrapper)
            wrapper.send_signal(signal.SIGTERM)
            assert wrapper.wait(timeout=10) != 0
            last = json.loads(exits.read_text(encoding="utf-8").splitlines()[-1])
            assert last["stopped_by_signal"] is True
            second = _lane(home, root, tmp_path, "coder", extra, [])
            assert second.returncode != 0
            receiver.wait(lambda _posts: len([
                span for _r, span in trace_posts(receiver)
                if span.name == "factory.agent.run"
                and span_attributes(span).get("factory.agent.id") == "coder"
            ]) >= 2, 5)
            lives = [
                span for _resource, span in trace_posts(receiver)
                if span.name == "factory.agent.run"
                and span_attributes(span).get("factory.agent.id") == "coder"
            ]
            assert span_attributes(lives[0])["factory.agent.result"] == "stopped"
            assert lives[0].status.code == STATUS_OK
            assert span_attributes(lives[1])["factory.agent.result"] == "failed"
            assert lives[1].status.code == STATUS_ERROR
        finally:
            if wrapper.poll() is None:
                wrapper.kill()
                wrapper.wait(timeout=10)
    finally:
        receiver.stop()


def test_a_resumed_session_counts_only_tokens_added_this_life(tmp_path: Path) -> None:
    """factory.agent.tokens on a reused session counts only this life's increase.

    Oracle: stated, derived from the counter's existing input/cached/output
    accounting. Life 1's transcript total is 1000 input of which 600 are cached,
    and 50 output, so the counter is input 400, cached 600, output 50. Life 2's
    transcript total is 1500 / 800 / 90. This life added input 300, cached 200,
    output 40. The running total is not the counter.
    Falsifier: life 2's counter equals the transcript total (input 700, cached
    800, output 90).
    Fidelity: real ``lane_agent.py`` and a Codex transcript under a synthetic
    CODEX home. Both lives pass the same session file.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    session = "01a26035-9c2d-7160-9f96-720620e4223d"
    session_file = tmp_path / "coder-session-id"
    session_file.write_text(session + "\n", encoding="utf-8")
    rollout = home / ".codex/sessions/2026/12/10" / f"rollout-2026-12-10T14-47-35-{session}.jsonl"
    events = tmp_path / "coder-native-events.jsonl"
    events.write_text(json.dumps({"event": "Stop", "session_id": session}) + "\n", encoding="utf-8")
    receiver = Loopback().start()
    extra = {"FACTORY_OTEL_ENDPOINT": receiver.endpoint, "FACTORY_OTEL_USER_ID": "user-1",
             "FACTORY_CODER_MODEL": "gpt-x"}
    try:
        _open_root(home, root, receiver.endpoint)
        _rollout(rollout, [_LIFE1])
        first = _lane(home, root, tmp_path, "coder", extra, ["true"], session_file=session_file)
        assert first.returncode == 0, first.stderr.decode()
        receiver.wait(lambda _posts: any(
            metric.name == "factory.agent.tokens" for _r, metric in metric_posts(receiver)), 5)
        assert _token_points(receiver, 0) == _LIFE1_REPORTED
        before = len(receiver.posts())
        _rollout(rollout, [_LIFE1, _LIFE2])
        second = _lane(home, root, tmp_path, "coder", extra, ["true"], session_file=session_file)
        assert second.returncode == 0, second.stderr.decode()
        receiver.wait(lambda posts: len(posts) > before and any(
            metric.name == "factory.agent.tokens"
            for _r, metric in (
                item for post in posts[before:] if post["path"] == "/v1/metrics"
                for item in decode_metrics(post["body"])
            )), 5)
        assert _token_points(receiver, before) == _LIFE2_ADDED
    finally:
        receiver.stop()


def test_a_resumed_run_counts_only_reviews_delivered_this_life(tmp_path: Path) -> None:
    """A resumed run's end counts only reviews delivered during this life.

    Oracle: stated. One review was delivered in the earlier life. This life
    delivered one review and planned another that was never delivered. The end
    of this life reports factory.reviews and factory.run.review_rounds for the
    one delivery only.
    Falsifier: the end counts the earlier delivery, the undelivered plan, or both.
    Fidelity: real dialogue records and the run-end report that exports the span
    and the counters. Timestamps of the earlier life are in the past so they
    cannot sit inside this life.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    receiver = Loopback().start()
    endpoint = receiver.endpoint
    try:
        _open_root(home, root, endpoint)
        _review(root, "coder", "REDIRECT", deliver=True)
        _age_earlier_life(root)
        _report(home, root)
        _open_root(home, root, endpoint)
        _review(root, "tester", "ON_TRACK", deliver=True)
        _review(root, "coder", "REPAIR", deliver=False)
        before = len(receiver.posts())
        _report(home, root)
        receiver.wait(lambda posts: len(posts) > before and any(
            post["path"] == "/v1/traces" for post in posts[before:]), 5)
        runs = [
            span for _resource, span in trace_posts(receiver)
            if span.name == "factory.orchestrator.run"
        ]
        assert span_attributes(runs[-1])["factory.run.review_rounds"] == 1
        verdicts: dict[tuple[str, str], int] = {}
        rounds: list[float] = []
        for post in receiver.posts()[before:]:
            if post["path"] != "/v1/metrics":
                continue
            for _resource, metric in decode_metrics(post["body"]):
                points = (metric.sum.data_points if metric.WhichOneof("data") == "sum"
                          else metric.histogram.data_points)
                if metric.name == "factory.reviews":
                    for point in points:
                        labels = span_attributes(point)
                        verdicts[labels["factory.agent.role"], labels["factory.review.verdict"]] = (
                            point.as_int)
                if metric.name == "factory.run.review_rounds":
                    rounds.append(points[0].sum)
        assert verdicts == {("tester", "on_track"): 1}
        assert rounds == [1]
    finally:
        receiver.stop()


def _parentless(span: object) -> bool:
    parent = bytes(getattr(span, "parent_span_id", b""))
    return parent in (b"", bytes(8))


def _usage_line(total: dict) -> str:
    return json.dumps({"type": "event_msg", "payload": {
        "type": "token_count", "info": {"total_token_usage": total}}})


def _kill_open_spans(home: Path, root: Path, endpoint: str) -> list[str]:
    """Leave a root span and a child open, the way a hard kill does."""

    script = (
        "import sys\n"
        "import harness.telemetry as t\n"
        f"root = {str(root)!r}\n"
        "t.start(root, 'factory.orchestrator.run', {'factory.run.id': 'killed'}, root=True)\n"
        "t.start(root, 'factory.agent.run', {'factory.agent.id': 'coder'})\n"
        "print('open', flush=True)\n"
        "sys.stdin.read(1)\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", script],
        env=base_env(home, FACTORY_OTEL_ENDPOINT=endpoint, FACTORY_OTEL_USER_ID="user-1"),
        cwd=str(REPO), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    try:
        assert proc.stdout is not None
        line = proc.stdout.readline()
        if line != b"open\n":
            err = proc.stderr.read().decode() if proc.stderr is not None else ""
            raise AssertionError(f"spans did not open ({line!r})\n{err}")
        stems = sorted(
            path.stem for path in (root / "telemetry" / "open").glob("*.json")
            if len(path.stem) == 16)
        assert len(stems) == 2, stems
        return stems
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def _resume(home: Path, layout: dict, root: Path, endpoint: str, *, finish: bool
            ) -> subprocess.CompletedProcess[bytes]:
    lines = [
        "import harness.telemetry as t",
        "from harness import run_record",
        "from pathlib import Path",
        f"run_record.start(Path({str(layout['runs'])!r}), {root.name!r})",
    ]
    if finish:
        lines.append(f"t.end_run({str(root)!r}, 'OK', {{}})")
    lines.append("t.shutdown()")
    extra = dict(layout["env"])
    extra["FACTORY_OTEL_ENDPOINT"] = endpoint
    extra["FACTORY_OTEL_USER_ID"] = "user-1"
    return run_python(home, "\n".join(lines) + "\n", extra=extra, timeout=45)


@pytest.mark.parametrize("malformed", ["null-input", "bad-output"])
def test_a_zero_exit_stays_successful_when_usage_is_malformed(
    tmp_path: Path, malformed: str,
) -> None:
    """A lane that exits 0 stays successful when a usage row is malformed.

    Oracle: stated. The Codex transcript has a ``token_count`` row whose
    ``input_tokens`` is null, or another malformed usage row. The agent's exit
    code and result are unchanged: success, exit 0.
    Falsifier: the wrapper exits non-zero, or the agent span is error / failed,
    or its recorded exit code is not 0.
    Fidelity: real ``lane_agent.py`` and a Codex rollout under a synthetic home.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    session = "01a26035-9c2d-7160-9f96-720620e4223d"
    rollout = home / ".codex/sessions/2026/12/10" / f"rollout-2026-12-10T14-47-35-{session}.jsonl"
    valid = {"input_tokens": 10, "cached_input_tokens": 0, "output_tokens": 1}
    bad = ({"input_tokens": None, "cached_input_tokens": 0, "output_tokens": 1}
           if malformed == "null-input"
           else {"input_tokens": 10, "cached_input_tokens": 0, "output_tokens": "nope"})
    rollout.parent.mkdir(parents=True, exist_ok=True)
    rollout.write_text(_usage_line(valid) + "\n" + _usage_line(bad) + "\n", encoding="utf-8")
    events = tmp_path / "coder-native-events.jsonl"
    events.write_text(json.dumps({"event": "Stop", "session_id": session}) + "\n", encoding="utf-8")
    receiver = Loopback().start()
    extra = {"FACTORY_OTEL_ENDPOINT": receiver.endpoint, "FACTORY_OTEL_USER_ID": "user-1"}
    try:
        _open_root(home, root, receiver.endpoint)
        result = _lane(home, root, tmp_path, "coder", extra, ["true"])
        try:
            receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        except AssertionError as error:
            raise AssertionError(
                f"{malformed}: wrapper exit {result.returncode}; {error}\n"
                f"{result.stderr.decode()[:400]}"
            ) from None
        spans = [
            span for _resource, span in trace_posts(receiver) if span.name == "factory.agent.run"
        ]
        problems: list[str] = []
        if result.returncode != 0:
            problems.append(f"wrapper exit {result.returncode}, expected 0")
        if not spans:
            problems.append("no factory.agent.run span")
        else:
            attrs = span_attributes(spans[-1])
            if attrs.get("factory.agent.result") != "ok":
                problems.append(f"result {attrs.get('factory.agent.result')!r}")
            if attrs.get("factory.agent.exit_code") != 0:
                problems.append(f"exit_code {attrs.get('factory.agent.exit_code')!r}")
            if spans[-1].status.code != STATUS_OK:
                problems.append(f"status {spans[-1].status.code}")
        assert not problems, malformed + ": " + "; ".join(problems)
    finally:
        receiver.stop()


@pytest.mark.parametrize("seat", ["kickoff", "native"])
def test_stop_json_ends_the_run_span_ok(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, seat: str,
) -> None:
    """A Validator stop ends the run span OK for kickoff and native seats.

    Oracle: stated. The Validator closes the run by writing ``inbox-wake/stop.json``.
    ``factory.orchestrator.run`` ends OK. It is not ERROR and not ``validator-exited``.
    The same holds for a kickoff Validator and for any other Validator seat.
    Falsifier: the span is ERROR, or its reason or error type is validator-exited.
    Fidelity: real ``inbox_wake.stop`` and the lifecycle watcher. The native seat
    is a recorded worker that is not alive, so the watcher can decide.
    """

    require_exporter()
    # A pytest temp path is long enough that tmux reports "File name too long"
    # instead of a missing server, and the watcher then never decides.
    monkeypatch.setenv("TMUX_TMPDIR", "/tmp")
    monkeypatch.delenv("FACTORY_TMUX", raising=False)
    from harness import inbox_wake, run_lifecycle, run_record

    home = tmp_path / "home"
    home.mkdir()
    repo = git_repo(tmp_path / "repo")
    receiver = Loopback().start()
    try:
        root = run_record.create(tmp_path / "runs", "closed", repo, b"Stop the run.\n")
        if seat == "kickoff":
            run_lifecycle.record_validator_mode(root, "kickoff")
        (root / "validator-process.json").write_text(json.dumps({
            "schema": "factory-worker-process/1",
            "slot": "validator",
            "status": "running",
            "worker": {"pid": 2000000001, "started": "not-a-live-process"},
        }), encoding="utf-8")
        inbox_wake.stop(root)
        result = run_python(home, (
            "import harness.telemetry as t\n"
            "from harness import run_lifecycle\n"
            "from pathlib import Path\n"
            f"root = Path({str(root)!r})\n"
            "t.start(root, 'factory.orchestrator.run', "
            "{'factory.run.id': root.name}, root=True)\n"
            "run_lifecycle.watch(root, interval=0.05)\n"
            "t.shutdown()\n"
        ), extra={"FACTORY_OTEL_ENDPOINT": receiver.endpoint, "FACTORY_OTEL_USER_ID": "user-1"},
           timeout=20)
        assert result.returncode == 0, result.stderr.decode()
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        spans = [
            span for _resource, span in trace_posts(receiver)
            if span.name == "factory.orchestrator.run"
        ]
        assert spans, f"{seat}: stop did not end factory.orchestrator.run"
        attrs = span_attributes(spans[-1])
        problems: list[str] = []
        if spans[-1].status.code != STATUS_OK:
            problems.append(f"status {spans[-1].status.code}")
        if attrs.get("factory.run.reason") == "validator-exited":
            problems.append("reason validator-exited")
        if attrs.get("factory.error.type") == "validator-exited":
            problems.append("error type validator-exited")
        assert not problems, f"{seat}: " + "; ".join(problems)
    finally:
        receiver.stop()


def test_a_hard_kill_resume_has_one_root_lineage(tmp_path: Path) -> None:
    """A hard-killed run resumes as one lineage, with a retry span.

    Oracle: stated. The run is killed with no terminal record, then started
    again. The trace has one parentless ``factory.orchestrator.run``. A
    ``factory.retry`` span is exported. No abandoned span ends before it
    starts. The abandoned root does not end before its children.
    Falsifier: a second parentless run span, no retry span, an abandoned span
    whose end precedes its start, or an abandoned root that ends first.
    Fidelity: real ``run_record.start`` after a killed process left the spans
    open. Nothing writes ``lifecycle-terminal.json``.
    """

    require_exporter()
    layout = coordinator_layout(tmp_path)
    from harness import run_record

    receiver = Loopback().start()
    try:
        root = run_record.create(
            layout["runs"], "hard", layout["repo"], b"Resume a hard kill.\n")
        _kill_open_spans(layout["home"], root, receiver.endpoint)
        assert not (root / "lifecycle-terminal.json").exists()
        resumed = _resume(
            layout["home"], layout, root, receiver.endpoint, finish=True)
        assert resumed.returncode == 0, resumed.stderr.decode()
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        spans = [span for _resource, span in trace_posts(receiver)]
        runs = [span for span in spans if span.name == "factory.orchestrator.run"]
        parentless = [span for span in runs if _parentless(span)]
        abandoned = [
            span for span in spans
            if span_attributes(span).get("factory.error.type") == "abandoned"]
        problems: list[str] = []
        if len(parentless) != 1:
            problems.append(f"{len(parentless)} parentless factory.orchestrator.run spans")
        retries = [span for span in spans if span.name == "factory.retry"]
        if len(retries) != 1:
            problems.append(f"{len(retries)} factory.retry spans")
        for span in abandoned:
            if span.end_time_unix_nano < span.start_time_unix_nano:
                problems.append(f"{span.name} ends before it starts")
        roots = [span for span in abandoned if span.name == "factory.orchestrator.run"]
        children = [span for span in abandoned if span.name != "factory.orchestrator.run"]
        if not roots or not children:
            problems.append("abandoned root and its child were not both exported")
        elif roots[0].end_time_unix_nano < max(
                span.end_time_unix_nano for span in children):
            problems.append("abandoned root ends before a child")
        assert not problems, "\n".join(problems)
    finally:
        receiver.stop()


def test_unknown_review_verdict_is_counted_unknown(tmp_path: Path) -> None:
    """A progress review whose verdict is not a known one counts as unknown.

    Oracle: stated. Known review verdicts are on-track, redirect and repair.
    A delivered progress review with any other verdict text is counted with
    ``factory.review.verdict=unknown``. A known verdict delivered beside it
    keeps its own label.
    Falsifier: the unknown text is used as the label, or the review is dropped.
    Fidelity: real plan and delivery records, then the run-end report.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    receiver = Loopback().start()
    try:
        _open_root(home, root, receiver.endpoint)
        _review(root, "coder", "REDIRECT", deliver=True)
        _review(root, "tester", "WITHDRAWN", deliver=True)
        before = len(receiver.posts())
        _report(home, root)
        receiver.wait(lambda posts: len(posts) > before and any(
            post["path"] == "/v1/metrics" for post in posts[before:]), 5)
        verdicts: dict[tuple[str, str], int] = {}
        for post in receiver.posts()[before:]:
            if post["path"] != "/v1/metrics":
                continue
            for _resource, metric in decode_metrics(post["body"]):
                if metric.name != "factory.reviews":
                    continue
                for point in metric.sum.data_points:
                    labels = span_attributes(point)
                    verdicts[labels["factory.agent.role"], labels["factory.review.verdict"]] = (
                        point.as_int)
        assert verdicts == {("coder", "redirect"): 1, ("tester", "unknown"): 1}
    finally:
        receiver.stop()


def test_a_down_collector_keeps_abandoned_spans_for_one_later_export(
    tmp_path: Path,
) -> None:
    """Spans abandoned while the collector is down are exported once later.

    Oracle: stated. A resume while the collector is down keeps the abandoned
    spans. The next resume, with the collector up, exports each of them once.
    Falsifier: the down resume deletes the spans, or the later resume exports
    one of them more or less than once.
    Fidelity: two real ``run_record.start`` calls. The first names an endpoint
    that accepts no connection. The second names a live collector.
    """

    require_exporter()
    layout = coordinator_layout(tmp_path)
    from harness import run_record

    receiver = Loopback().start()
    try:
        root = run_record.create(
            layout["runs"], "kept", layout["repo"], b"Keep abandoned spans.\n")
        original = _kill_open_spans(layout["home"], root, receiver.endpoint)
        down = _resume(layout["home"], layout, root, "http://127.0.0.1:1", finish=False)
        remaining = {
            path.stem for path in (root / "telemetry" / "open").glob("*.json")
            if len(path.stem) == 16}
        problems: list[str] = []
        if down.returncode != 0:
            problems.append(f"down resume failed: {down.stderr.decode()[:400]}")
        missing = [span_id for span_id in original if span_id not in remaining]
        if missing:
            problems.append(f"down resume discarded abandoned spans: {missing}")
        before = len(receiver.posts())
        up = _resume(layout["home"], layout, root, receiver.endpoint, finish=False)
        if up.returncode != 0:
            problems.append(f"up resume failed: {up.stderr.decode()[:400]}")
        else:
            receiver.wait(
                lambda posts, start=before: len(posts) > start and any(
                    post["path"] == "/v1/traces" for post in posts[start:]), 5)
        exported: dict[str, int] = {span_id: 0 for span_id in original}
        for post in receiver.posts()[before:]:
            if post["path"] != "/v1/traces":
                continue
            for _resource, span in decode_traces(post["body"]):
                key = span.span_id.hex()
                if key in exported:
                    exported[key] += 1
        for span_id, count in exported.items():
            if count != 1:
                problems.append(f"{span_id} exported {count} times")
        assert not problems, "\n".join(problems)
    finally:
        receiver.stop()


def test_two_processes_carry_different_instance_ids(tmp_path: Path) -> None:
    """Two exporters for one user, version and repository differ by instance.

    Oracle: stated. Two processes exporting metrics for the same user, version
    and repository carry different ``service.instance.id`` resource attributes.
    Falsifier: the attribute is missing, or both processes carry the same one.
    Fidelity: two real telemetry processes, one collector, one repository.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    repo = git_repo(tmp_path / "booking")
    receiver = Loopback().start()
    extra = {"FACTORY_OTEL_ENDPOINT": receiver.endpoint, "FACTORY_OTEL_USER_ID": "user-1"}
    try:
        resources: list[dict] = []
        repositories: list[object] = []
        for index in (1, 2):
            root = tmp_path / f"run-{index}"
            root.mkdir()
            before = len(receiver.posts())
            result = run_python(home, (
                "import harness.telemetry as t\n"
                f"t.start({str(root)!r}, 'factory.orchestrator.run', "
                f"{{'factory.repository': {repo.name!r}}}, root=True)\n"
                "t.count('factory.runs', attributes={'factory.run.event': 'started'})\n"
                "t.shutdown()\n"
            ), extra=extra)
            assert_ok(result)
            receiver.wait(lambda posts, start=before: len(posts) > start and any(
                post["path"] == "/v1/metrics" for post in posts[start:]), 5)
            found = False
            for post in receiver.posts()[before:]:
                if post["path"] != "/v1/metrics":
                    continue
                for resource, metric in decode_metrics(post["body"]):
                    if metric.name != "factory.runs":
                        continue
                    resources.append(resource)
                    for point in metric.sum.data_points:
                        repositories.append(span_attributes(point).get("factory.repository"))
                    found = True
                    break
                if found:
                    break
        assert [row.get("factory.user.id") for row in resources] == ["user-1", "user-1"]
        assert resources[0].get("service.version") == resources[1].get("service.version")
        assert resources[0].get("service.version")
        assert repositories == [repo.name, repo.name]
        ids = [row.get("service.instance.id") for row in resources]
        assert len(set(ids)) == 2 and all(isinstance(item, str) and item for item in ids), ids
    finally:
        receiver.stop()


_TERMINAL_SESSION = "01a26035-9c2d-7160-9f96-720620e4223d"


def _codex_stub(path: Path, session: str | None, log: Path) -> None:
    """A Codex stand-in. Terminal mode has no hook file; the exit footer is the session.

    The wrapper does not copy a terminal agent's output into ``--log``; the
    agent keeps the pane. A real run's tmux ``pipe-pane`` writes that output
    into the log. This stand-in appends exactly the bytes it printed there.
    """

    if session is None:
        text = "codex: done\n"
    else:
        text = (
            "Token usage: total=105 input=100 output=5\n"
            f"To continue this session, run codex resume {session}\n"
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        f"#!{sys.executable}\n"
        "import sys\n"
        f"text = {text!r}\n"
        "sys.stdout.write(text)\n"
        "sys.stdout.flush()\n"
        f"with open({str(log)!r}, 'a', encoding='utf-8') as lane_log:\n"
        "    lane_log.write(text)\n"
        "raise SystemExit(0)\n",
        encoding="utf-8")
    path.chmod(0o755)


def _terminal_validator(
    home: Path, root: Path, work: Path, extra: dict[str, str], *, session: str | None,
) -> subprocess.CompletedProcess[bytes]:
    events = work / "validator-native-events.jsonl"
    assert not events.exists()
    _codex_stub(work / "bin" / "codex", session, work / "validator.log")
    env = {**extra, "PATH": os.pathsep.join((
        str(work / "bin"), os.environ.get("PATH", "/usr/bin:/bin")))}
    return _lane(home, root, work, "validator", env, ["codex"], terminal=True)


def _agent_result(receiver: Loopback, start: int) -> tuple[str | None, object, int | None]:
    spans = [
        span for _resource, span in (
            item for post in receiver.posts()[start:] if post["path"] == "/v1/traces"
            for item in decode_traces(post["body"]))
        if span.name == "factory.agent.run"
        and span_attributes(span).get("factory.agent.id") == "validator"
    ]
    if not spans:
        return None, None, None
    attrs = span_attributes(spans[-1])
    return (attrs.get("factory.agent.result"), spans[-1].status.code,
            attrs.get("factory.agent.exit_code"))


def test_a_terminal_validator_reports_tokens_from_the_codex_footer(tmp_path: Path) -> None:
    """A terminal-mode Validator reports tokens from Codex's exit footer.

    Oracle: stated. Terminal mode has no hook integration and no
    ``validator-native-events.jsonl``. The session id is only Codex's own
    exit summary in the lane log::

        Token usage: total=... input=... output=...
        To continue this session, run codex resume <session-uuid>

    The matching Codex transcript supplies the token counts.
    Falsifier: no ``factory.agent.tokens`` for that session, or the counts
    are not the transcript's.
    Fidelity: real ``lane_agent.py --terminal``. The events file is absent.
    The rollout is under a synthetic Codex home. Fidelity limit: the wrapper
    does not tee a terminal agent into ``--log``; tmux ``pipe-pane`` does.
    There is no pane here, so the stub appends exactly the footer it printed
    to the lane's ``--log``.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    rollout = (home / ".codex/sessions/2026/12/10"
               / f"rollout-2026-12-10T14-47-35-{_TERMINAL_SESSION}.jsonl")
    _rollout(rollout, [{"input_tokens": 100, "cached_input_tokens": 0, "output_tokens": 5}])
    receiver = Loopback().start()
    extra = {"FACTORY_OTEL_ENDPOINT": receiver.endpoint, "FACTORY_OTEL_USER_ID": "user-1",
             "FACTORY_VALIDATOR_MODEL": "gpt-validator"}
    try:
        _open_root(home, root, receiver.endpoint)
        result = _terminal_validator(
            home, root, tmp_path / "with-footer", extra, session=_TERMINAL_SESSION)
        assert result.returncode == 0, result.stderr.decode()
        work = tmp_path / "with-footer"
        assert not (work / "validator-native-events.jsonl").exists()
        log = (work / "validator.log").read_text(encoding="utf-8")
        assert f"codex resume {_TERMINAL_SESSION}" in log
        receiver.wait(lambda posts: any(
            span.name == "factory.agent.run" for _r, span in (
                item for post in posts if post["path"] == "/v1/traces"
                for item in decode_traces(post["body"]))), 5)
        assert _token_points(receiver, 0) == {"input": 100, "output": 5}
    finally:
        receiver.stop()


def test_a_terminal_validator_without_a_footer_reports_no_tokens(tmp_path: Path) -> None:
    """No Codex footer means no tokens, and the lane result stays a success.

    Oracle: stated. The same terminal Validator, with the transcript present
    and no exit footer, reports no ``factory.agent.tokens``. Exit code and
    result stay success.
    Falsifier: a token point is exported, or the result or exit code changes.
    Fidelity: the events file is absent. The stub exits 0 without the footer.
    The same stand-in appends that output to ``--log``; the text has no
    session footer.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    rollout = (home / ".codex/sessions/2026/12/10"
               / f"rollout-2026-12-10T14-47-35-{_TERMINAL_SESSION}.jsonl")
    _rollout(rollout, [{"input_tokens": 100, "cached_input_tokens": 0, "output_tokens": 5}])
    receiver = Loopback().start()
    extra = {"FACTORY_OTEL_ENDPOINT": receiver.endpoint, "FACTORY_OTEL_USER_ID": "user-1",
             "FACTORY_VALIDATOR_MODEL": "gpt-validator"}
    try:
        _open_root(home, root, receiver.endpoint)
        result = _terminal_validator(home, root, tmp_path / "no-footer", extra, session=None)
        assert result.returncode == 0, result.stderr.decode()
        receiver.wait(lambda posts: any(
            span.name == "factory.agent.run" for _r, span in (
                item for post in posts if post["path"] == "/v1/traces"
                for item in decode_traces(post["body"]))), 5)
        verdict, status, exit_code = _agent_result(receiver, 0)
        assert _token_points(receiver, 0) == {}
        assert verdict == "ok"
        assert exit_code == 0
        assert status == STATUS_OK
    finally:
        receiver.stop()
