"""Independent tests for the optional OpenTelemetry client (TOOL-1340).

Oracles are the task contract, not an implementation. Each test names the claim
it covers and the broken behavior that turns it red. Authority is normative
unless a test says otherwise.

A1, A2 and A9 run whether or not the exporter packages are installed. Tests that
decode OTLP or require an enabled exporter skip only when that distribution is
absent; against this baseline they fail at import of ``harness.telemetry``,
which is the negative control.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import time
import tomllib
from pathlib import Path

import pytest

from tests.otel_observe import (
    ADDED_LIMIT_S,
    DELTA,
    HARD_CAP_S,
    STATUS_ERROR,
    STATUS_OK,
    Blackhole,
    Loopback,
    apply_env,
    assert_ok,
    assert_resource,
    base_env,
    coordinator_layout,
    header_value,
    json_ints,
    metric_posts,
    open_records,
    require_exporter,
    reset_process_telemetry,
    run_python,
    span_attributes,
    span_strings,
    stderr_lines,
    stop_watchers,
    trace_posts,
    value_matches,
)

REPO = Path(__file__).resolve().parents[1]
HEADER = "X-Factory-Token"
SENTINEL = "header-sentinel-not-in-records"
USER_ID = "otel-user-4c1e"


DARK = r"""
import os, sys
from pathlib import Path

connects = []
imports = []

def hook(event, args):
    if event == "socket.connect":
        connects.append(1)
    elif event == "import":
        name = args[0]
        if name == "opentelemetry" or name.startswith("opentelemetry."):
            imports.append(name)

sys.addaudithook(hook)
if os.environ.get("BLOCK_OTEL") == "1":
    class _Block:
        def find_spec(self, fullname, path, target=None):
            if fullname == "opentelemetry" or fullname.startswith("opentelemetry."):
                raise ModuleNotFoundError(fullname)
            return None
    sys.meta_path.insert(0, _Block())

import harness.telemetry as telemetry
expect = os.environ.get("EXPECT_ENABLED") == "1"
assert telemetry.enabled() is expect, telemetry.enabled()
with telemetry.span("factory.probe", {"factory.probe": "dark"}):
    pass
telemetry.count("factory.probe.invocations")
telemetry.record_span("factory.probe", 1, 2, {"factory.probe": "dark"}, status="OK")
telemetry.shutdown()
if os.environ.get("DELETE_LEFTOVER") == "1":
    root = Path(os.environ["RUN_ROOT"])
    directory = root / "telemetry" / "open"
    directory.mkdir(parents=True)
    leftover = directory / "0123456789abcdef.json"
    leftover.write_text("{}", encoding="utf-8")
    telemetry.close_abandoned(root)
    assert not leftover.exists()
loaded = [
    name for name in sys.modules
    if name == "opentelemetry" or name.startswith("opentelemetry.")
]
print(f"IMPORTS {len(imports)}")
print(f"LOADED {len(loaded)}")
print(f"CONNECTS {len(connects)}")
print("PROBE_OK")
"""

CALLS = r"""
import os, sys
import harness.telemetry as telemetry
print("ENABLED" if telemetry.enabled() else "DISABLED")
mode = os.environ["PROBE"]
if mode == "signals":
    with telemetry.span("factory.work", {"factory.command": "run", "factory.exit_code": 0}):
        pass
    telemetry.count("factory.cli.invocations", 3, {"factory.command": "run"})
elif mode == "error":
    from pathlib import Path
    root = Path(os.environ["RUN_ROOT"])
    try:
        with telemetry.span("factory.work", {"factory.command": "run"}, run_root=root):
            raise RuntimeError("probe-boom")
    except RuntimeError as exc:
        if str(exc) != "probe-boom":
            raise SystemExit(f"exception changed: {exc!r}")
        print("PROPAGATED")
    else:
        raise SystemExit("exception swallowed")
    directory = root / "telemetry" / "open"
    left = list(directory.glob("*.json")) if directory.exists() else []
    if left:
        raise SystemExit(f"open record survived a finished span: {left}")
elif mode == "record":
    telemetry.record_span(
        "factory.finished", 10, 25, {"factory.command": "run"}, status="OK")
    telemetry.record_span("factory.failed", 30, 40, {"factory.command": "run"})
elif mode == "enabled-only":
    pass
else:
    raise SystemExit(f"unknown probe {mode}")
telemetry.shutdown()
print("PROBE_OK")
"""

HOLD = r"""
import sys
from pathlib import Path
import harness.telemetry as telemetry
root = Path(sys.argv[1])
with telemetry.span("factory.held", {"factory.probe": "open-span"}, run_root=root):
    sys.stdout.buffer.write(b"inside\n")
    sys.stdout.buffer.flush()
    sys.stdin.buffer.read(1)
sys.stdout.buffer.write(b"after\n")
sys.stdout.buffer.flush()
"""


def _dark(tmp_path: Path, extra: dict[str, str]) -> subprocess.CompletedProcess[bytes]:
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    merged = {"RUN_ROOT": str(root), **extra}
    return run_python(home, DARK, extra=merged, timeout=20)


def _dark_ok(tmp_path: Path, extra: dict[str, str]) -> str:
    return assert_ok(_dark(tmp_path, extra))


def _distribution_names(requirements: list[str]) -> set[str]:
    import re

    names = set()
    for requirement in requirements:
        base = requirement.split("[", 1)[0]
        names.add(re.split(r"[<>=!;\s]", base, maxsplit=1)[0].strip().lower())
    return names


def _matches_recorded(recorded: set[int], instant: int) -> bool:
    """True when an exported unix-nano instant is a recorded clock value.

    The open-span record's unit is not stated. Seconds, milliseconds,
    microseconds and nanoseconds are the conversions that keep the exported
    end time equal to the recorded last-seen time.
    """

    return any(instant == value * scale for value in recorded
               for scale in (1, 1_000, 1_000_000, 1_000_000_000))


def _first_line(proc: subprocess.Popen[bytes], timeout: float) -> bytes:
    import select

    deadline = time.monotonic() + timeout
    buffer = b""
    assert proc.stdout is not None and proc.stderr is not None
    while b"\n" not in buffer:
        if proc.poll() is not None:
            err = proc.stderr.read().decode()
            raise AssertionError(f"child exited {proc.returncode} before a line\n{err}\n{buffer!r}")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            proc.kill()
            err = proc.stderr.read().decode()
            raise AssertionError(f"no line from child\n{err}\n{buffer!r}")
        ready, _, _ = select.select([proc.stdout], [], [], min(0.2, remaining))
        if not ready:
            continue
        chunk = os.read(proc.stdout.fileno(), 4096)
        if not chunk:
            err = proc.stderr.read().decode()
            raise AssertionError(f"stdout closed\n{err}")
        buffer += chunk
    line, _, _rest = buffer.partition(b"\n")
    return line


def _hold(home: Path, root: Path, extra: dict[str, str]) -> subprocess.Popen[bytes]:
    proc = subprocess.Popen(
        [sys.executable, "-c", HOLD, str(root)],
        env=base_env(home, **extra),
        cwd=str(REPO),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    line = _first_line(proc, 10)
    if line != b"inside":
        proc.kill()
        raise AssertionError(f"expected inside, got {line!r}")
    return proc


def _finish(proc: subprocess.Popen[bytes]) -> None:
    assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None
    proc.stdin.write(b"x")
    proc.stdin.close()
    line = _first_line(proc, 10)
    if line != b"after":
        proc.kill()
        raise AssertionError(f"expected after, got {line!r}")
    code = proc.wait(timeout=10)
    if code != 0:
        raise AssertionError(proc.stderr.read().decode())


def _kill(proc: subprocess.Popen[bytes]) -> None:
    proc.send_signal(signal.SIGKILL)
    proc.wait(timeout=5)


def test_unset_endpoint_imports_nothing_and_opens_no_socket(tmp_path: Path) -> None:
    """A1. With no endpoint, telemetry stays dark.

    Oracle: stated. No ``FACTORY_OTEL_ENDPOINT`` means no ``opentelemetry`` import,
    no connected socket, ``enabled()`` is false, and the public calls do not raise.
    Falsifier: the SDK is imported, or a socket is connected, when the endpoint is unset.
    Fidelity: a fresh interpreter. The audit hook only observes; it does not replace modules.
    """

    stdout = _dark_ok(tmp_path, {"DELETE_LEFTOVER": "1"})
    assert "IMPORTS 0" in stdout
    assert "LOADED 0" in stdout
    assert "CONNECTS 0" in stdout
    assert "PROBE_OK" in stdout


def test_off_switch_imports_nothing_even_with_an_endpoint(tmp_path: Path) -> None:
    """A2. ``FACTORY_OTEL=off`` disables telemetry even when an endpoint is set.

    Oracle: stated, same outcome as an unset endpoint. ``off`` is the only disabling
    value; this test uses that exact spelling.
    Falsifier: an endpoint still imports the SDK or connects when the switch is off.
    Fidelity: a fresh interpreter and a real audit of imports and ``socket.connect``.
    """

    stdout = _dark_ok(tmp_path, {
        "FACTORY_OTEL": "off",
        "FACTORY_OTEL_ENDPOINT": "http://127.0.0.1:9",
        "FACTORY_OTEL_HEADERS": f"{HEADER}={SENTINEL}",
        "DELETE_LEFTOVER": "1",
    })
    assert "IMPORTS 0" in stdout
    assert "LOADED 0" in stdout
    assert "CONNECTS 0" in stdout


def test_missing_exporter_disables_telemetry_without_raising(tmp_path: Path) -> None:
    """A9. Missing OpenTelemetry packages turn telemetry off.

    Oracle: stated. The subprocess blocks ``opentelemetry`` imports even when the
    packages are installed, which is the absence the contract says to simulate.
    Falsifier: ``enabled()`` stays true, a public call raises, or a socket connects.
    Fidelity: a real subprocess. The finder is the test's stand-in for an uninstalled
    distribution, at the import boundary the contract names.
    """

    stdout = _dark_ok(tmp_path, {
        "BLOCK_OTEL": "1",
        "FACTORY_OTEL_ENDPOINT": "http://127.0.0.1:9",
        "DELETE_LEFTOVER": "1",
    })
    assert "LOADED 0" in stdout
    assert "CONNECTS 0" in stdout
    assert "PROBE_OK" in stdout


def test_switch_values_other_than_off_follow_the_endpoint(tmp_path: Path) -> None:
    """Unset, ``auto`` and any other value are not errors and follow the endpoint.

    Oracle: stated. ``off`` is disabled; ``auto``, ``yes`` and ``0`` behave as unset,
    so an endpoint enables them. The value ``0`` is included because the contract says
    any value other than ``off`` is not a disable switch.
    Falsifier: ``auto`` or ``yes`` raises, or ``0`` is treated as off.
    Fidelity: one fresh interpreter per value, so a cached first read cannot hide a later one.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    endpoint = "http://127.0.0.1:1"
    cases = {
        "unset": {},
        "auto": {"FACTORY_OTEL": "auto"},
        "yes": {"FACTORY_OTEL": "yes"},
        "zero": {"FACTORY_OTEL": "0"},
        "off": {"FACTORY_OTEL": "off"},
    }
    for name, extra in cases.items():
        result = run_python(
            home, CALLS, extra={
                "PROBE": "enabled-only", "FACTORY_OTEL_ENDPOINT": endpoint, **extra,
            },
        )
        stdout = assert_ok(result)
        expected = "DISABLED" if name == "off" else "ENABLED"
        assert expected in stdout.splitlines(), name


def test_loopback_receives_span_counter_and_resource(tmp_path: Path) -> None:
    """A3. A span and a counter arrive as protobuf OTLP with the stated resource.

    Oracle: stated resource attributes. ``service.version`` and ``factory.version``
    are ``build_identity()["version"]``. ``factory.revision`` is that revision
    when one is reported, and the string ``unknown`` when it is not. The user id
    is the configured one. The counter value is the one passed to ``count``
    (3, not the default). Temporality is DELTA, stated for counters.
    Falsifier: the post is missing, the path is not ``/v1/traces`` or ``/v1/metrics``,
    the resource is wrong, or the counter is cumulative.
    Fidelity: real HTTP to 127.0.0.1 and the exporter's protobuf messages. No raw-byte pin.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    receiver = Loopback().start()
    try:
        result = run_python(home, CALLS, extra={
            "PROBE": "signals",
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
            "FACTORY_OTEL_USER_ID": USER_ID,
            "FACTORY_OTEL_HEADERS": f"{HEADER}={SENTINEL}",
        })
        assert_ok(result)
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        receiver.wait(lambda posts: any(post["path"] == "/v1/metrics" for post in posts), 5)
        assert header_value(receiver.posts(), HEADER) == SENTINEL
        spans = [span for _resource, span in trace_posts(receiver)
                 if span.name == "factory.work"]
        assert len(spans) == 1
        assert spans[0].status.code == STATUS_OK
        attributes = span_attributes(spans[0])
        assert attributes["factory.command"] == "run"
        assert value_matches(attributes["factory.exit_code"], 0)
        assert_resource(trace_posts(receiver)[0][0], user_id=USER_ID)
        metrics = [metric for _resource, metric in metric_posts(receiver)
                   if metric.name == "factory.cli.invocations"]
        assert len(metrics) == 1
        assert metrics[0].HasField("sum")
        assert metrics[0].sum.aggregation_temporality == DELTA
        points = metrics[0].sum.data_points
        assert len(points) == 1
        got = points[0].as_int if points[0].WhichOneof("value") == "as_int" else points[0].as_double
        assert got == 3
        assert_resource(metric_posts(receiver)[0][0], user_id=USER_ID)
    finally:
        receiver.stop()


def _ignore_checkout_metadata(_directory: str, names: list[str]) -> set[str]:
    skipped = {".git", ".venv", ".kin", ".cursor", "__pycache__", ".pytest_cache"}
    return {name for name in names if name in skipped}


def test_a_build_without_a_revision_exports_unknown(tmp_path: Path) -> None:
    """A build that reports no revision exports ``factory.revision`` as ``unknown``.

    Oracle: stated. ``service.version`` and ``factory.version`` are
    ``build_identity()["version"]``. When that identity's revision is absent,
    ``factory.revision`` is the string ``unknown``.
    Falsifier: the attribute is omitted, null, or any other string.
    Fidelity: the probe runs from a copy of this tree with no ``.git`` directory
    and no ``BUILD_REVISION`` file, the public inputs on which
    ``build_identity()`` reports no revision. The copy's own identity is what
    the resource is compared to.
    """

    require_exporter()
    copy = tmp_path / "tree"
    shutil.copytree(REPO, copy, ignore=_ignore_checkout_metadata)
    stamp = copy / "factory_runtime" / "BUILD_REVISION"
    if stamp.exists():
        stamp.unlink()
    assert not (copy / ".git").exists()
    assert (copy / "pyproject.toml").is_file()
    home = tmp_path / "home"
    home.mkdir()
    identity = json.loads(assert_ok(run_python(
        home,
        "import json\nfrom factory_runtime.version import build_identity\n"
        "print(json.dumps(build_identity()))\n",
        extra={"PYTHONPATH": str(copy)},
        cwd=copy,
    )))
    assert identity["revision"] is None
    receiver = Loopback().start()
    try:
        result = run_python(home, CALLS, extra={
            "PROBE": "signals",
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
            "FACTORY_OTEL_USER_ID": USER_ID,
            "PYTHONPATH": str(copy),
        }, cwd=copy)
        assert_ok(result)
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        receiver.wait(lambda posts: any(post["path"] == "/v1/metrics" for post in posts), 5)
        for resource, _signal in (*trace_posts(receiver), *metric_posts(receiver)):
            assert_resource(resource, user_id=USER_ID, identity=identity)
    finally:
        receiver.stop()


def test_trailing_slash_does_not_double_the_signal_path(tmp_path: Path) -> None:
    """A trailing slash on the endpoint still posts ``/v1/traces`` and ``/v1/metrics``.

    Oracle: stated. ``<endpoint>/v1/traces`` must not become ``//v1/traces``.
    Falsifier: the request path contains a double slash.
    Fidelity: the path the loopback server actually received.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    receiver = Loopback().start()
    try:
        result = run_python(home, CALLS, extra={
            "PROBE": "signals",
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint + "/",
            "FACTORY_OTEL_USER_ID": USER_ID,
        })
        assert_ok(result)
        wanted = {"/v1/traces", "/v1/metrics"}
        receiver.wait(lambda posts: {post["path"] for post in posts} >= wanted, 5)
        assert [post["path"] for post in receiver.posts()]
        for post in receiver.posts():
            assert post["path"] in {"/v1/traces", "/v1/metrics"}
            assert "//" not in post["path"]
    finally:
        receiver.stop()


def test_raised_body_exports_error_and_propagates(tmp_path: Path) -> None:
    """A raised body exports status ERROR, records the exception type, and propagates it.

    Oracle: stated. The type is the exception class name. Where it is stored is not
    stated, so any string field on the decoded span counts. The open record is gone
    because the span ended, including by an exception.
    Falsifier: the exception is swallowed, the status stays OK, the type is missing,
    or the open record is left behind.
    Fidelity: real export of the raised ``RuntimeError``.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    receiver = Loopback().start()
    try:
        result = run_python(home, CALLS, extra={
            "PROBE": "error",
            "RUN_ROOT": str(root),
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
            "FACTORY_OTEL_USER_ID": USER_ID,
        })
        stdout = assert_ok(result)
        assert "PROPAGATED" in stdout
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        spans = [span for _resource, span in trace_posts(receiver) if span.name == "factory.work"]
        assert len(spans) == 1
        assert spans[0].status.code == STATUS_ERROR
        assert "RuntimeError" in span_strings(spans[0])
        assert open_records(root) == []
    finally:
        receiver.stop()


def test_record_span_exports_the_finished_interval(tmp_path: Path) -> None:
    """``record_span`` exports the name, interval and status it was given.

    Oracle: the arguments are the contract. Omitted status is ``ERROR``; ``OK`` is explicit.
    Times are the integers passed in, compared to the protobuf unix-nano fields.
    Falsifier: the span is dropped, the status defaults to OK, or the interval is rewritten.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    receiver = Loopback().start()
    try:
        result = run_python(home, CALLS, extra={
            "PROBE": "record",
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
            "FACTORY_OTEL_USER_ID": USER_ID,
        })
        assert_ok(result)
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        by_name = {span.name: span for _resource, span in trace_posts(receiver)}
        assert by_name["factory.finished"].status.code == STATUS_OK
        assert by_name["factory.finished"].start_time_unix_nano == 10
        assert by_name["factory.finished"].end_time_unix_nano == 25
        assert by_name["factory.failed"].status.code == STATUS_ERROR
        assert by_name["factory.failed"].start_time_unix_nano == 30
        assert by_name["factory.failed"].end_time_unix_nano == 40
    finally:
        receiver.stop()


def test_headers_come_from_the_file_and_env_wins(tmp_path: Path) -> None:
    """A5. Headers use the OTel ``k=v`` list, URL-decoded; env wins over the secrets file.

    Oracle: stated format and precedence. The file path is
    ``$HOME/.harness/secrets/FACTORY_OTEL_HEADERS``. ``two%20three`` decodes to
    ``two three``. When both sources exist, the env value is the one on the request.
    Merge of keys that exist only in the file is not stated and is not asserted.
    Falsifier: the file is ignored when env is unset, encoding is left undecoded,
    or the file value is sent while env is set.
    Fidelity: synthetic HOME and the headers on the real POST.
    """

    require_exporter()
    home = tmp_path / "home"
    secret = home / ".harness" / "secrets"
    secret.mkdir(parents=True)
    (secret / "FACTORY_OTEL_HEADERS").write_text(
        "X-A=from-file,X-B=two%20three\n", encoding="utf-8")
    receiver = Loopback().start()
    try:
        file_only = run_python(home, CALLS, extra={
            "PROBE": "signals",
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
            "FACTORY_OTEL_USER_ID": USER_ID,
        })
        assert_ok(file_only)
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        assert header_value(receiver.posts(), "X-A") == "from-file"
        assert header_value(receiver.posts(), "X-B") == "two three"
        before = len(receiver.posts())
        both = run_python(home, CALLS, extra={
            "PROBE": "signals",
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
            "FACTORY_OTEL_USER_ID": USER_ID,
            "FACTORY_OTEL_HEADERS": "X-A=from-env",
        })
        assert_ok(both)
        receiver.wait(lambda posts: len(posts) > before, 5)
        later = receiver.posts()[before:]
        assert header_value(later, "X-A") == "from-env"
    finally:
        receiver.stop()


def test_install_id_is_private_reused_and_not_the_account(tmp_path: Path) -> None:
    """An unset user id is a random UUID stored once at mode 0600 and then reused.

    Oracle: stated path ``$HOME/.config/factory/install-id``, mode 0600, and reuse.
    A random UUID is version 4. The value is not ``USER`` and not the git email
    planted in the environment (Factory never uses those).
    Falsifier: a world-readable file, a new id on the second process, or the account name.
    Fidelity: two real processes and the resource attribute on the exported span.
    Mask: none. The id is compared exactly across the file and both exports.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    receiver = Loopback().start()
    identity_path = home / ".config" / "factory" / "install-id"
    try:
        first = run_python(home, CALLS, extra={
            "PROBE": "signals",
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
        })
        assert_ok(first)
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        import stat
        import uuid

        info = identity_path.lstat()
        assert stat.S_ISREG(info.st_mode)
        assert stat.S_IMODE(info.st_mode) == 0o600
        stored = uuid.UUID(identity_path.read_text(encoding="utf-8").strip())
        assert stored.version == 4
        text = str(stored)
        assert text not in {"factory-otel-tester", "person@example.invalid"}
        user = trace_posts(receiver)[0][0]["factory.user.id"]
        assert user == identity_path.read_text(encoding="utf-8").strip()
        before = len(receiver.posts())
        second = run_python(home, CALLS, extra={
            "PROBE": "signals",
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
        })
        assert_ok(second)
        receiver.wait(lambda posts: len(posts) > before, 5)
        again = [resource["factory.user.id"] for resource, span in trace_posts(receiver)
                 if span.name == "factory.work"]
        assert again[-1] == user
        assert uuid.UUID(identity_path.read_text(encoding="utf-8").strip()) == stored
    finally:
        receiver.stop()


def test_dead_endpoints_finish_inside_the_added_time_budget(tmp_path: Path) -> None:
    """A4. A refused port and a black hole stay inside the 2s export budget.

    Oracle: stated. Added wall time is the dead-endpoint run minus the same calls
    with telemetry enabled against a live receiver, so import and setup are in both
    and the difference is the export wait. The budget is 2s. The margin is 1s,
    chosen so one blocked export plus scheduler delay passes, and two sequential
    2s timeouts (about 4s) fail. The hard cap of 10s only stops a hung process.
    A separate off run must open no connection to the black hole.
    Falsifier: a non-zero exit, a traceback, more than one stderr line, added time
    above the budget, or a connection while off.
    Fidelity: a real refused port (127.0.0.1:1), a socket that never answers, and
    a live loopback receiver.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    hole = Blackhole().start()
    receiver = Loopback().start()
    try:
        _off_s, off_out, off_err, off_code = _elapsed(home, {
            "FACTORY_OTEL": "off",
            "FACTORY_OTEL_ENDPOINT": hole.endpoint,
        })
        assert off_code == 0, off_err.decode()
        assert b"DISABLED" in off_out and b"PROBE_OK" in off_out
        assert hole.accepted == 0, "FACTORY_OTEL=off still connected"
        base_s, base_out, base_err, base_code = _elapsed(home, {
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
        })
        assert base_code == 0, base_err.decode()
        assert b"ENABLED" in base_out and b"PROBE_OK" in base_out
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        refused_s, refused_out, refused_err, refused_code = _elapsed(home, {
            "FACTORY_OTEL_ENDPOINT": "http://127.0.0.1:1",
        })
        _assert_budget("refused", base_s, refused_s, refused_out, refused_err, refused_code)
        before = hole.accepted
        black_s, black_out, black_err, black_code = _elapsed(home, {
            "FACTORY_OTEL_ENDPOINT": hole.endpoint,
        })
        _assert_budget("blackhole", base_s, black_s, black_out, black_err, black_code)
        assert hole.accepted > before, "enabled export never connected to the black hole"
    finally:
        receiver.stop()
        hole.stop()


def _elapsed(
    home: Path, extra: dict[str, str],
) -> tuple[float | None, bytes, bytes, int]:
    started = time.perf_counter()
    proc = subprocess.Popen(
        [sys.executable, "-c", CALLS],
        env=base_env(home, PROBE="signals", **extra),
        cwd=str(REPO),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        stdout, stderr = proc.communicate(timeout=HARD_CAP_S)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.communicate()
        return None, b"", b"hard cap", proc.returncode or 1
    return time.perf_counter() - started, stdout, stderr, proc.returncode


def _assert_budget(
    label: str, baseline: float | None, elapsed: float | None, stdout: bytes, stderr: bytes,
    code: int,
) -> None:
    assert baseline is not None
    assert elapsed is not None, f"{label} exceeded the {HARD_CAP_S}s hard cap"
    assert code == 0, stderr.decode()
    assert b"ENABLED" in stdout and b"PROBE_OK" in stdout
    added = elapsed - baseline
    assert added <= ADDED_LIMIT_S, f"{label} added {added:.3f}s; budget {ADDED_LIMIT_S}s"
    text = stderr.decode()
    assert "Traceback" not in text
    assert len(stderr_lines(stderr)) <= 1, text


def test_bad_url_and_malformed_headers_do_not_raise(tmp_path: Path) -> None:
    """Export errors from a bad URL or a malformed header list are swallowed.

    Oracle: stated. No exception, and at most one stderr line. Whether telemetry
    stays enabled is not stated and is not asserted.
    Falsifier: ``span``, ``count`` or ``shutdown`` raises, or stderr grows a traceback.
    """

    home = tmp_path / "home"
    home.mkdir()
    result = run_python(home, CALLS, extra={
        "PROBE": "signals",
        "FACTORY_OTEL_ENDPOINT": "http://",
        "FACTORY_OTEL_HEADERS": "not-a-pair",
    })
    stdout = assert_ok(result)
    assert b"PROBE_OK" in result.stdout or "PROBE_OK" in stdout
    assert "Traceback" not in result.stderr.decode()
    assert len(stderr_lines(result.stderr)) <= 1


def test_open_record_lives_only_while_the_body_runs(tmp_path: Path) -> None:
    """While a span body runs, one open record exists; it is removed when the span ends.

    Oracle: stated path ``<run_root>/telemetry/open/<span id hex>.json``. The file's
    bytes contain the span name and attributes. Header values are absent. The filename
    is the exported span's id.
    Falsifier: no record during the body, a record after the body, a header value in
    the file, or an id that is not the exported span id.
    Fidelity: the parent reads the real file while the child is blocked inside ``span``.
    Synchronization is the child's ``inside`` line, not a sleep.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    receiver = Loopback().start()
    proc = _hold(home, root, {
        "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
        "FACTORY_OTEL_USER_ID": USER_ID,
        "FACTORY_OTEL_HEADERS": f"{HEADER}={SENTINEL}",
    })
    try:
        records = open_records(root)
        assert len(records) == 1
        snapshot = records[0].read_bytes()
        assert b"factory.held" in snapshot
        assert b"open-span" in snapshot
        assert SENTINEL.encode() not in snapshot
        stem = records[0].stem
        _finish(proc)
        proc = None
        assert open_records(root) == []
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        spans = [span for _resource, span in trace_posts(receiver) if span.name == "factory.held"]
        assert len(spans) == 1
        assert spans[0].status.code == STATUS_OK
        assert spans[0].span_id.hex() == stem.lower()
        assert span_attributes(spans[0])["factory.probe"] == "open-span"
    finally:
        receiver.stop()
        if proc is not None and proc.poll() is None:
            _kill(proc)


def test_killed_span_is_exported_abandoned_and_removed(tmp_path: Path) -> None:
    """A6. ``close_abandoned`` ends a killed span as ERROR / ``factory.error.type=abandoned``.

    Oracle: stated. End time is the record's last-seen time, so the exported unix-nano
    end is one of the integers in the record taken before close (seconds through
    nanoseconds). The record is deleted. The original span name is still that span.
    Falsifier: no export, status OK, the abandoned attribute missing, the end time
    invented at close, or the record left on disk.
    Fidelity: the child is SIGKILLed inside ``span``; the parent then calls
    ``close_abandoned`` in a fresh process. No sleep is the signal — the ``inside``
    line is.
    Limitation: if last-seen is never stored apart from the start instant, an
    implementation that exports the start time is not distinguishable from one that
    exports last-seen. The contract does not require a heartbeat.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    receiver = Loopback().start()
    extra = {
        "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
        "FACTORY_OTEL_USER_ID": USER_ID,
        "FACTORY_OTEL_HEADERS": f"{HEADER}={SENTINEL}",
    }
    proc = _hold(home, root, extra)
    try:
        records = open_records(root)
        assert len(records) == 1
        snapshot = records[0].read_bytes()
        stem = records[0].stem
        assert SENTINEL.encode() not in snapshot
        _kill(proc)
        proc = None
        assert [path.stem for path in open_records(root)] == [stem]
        closed = run_python(home, (
            "import harness.telemetry as telemetry\n"
            f"telemetry.close_abandoned({str(root)!r})\n"
            "print('CLOSED')\n"
        ), extra=extra)
        assert_ok(closed)
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        spans = [span for _resource, span in trace_posts(receiver) if span.name == "factory.held"]
        assert len(spans) == 1
        assert spans[0].status.code == STATUS_ERROR
        assert span_attributes(spans[0]).get("factory.error.type") == "abandoned"
        assert spans[0].span_id.hex() == stem.lower()
        recorded = json_ints(snapshot)
        assert _matches_recorded(recorded, spans[0].end_time_unix_nano)
        assert _matches_recorded(recorded, spans[0].start_time_unix_nano)
        assert open_records(root) == []
    finally:
        receiver.stop()
        if proc is not None and proc.poll() is None:
            _kill(proc)


def test_resume_path_closes_a_killed_span(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A6. Resuming a run closes leftover open spans.

    Oracle: stated. ``run_record.start`` reaches ``reopen_incomplete``, which calls
    ``close_abandoned``. The resume fixture is the terminal record the existing
    resume path already requires: outcome incomplete, reason validator-exited,
    teardown stopped.
    Falsifier: after a successful resume the killed record is still there, a span
    other than the resumed run's own root span is open, or no abandoned span was
    exported.
    Fidelity: real ``run_record.start`` with stub tmux and agent binaries on PATH.
    """

    require_exporter()
    layout = coordinator_layout(tmp_path)
    receiver = Loopback().start()
    extra = {
        **layout["env"],
        "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
        "FACTORY_OTEL_USER_ID": USER_ID,
        "FACTORY_OTEL_HEADERS": f"{HEADER}={SENTINEL}",
    }
    apply_env(monkeypatch, extra)
    # Configuration is resolved once per process. Clear it before start, and
    # record the cleared values so teardown does not put a previous decision back.
    reset_process_telemetry(monkeypatch)
    proc = None
    root = None
    try:
        from harness import run_record

        root = run_record.create(
            layout["runs"], "otel", layout["repo"], b"Resume the killed span.\n")
        proc = _hold(layout["home"], root, {
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
            "FACTORY_OTEL_USER_ID": USER_ID,
            "FACTORY_OTEL_HEADERS": f"{HEADER}={SENTINEL}",
        })
        [killed] = open_records(root)
        _kill(proc)
        proc = None
        (root / "lifecycle-terminal.json").write_text(json.dumps({
            "reason": "validator-exited",
            "outcome": "incomplete",
            "teardown": "stopped",
            "observed_at": "2026-12-04T20:39:21.880639+00:00",
            "evidence": {},
            "owned": [],
        }), encoding="utf-8")
        run_record.start(layout["runs"], "otel")
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        spans = [span for _resource, span in trace_posts(receiver) if span.name == "factory.held"]
        assert len(spans) == 1
        assert spans[0].status.code == STATUS_ERROR
        assert span_attributes(spans[0]).get("factory.error.type") == "abandoned"
        # The killed span is gone; the resumed run's own root span is open while it runs.
        assert not killed.exists()
        assert [json.loads(path.read_text())["name"] for path in open_records(root)] == [
            "factory.orchestrator.run"]
    finally:
        # Shut the client down while this test still holds it. monkeypatch
        # then restores the cleared cache instead of the client it replaced.
        reset_process_telemetry()
        receiver.stop()
        if proc is not None and proc.poll() is None:
            _kill(proc)
        if root is not None:
            stop_watchers(root)


def test_otel_extra_is_part_of_dev() -> None:
    """``pip install 'factory-core[otel]'`` installs the SDK and the HTTP protobuf exporter.

    Oracle: stated package names. The otel extra is also part of ``dev``, either by
    referencing the extra or by listing the same distributions.
    Falsifier: the extra is absent, or dev can be installed without those distributions.
    Fidelity: the project table is the packaging contract. Versions are not pinned here.
    """

    document = tomllib.loads((REPO / "pyproject.toml").read_text(encoding="utf-8"))
    extras = document["project"]["optional-dependencies"]
    names = _distribution_names(list(extras["otel"]))
    assert "opentelemetry-sdk" in names
    assert "opentelemetry-exporter-otlp-proto-http" in names
    dev = list(extras["dev"])
    dev_names = _distribution_names(dev)
    dev_text = " ".join(dev).lower()
    assert "[otel]" in dev_text or {
        "opentelemetry-sdk", "opentelemetry-exporter-otlp-proto-http",
    } <= dev_names



def test_ambient_otel_headers_never_reach_the_collector(tmp_path: Path) -> None:
    """The SDK merges OTEL_EXPORTER_OTLP_*HEADERS into explicit headers (1.46.1).

    Oracle: an engineer's headers for another vendor stay off Factory's requests, while
    Factory's own headers are sent and the ambient variables are left as they were.
    Falsifier: the ambient value appears on a POST, or Factory's header is missing.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    receiver = Loopback().start()
    try:
        result = run_python(home, CALLS + "\nimport os\nprint('AMBIENT', "
                            "os.environ.get('OTEL_EXPORTER_OTLP_HEADERS'))\n", extra={
            "PROBE": "signals",
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
            "FACTORY_OTEL_HEADERS": f"{HEADER}={SENTINEL}",
            "OTEL_EXPORTER_OTLP_HEADERS": "authorization=other-vendor,x-ambient=1",
            "OTEL_EXPORTER_OTLP_TRACES_HEADERS": "x-traces=1",
            "OTEL_EXPORTER_OTLP_METRICS_HEADERS": "x-metrics=1",
        })
        assert "AMBIENT authorization=other-vendor,x-ambient=1" in assert_ok(result)
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 5)
        posts = receiver.posts()
        assert header_value(posts, HEADER) == SENTINEL
        for name in ("authorization", "x-ambient", "x-traces", "x-metrics"):
            assert all(name not in post["headers"] for post in posts), name
    finally:
        receiver.stop()


def test_an_endpoint_with_credentials_is_refused(tmp_path: Path) -> None:
    """#181 records the endpoint in the run, so a URL carrying user:pass@ never enables."""

    stdout = _dark_ok(tmp_path, {
        "FACTORY_OTEL_ENDPOINT": "http://user:secret@127.0.0.1:9",
        "DELETE_LEFTOVER": "1",
    })
    assert "CONNECTS 0" in stdout


def test_a_refused_collector_adds_almost_no_time(tmp_path: Path) -> None:
    """A collector that takes no connection must not hold each process for the budget.

    Oracle: against a refused port the run adds at most 0.6s over a live receiver
    (a 0.3s connect check plus scheduler noise), not the 1.9s export budget.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    receiver = Loopback().start()
    try:
        base_s, _out, base_err, base_code = _elapsed(home, {
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint})
        assert base_code == 0, base_err.decode()
    finally:
        receiver.stop()
    refused_s, refused_out, refused_err, refused_code = _elapsed(home, {
        "FACTORY_OTEL_ENDPOINT": "http://127.0.0.1:1"})
    assert refused_code == 0, refused_err.decode()
    assert base_s is not None and refused_s is not None
    assert b"ENABLED" in refused_out
    assert refused_s - base_s <= 0.6, f"refused collector added {refused_s - base_s:.3f}s"
