"""Observables for the OpenTelemetry client contract.

Receivers, synthetic environments and decoders live here so the tests assert
the public outcomes (HTTP posts, process environments, files) rather than a
stand-in. Nothing in this module is the system under test.
"""

from __future__ import annotations

import gzip
import json
import os
import select
import shlex
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

REPO = Path(__file__).resolve().parents[1]
OTEL_KEYS = (
    "FACTORY_OTEL",
    "FACTORY_OTEL_ENDPOINT",
    "FACTORY_OTEL_HEADERS",
    "FACTORY_OTEL_USER_ID",
)
# A4 names one 2s budget for the added wall time of a dead export. The baseline is
# the same calls with telemetry enabled against a live receiver, so SDK import is
# not charged to the budget. One extra second covers scheduler delay around a
# single blocking timeout. Two sequential 2s timeouts still land near 4s and fail.
BUDGET_S = 2.0
MARGIN_S = 1.0
ADDED_LIMIT_S = BUDGET_S + MARGIN_S
# A hung exporter (the failure mode) must not stall the suite for its own default.
HARD_CAP_S = 10.0
STATUS_OK = 1
STATUS_ERROR = 2
DELTA = 1


def base_env(home: Path, **extra: str) -> dict[str, str]:
    """A synthetic process environment. Parent credentials and OTEL settings are not copied."""

    env = {
        "HOME": str(home),
        "USER": "factory-otel-tester",
        "LOGNAME": "factory-otel-tester",
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "TMPDIR": os.environ.get("TMPDIR", "/tmp"),
        "LANG": "C.UTF-8",
        "LC_ALL": "C.UTF-8",
        "PYTHONPATH": str(REPO),
        "PYTHONNOUSERSITE": "1",
        "FACTORY_PYTHON": sys.executable,
        "GIT_CONFIG_COUNT": "2",
        "GIT_CONFIG_KEY_0": "commit.gpgsign",
        "GIT_CONFIG_VALUE_0": "false",
        "GIT_CONFIG_KEY_1": "tag.gpgsign",
        "GIT_CONFIG_VALUE_1": "false",
        "GIT_CONFIG_NOSYSTEM": "1",
        "EMAIL": "person@example.invalid",
        "GIT_AUTHOR_EMAIL": "person@example.invalid",
    }
    env.update(extra)
    return env


def git_repo(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q", str(path)], check=True, env=base_env(path))
    subprocess.run(
        ["git", "-C", str(path), "-c", "user.name=Fixture", "-c",
         "user.email=fixture@example.invalid", "commit", "--allow-empty", "-qm", "initial"],
        check=True, env=base_env(path),
    )
    return path


def run_python(
    home: Path, source: str, *, extra: dict[str, str] | None = None, timeout: float = 15,
    stdin: bytes | None = None, cwd: Path | None = None,
) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        [sys.executable, "-c", source],
        env=base_env(home, **(extra or {})),
        cwd=str(cwd or REPO),
        input=stdin,
        capture_output=True,
        timeout=timeout,
        check=False,
    )


def assert_ok(result: subprocess.CompletedProcess[bytes]) -> str:
    stdout = result.stdout.decode()
    if result.returncode != 0:
        raise AssertionError(
            f"exit {result.returncode}\nstdout:\n{stdout}\nstderr:\n{result.stderr.decode()}"
        )
    return stdout


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:  # noqa: N802 — stdlib name
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        if (self.headers.get("Content-Encoding") or "").lower() == "gzip":
            body = gzip.decompress(body)
        item = {
            "path": self.path.split("?", 1)[0],
            "headers": {key.lower(): value for key, value in self.headers.items()},
            "body": body,
        }
        server = self.server
        assert isinstance(server, _Server)
        with server.lock:
            server.posts.append(item)
        server.event.set()
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, fmt: str, *args: object) -> None:
        return


class _Server(ThreadingHTTPServer):
    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _Handler)
        self.posts: list[dict[str, Any]] = []
        self.lock = threading.Lock()
        self.event = threading.Event()


class Loopback:
    """In-process OTLP/HTTP receiver on 127.0.0.1. The posts are the evidence."""

    def __init__(self) -> None:
        self._httpd = _Server()
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)

    def start(self) -> Loopback:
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

    def posts(self) -> list[dict[str, Any]]:
        with self._httpd.lock:
            return list(self._httpd.posts)

    def wait(self, predicate: Callable[[list[dict[str, Any]]], bool], timeout: float) -> None:
        """Block until ``predicate`` holds on the posts received so far, or fail."""

        deadline = time.monotonic() + timeout
        while True:
            if predicate(self.posts()):
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not self._httpd.event.wait(remaining):
                break
            self._httpd.event.clear()
        if predicate(self.posts()):
            return
        seen = [post["path"] for post in self.posts()]
        raise AssertionError(f"OTLP post did not arrive within {timeout}s; paths={seen}")


class Blackhole:
    """Accepts TCP connections and never answers. Callers own the socket."""

    def __init__(self) -> None:
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(16)
        self._stop = threading.Event()
        self._held: list[socket.socket] = []
        self._thread = threading.Thread(target=self._accept, daemon=True)

    def start(self) -> Blackhole:
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=2)
        for conn in self._held:
            conn.close()
        self._sock.close()

    @property
    def accepted(self) -> int:
        return len(self._held)

    @property
    def endpoint(self) -> str:
        host, port = self._sock.getsockname()[:2]
        return f"http://{host}:{port}"

    def _accept(self) -> None:
        self._sock.settimeout(0.2)
        while not self._stop.is_set():
            try:
                conn, _addr = self._sock.accept()
            except TimeoutError:
                continue
            conn.settimeout(None)
            self._held.append(conn)


def require_exporter() -> None:
    """Skip only when the OTLP exporter distribution is absent. A wrong import path still errors."""

    pytest.importorskip("opentelemetry.exporter.otlp.proto.http")


def decode_traces(body: bytes) -> list[Any]:
    require_exporter()
    from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
        ExportTraceServiceRequest,
    )

    message = ExportTraceServiceRequest()
    message.ParseFromString(body)
    spans = []
    for resource_spans in message.resource_spans:
        resource = _attributes(resource_spans.resource.attributes)
        for scope_spans in resource_spans.scope_spans:
            for span in scope_spans.spans:
                spans.append((resource, span))
    return spans


def decode_metrics(body: bytes) -> list[Any]:
    require_exporter()
    from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import (
        ExportMetricsServiceRequest,
    )

    message = ExportMetricsServiceRequest()
    message.ParseFromString(body)
    metrics = []
    for resource_metrics in message.resource_metrics:
        resource = _attributes(resource_metrics.resource.attributes)
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                metrics.append((resource, metric))
    return metrics


def trace_posts(receiver: Loopback) -> list[tuple[Any, Any]]:
    found = []
    for post in receiver.posts():
        if post["path"] == "/v1/traces":
            found.extend(decode_traces(post["body"]))
    return found


def metric_posts(receiver: Loopback) -> list[tuple[Any, Any]]:
    found = []
    for post in receiver.posts():
        if post["path"] == "/v1/metrics":
            found.extend(decode_metrics(post["body"]))
    return found


def _attributes(attributes: Any) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for item in attributes:
        kind = item.value.WhichOneof("value")
        if kind == "string_value":
            values[item.key] = item.value.string_value
        elif kind == "int_value":
            values[item.key] = item.value.int_value
        elif kind == "bool_value":
            values[item.key] = item.value.bool_value
        elif kind == "double_value":
            values[item.key] = item.value.double_value
    return values


def span_attributes(span: Any) -> dict[str, Any]:
    return _attributes(span.attributes)


def span_strings(span: Any) -> set[str]:
    """Every string the span records, wherever a correct exporter puts the exception type."""

    found: set[str] = set()
    for key, value in span_attributes(span).items():
        found.add(key)
        found.add(str(value))
    for event in span.events:
        found.add(event.name)
        for key, value in _attributes(event.attributes).items():
            found.add(key)
            found.add(str(value))
    if span.status.message:
        found.add(span.status.message)
    return found


def assert_resource(
    resource: dict[str, Any], *, user_id: str, identity: dict[str, Any] | None = None,
) -> None:
    """Resource attributes on every signal.

    Version is ``build_identity()["version"]``. Revision is that identity's
    revision when one is reported, and the string ``unknown`` when it is not.
    ``identity`` overrides the process identity when the probe ran from another
    tree.
    """

    if identity is None:
        from factory_runtime.version import build_identity

        identity = build_identity()
    revision = identity["revision"]
    if revision is None:
        revision = "unknown"
    assert resource["service.name"] == "factory"
    assert resource["service.version"] == identity["version"]
    assert resource["factory.version"] == identity["version"]
    assert resource["factory.revision"] == revision
    assert resource["factory.user.id"] == user_id


def value_matches(got: Any, expected: int | str) -> bool:
    if isinstance(expected, int):
        return got == expected or got == str(expected)
    return got == expected


def open_records(root: Path) -> list[Path]:
    directory = root / "telemetry" / "open"
    if not directory.is_dir():
        return []
    return sorted(path for path in directory.glob("*.json") if path.is_file())


def json_ints(payload: bytes) -> set[int]:
    found: set[int] = set()

    def walk(node: Any) -> None:
        if isinstance(node, bool):
            return
        if isinstance(node, int):
            found.add(node)
        elif isinstance(node, str) and node.isdigit():
            found.add(int(node))
        elif isinstance(node, dict):
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(json.loads(payload))
    return found


def read_line(stream: Any, timeout: float) -> bytes:
    """Read one stdout line. The line, not a sleep, is the synchronization."""

    buffer = b""
    deadline = time.monotonic() + timeout
    descriptor = stream.fileno()
    while b"\n" not in buffer:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AssertionError(f"timed out waiting for a line; got {buffer!r}")
        ready, _, _ = select.select([descriptor], [], [], remaining)
        if not ready:
            raise AssertionError(f"timed out waiting for a line; got {buffer!r}")
        chunk = os.read(descriptor, 4096)
        if not chunk:
            raise AssertionError(f"stdout closed before a line; got {buffer!r}")
        buffer += chunk
    line, _, _rest = buffer.partition(b"\n")
    return line


def header_value(posts: list[dict[str, Any]], name: str) -> str:
    key = name.lower()
    for post in posts:
        if key in post["headers"]:
            return str(post["headers"][key])
    raise AssertionError(f"{name} was not on any OTLP request")


def stderr_lines(stderr: bytes) -> list[str]:
    return [line for line in stderr.decode().splitlines() if line.strip()]


def write_executable(path: Path, body: str) -> None:
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)


def coordinator_layout(tmp: Path) -> dict[str, Any]:
    """Synthetic home, git repo and PATH stubs so ``run_record.start`` can run for real."""

    home = tmp / "home"
    home.mkdir(parents=True, exist_ok=True)
    repo = git_repo(tmp / "source")
    binary = tmp / "bin"
    binary.mkdir(parents=True, exist_ok=True)
    log = tmp / "tmux.jsonl"
    pane_log = tmp / "pane-env.jsonl"
    install_window_observer(binary)
    write_executable(
        binary / "codex",
        "#!" + sys.executable + "\n"
        "import json, os, sys\n"
        "from pathlib import Path\n"
        f"Path({str(tmp / 'codex-env.json')!r}).write_text(\n"
        "    json.dumps(dict(os.environ), sort_keys=True))\n"
        "raise SystemExit(0)\n",
    )
    write_executable(
        binary / "agy",
        "#!" + sys.executable + "\n"
        "import sys\n"
        "if '--help' in sys.argv:\n"
        "    print('--settings --mode')\n"
        "raise SystemExit(0)\n",
    )
    env = base_env(home)
    env["PATH"] = f"{binary}{os.pathsep}{env['PATH']}"
    # An absolute FACTORY_TMUX in the operator environment wins over PATH. Pin the stub.
    env["FACTORY_TMUX"] = str(binary / "tmux")
    env["TMUX_STUB_LOG"] = str(log)
    env["TMUX_OBSERVE_LOG"] = str(pane_log)
    env["TMUX_OBSERVE_STATE"] = str(tmp / "tmux-session.json")
    env["FACTORY_SEAT_BILLING"] = "plan"
    for role in ("VALIDATOR", "ORCHESTRATOR", "CODER", "TESTER"):
        env[f"FACTORY_{role}_AGENT"] = "agy" if role == "ORCHESTRATOR" else "codex"
        env[f"FACTORY_{role}_MODEL"] = ""
        env[f"FACTORY_{role}_EFFORT"] = ""
    return {
        "home": home, "repo": repo, "runs": tmp / "runs", "log": log, "env": env,
        "binary": binary, "agent_env": tmp / "codex-env.json", "pane_log": pane_log,
    }


def apply_env(monkeypatch: Any, env: dict[str, str]) -> None:
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("FACTORY_CONFIG", raising=False)


def reset_process_telemetry(monkeypatch: Any | None = None) -> None:
    """Forget this process's once-only telemetry decision.

    ``enabled`` caches that decision on the module. ``monkeypatch`` restores the
    environment and not the cache, so a later ``run_record.start`` in the same
    worker still exports and runs ``git`` to name the repository. Passing
    ``monkeypatch`` records the cleared values; teardown puts those back.
    """

    module = sys.modules.get("harness.telemetry")
    if module is None:
        if monkeypatch is None:
            return
        import harness.telemetry as module
    module.shutdown()
    module._initialized = False
    module._client = None
    module._endpoint = ""
    module._inherited.clear()
    module._metric_attributes.pop("factory.repository", None)
    if monkeypatch is None:
        return
    monkeypatch.setattr(module, "_initialized", False)
    monkeypatch.setattr(module, "_client", None)
    monkeypatch.setattr(module, "_endpoint", "")
    # In-place updates must not land on the objects teardown restores.
    monkeypatch.setattr(module, "_inherited", {})
    monkeypatch.setattr(module, "_metric_attributes", dict(module._metric_attributes))


def watcher_commands(root: Path) -> list[tuple[int, str]]:
    """Return ``(pid, environment text)`` for live lifecycle watchers of ``root``.

    ``ps -ww`` asks for the full argument list. Without it, procps-ng cuts
    ``args`` at the terminal width, which is 80 columns when pytest has no tty,
    and the lifecycle command sits past that cut. ``/proc/<pid>/cmdline`` is
    used when it exists. The environment text is ``/proc/<pid>/environ`` on
    Linux and ``ps eww -p PID`` on macOS.
    """

    needle = f"-m harness.run_lifecycle {root}"
    result = subprocess.run(
        ["ps", "-A", "-ww", "-o", "pid=,args="],
        capture_output=True, text=True, check=True,
    )
    found = []
    for line in result.stdout.splitlines():
        pid_text, _, args = line.strip().partition(" ")
        if not pid_text.isdigit():
            continue
        pid = int(pid_text)
        command = _command_line(pid) or args
        if needle in command:
            found.append((pid, _process_environment_text(pid, command)))
    return found


def _command_line(pid: int) -> str:
    """The process arguments from ``/proc/<pid>/cmdline``, or empty when absent."""

    cmdline = Path(f"/proc/{pid}/cmdline")
    if not cmdline.exists():
        return ""
    try:
        raw = cmdline.read_bytes()
    except OSError:
        return ""
    return raw.replace(b"\0", b" ").decode("utf-8", "replace").strip()


def _process_environment_text(pid: int, args: str) -> str:
    environ_file = Path(f"/proc/{pid}/environ")
    if environ_file.exists():
        try:
            raw = environ_file.read_bytes()
        except OSError:
            raw = b""
        pairs = [entry.decode("utf-8", "replace") for entry in raw.split(b"\0") if entry]
        return f"{args} {' '.join(pairs)}".strip()
    result = subprocess.run(
        ["ps", "eww", "-p", str(pid), "-o", "command="],
        capture_output=True, text=True, check=False,
    )
    if result.returncode == 0 and result.stdout.strip():
        return result.stdout.strip()
    return args


def stop_watchers(root: Path) -> None:
    for pid, _command in watcher_commands(root):
        try:
            os.killpg(pid, 15)
        except (OSError, ProcessLookupError):
            try:
                os.kill(pid, 15)
            except (OSError, ProcessLookupError):
                pass


_WINDOW_OPTIONS = {"-c", "-e", "-F", "-n", "-t", "-s", "-l", "-x", "-y"}
_WRAPPERS = {"lane_agent.py", "lane_watchdog.py"}
_Overlays = list[tuple[str, str]]


def install_window_observer(binary: Path) -> None:
    """Install a tmux stand-in that records the environment a window command produces.

    A pane receives the session environment. ``new-session -e`` also stores that
    value on the session until ``set-environment -u`` removes it; ``new-window -e``
    applies only to that window. Several tmux commands may share one invocation,
    separated by a lone ``;`` argument. The stand-in ``env`` does not parse
    ``-i``/``-S`` itself: the real ``env`` builds the wrapper environment and
    execs the recorder.
    """

    binary.mkdir(parents=True, exist_ok=True)
    exe = sys.executable
    write_executable(
        binary / "tmux",
        f"#!{exe}\n"
        "import sys\n"
        f"sys.path.insert(0, {str(REPO)!r})\n"
        "from tests.otel_observe import tmux_stub_main\n"
        "raise SystemExit(tmux_stub_main())\n",
    )
    write_executable(
        binary / "env",
        f"#!{exe}\n"
        "import sys\n"
        f"sys.path.insert(0, {str(REPO)!r})\n"
        "from tests.otel_observe import env_stub_main\n"
        "raise SystemExit(env_stub_main())\n",
    )
    env_path = shlex.quote(str(binary / "env"))
    write_executable(
        binary / "otel-pane-hook.sh",
        "\n".join((
            "__otel_observing=0",
            "__otel_observe() {",
            '  [ "$__otel_observing" = 1 ] && return 0',
            '  case "$BASH_COMMAND" in',
            "    *lane_agent.py*|*lane_watchdog.py*) ;;",
            "    *) return 0 ;;",
            "  esac",
            '  case "$BASH_COMMAND" in',
            "    env\\ *|exec\\ env\\ *|*/env\\ *) return 0 ;;",
            "  esac",
            "  __otel_observing=1",
            f"  {env_path} --dump-shell "
            '"$TMUX_OBSERVE_WINDOW" "$TMUX_OBSERVE_LOG"',
            "  exit 0",
            "}",
            "trap '__otel_observe' DEBUG",
            "",
        )) + "\n",
    )


def pane_environments(log: Path) -> dict[str, dict[str, str]]:
    """Last recorded process environment for each tmux window name."""

    found: dict[str, dict[str, str]] = {}
    if not log.is_file():
        return found
    for line in log.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        found[str(row["window"])] = {
            str(key): str(value) for key, value in row["env"].items()
        }
    return found


def _observer_dir() -> Path:
    return Path(sys.argv[0]).resolve().parent


def _session_file(socket: str) -> Path:
    explicit = os.environ.get("TMUX_OBSERVE_STATE")
    if explicit:
        return Path(explicit)
    return _observer_dir() / f"session-{socket}.json"


def _log_file() -> Path:
    explicit = os.environ.get("TMUX_OBSERVE_LOG")
    if explicit:
        return Path(explicit)
    return _observer_dir() / "pane-env.jsonl"


def _load_session(path: Path) -> tuple[dict[str, str], dict[str, str]]:
    """Return ``(global environment, session assignments)``.

    The global environment is the first client's, and it stays in place when a
    session assignment is unset. ``new-session -e`` writes a session assignment;
    ``set-environment -u`` removes that assignment only.
    """

    if path.is_file():
        saved = json.loads(path.read_text(encoding="utf-8"))
        if "global" in saved:
            return (
                {str(key): str(value) for key, value in saved["global"].items()},
                {str(key): str(value) for key, value in saved["assigned"].items()},
            )
    global_env = dict(os.environ)
    _save_session(path, global_env, {})
    return global_env, {}


def _save_session(path: Path, global_env: dict[str, str], assigned: dict[str, str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"global": global_env, "assigned": assigned}), encoding="utf-8",
    )


def _resolve_session(global_env: dict[str, str], assigned: dict[str, str]) -> dict[str, str]:
    resolved = dict(global_env)
    resolved.update(assigned)
    return resolved


def _client_command(argv: list[str]) -> tuple[str, list[str]]:
    """Drop a leading ``-L socket`` and return ``(socket, command-argv)``."""

    index = 0
    socket = "default"
    while index < len(argv):
        arg = argv[index]
        if arg == "--":
            index += 1
            break
        if arg == "-L" and index + 1 < len(argv):
            socket = argv[index + 1]
            index += 2
            continue
        if arg in {"-S", "-f"} and index + 1 < len(argv):
            index += 2
            continue
        break
    return socket, argv[index:]


def _window_invocation(
    argv: list[str],
) -> tuple[str, _Overlays, Path | None, list[str]]:
    name = ""
    overlays: _Overlays = []
    cwd: Path | None = None
    index = 0
    while index < len(argv):
        arg = argv[index]
        if arg == "--":
            index += 1
            break
        if not arg.startswith("-"):
            break
        if arg in _WINDOW_OPTIONS and index + 1 < len(argv):
            value = argv[index + 1]
            index += 2
            if arg == "-n":
                name = value
            elif arg == "-e":
                key, _, item = value.partition("=")
                overlays.append((key, item))
            elif arg == "-c":
                cwd = Path(value)
            continue
        index += 1
    return name, overlays, cwd, argv[index:]


def _apply_set_environment(argv: list[str], env: dict[str, str]) -> None:
    unset = False
    index = 0
    while index < len(argv):
        arg = argv[index]
        if arg == "-u":
            unset = True
            index += 1
            continue
        if arg in {"-g", "-r", "-h"}:
            index += 1
            continue
        if arg == "-t" and index + 1 < len(argv):
            index += 2
            continue
        break
    if index >= len(argv):
        return
    name = argv[index]
    if unset:
        env.pop(name, None)
    elif index + 1 < len(argv):
        env[name] = argv[index + 1]


def _split_tmux_commands(argv: list[str]) -> list[list[str]]:
    """Split one tmux invocation on a lone ``;`` argument.

    Real tmux runs each command in order. The semicolon is its own argument,
    so a ``;`` inside a window-command string is not a separator.
    """

    groups: list[list[str]] = []
    current: list[str] = []
    for arg in argv:
        if arg == ";":
            if current:
                groups.append(current)
                current = []
            continue
        current.append(arg)
    if current:
        groups.append(current)
    return groups


def tmux_stub_main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    socket, command = _client_command(args)
    if not command:
        return 0
    status = 0
    for group in _split_tmux_commands(command):
        status = _run_tmux_command(socket, group)
    return status


def _run_tmux_command(socket: str, command: list[str]) -> int:
    sub, rest = command[0], command[1:]
    state = _session_file(socket)
    if sub == "has-session":
        _load_session(state)
        return 1
    if sub == "set-environment":
        global_env, assigned = _load_session(state)
        _apply_set_environment(rest, assigned)
        _save_session(state, global_env, assigned)
        return 0
    if sub in {"new-session", "new-window"}:
        return _run_window(state, rest, persist_options=(sub == "new-session"))
    return 0


def _run_window(state: Path, rest: list[str], *, persist_options: bool) -> int:
    name, overlays, cwd, command = _window_invocation(rest)
    global_env, assigned = _load_session(state)
    if persist_options:
        for key, value in overlays:
            assigned[key] = value
        _save_session(state, global_env, assigned)
    pane = _resolve_session(global_env, assigned)
    for key, value in overlays:
        pane[key] = value
    observer = _observer_dir()
    pane["PATH"] = str(observer) + os.pathsep + pane.get("PATH", "")
    pane["BASH_ENV"] = str(observer / "otel-pane-hook.sh")
    pane["TMUX_OBSERVE_WINDOW"] = name
    pane["TMUX_OBSERVE_LOG"] = str(_log_file())
    if not command:
        return 0
    argv = ["/bin/bash", "-c", command[0]] if len(command) == 1 else command
    completed = subprocess.run(
        argv, env=pane, cwd=str(cwd) if cwd else None, check=False,
    )
    return int(completed.returncode)


def env_stub_main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if args[:1] == ["--dump-shell"]:
        window = args[1] if len(args) > 1 else os.environ.get("TMUX_OBSERVE_WINDOW", "")
        log = args[2] if len(args) > 2 else os.environ.get("TMUX_OBSERVE_LOG", "")
        _record_environment(dict(os.environ), window=window, log=log)
        return 0
    rewritten = _env_observation_argv(args)
    if rewritten is None:
        return _delegate_env(args)
    real = _real_env()
    os.execv(real, [real, *rewritten])
    return 127


def _is_wrapper(command: list[str]) -> bool:
    return any(Path(part).name in _WRAPPERS for part in command)


def _real_env() -> str:
    own = Path(sys.argv[0]).resolve()
    for directory in os.environ.get("PATH", os.defpath).split(os.pathsep):
        if not directory:
            continue
        candidate = Path(directory) / "env"
        try:
            if candidate.resolve() == own:
                continue
        except OSError:
            continue
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    return "/usr/bin/env"


def _dump_argv() -> list[str]:
    return [
        str(Path(sys.argv[0]).resolve()),
        "--dump-shell",
        os.environ.get("TMUX_OBSERVE_WINDOW", ""),
        os.environ.get("TMUX_OBSERVE_LOG", ""),
    ]


def _env_observation_argv(argv: list[str]) -> list[str] | None:
    """Replace a wrapper command with the recorder and leave parsing to real env.

    Returns None when this invocation does not launch a wrapper or watcher.
    Options and assignments are preserved, including options inside ``-S``.
    The real ``env`` expands ``${VAR}`` and applies ``-i`` and ``-u``. An
    ``-S`` string that holds only options and assignments is left as written;
    the utility that follows it in the outer argv is what the recorder replaces.
    """

    if not _invocation_mentions_wrapper(argv):
        return None
    dump = _dump_argv()
    rewritten: list[str] = []
    index = 0
    seen_assignment = False
    replaced = False
    while index < len(argv):
        arg = argv[index]
        if not seen_assignment and arg in {"-0", "-i", "-v", "-"}:
            rewritten.append(arg)
            index += 1
            continue
        if not seen_assignment and arg in {"-C", "-P", "-S", "-u"} and index + 1 < len(argv):
            value = argv[index + 1]
            index += 2
            if arg == "-S":
                updated = _rewrite_split_string(value, dump)
                replaced = replaced or updated != value
                value = updated
            rewritten.extend((arg, value))
            continue
        if not seen_assignment and arg.startswith("-S") and len(arg) > 2:
            updated = _rewrite_split_string(arg[2:], dump)
            replaced = replaced or updated != arg[2:]
            rewritten.append("-S" + updated)
            index += 1
            continue
        if not seen_assignment and (
            (arg.startswith("-u") and len(arg) > 2)
            or (arg.startswith("-C") and len(arg) > 2)
            or (arg.startswith("-P") and len(arg) > 2)
        ):
            rewritten.append(arg)
            index += 1
            continue
        if arg == "--":
            index += 1
            break
        if _is_assignment(arg):
            seen_assignment = True
            rewritten.append(arg)
            index += 1
            continue
        break
    if index < len(argv) and _is_wrapper(argv[index:]):
        rewritten.extend(dump)
        replaced = True
    if not replaced:
        return None
    return rewritten


def _invocation_mentions_wrapper(argv: list[str]) -> bool:
    for arg in argv:
        if Path(arg).name in _WRAPPERS:
            return True
        if any(name in arg for name in _WRAPPERS):
            return True
    return False


def _is_assignment(arg: str) -> bool:
    name, sep, _value = arg.partition("=")
    if not sep or not name or name.startswith("-"):
        return False
    return all(character.isalnum() or character == "_" for character in name)


# Short options match the env manual. Long options are the GNU names for the
# same operations, so an -S string parsed by Ubuntu's env is not mistaken for
# the utility. Clusters of -0/-i/-v and glued -uNAME/-Cdir forms count too.
_ENV_FLAGS = frozenset({"-0", "-i", "-v", "-"})
_ENV_WITH_ARGUMENT = frozenset({"-C", "-P", "-S", "-u"})
_ENV_LONG_FLAGS = frozenset({
    "--ignore-environment", "--null", "--debug", "--help", "--version",
    "--list-signal-handling",
})
_ENV_LONG_WITH_ARGUMENT = (
    "--unset", "--chdir", "--split-string", "--argv0",
    "--default-signal", "--block-signal", "--ignore-signal",
)


def _env_option_kind(token: str) -> str:
    """``flag``, ``argument``, ``end``, or ``none`` for one ``env`` argv token.

    ``argument`` consumes the next token (``-u NAME``). A glued argument
    (``-uNAME``, ``--unset=NAME``) is a ``flag`` because the token is complete.
    """

    if token == "--":
        return "end"
    if token in _ENV_FLAGS or token in _ENV_LONG_FLAGS:
        return "flag"
    if token in _ENV_WITH_ARGUMENT:
        return "argument"
    for name in _ENV_LONG_WITH_ARGUMENT:
        if token == name:
            return "argument"
        if token.startswith(name + "="):
            return "flag"
    if len(token) > 2 and token.startswith("-") and not token.startswith("--"):
        if token[1] in "CPSu":
            return "flag"
        if all(character in "0iv" for character in token[1:]):
            return "flag"
    return "none"


def _rewrite_split_string(text: str, dump: list[str]) -> str:
    """Keep ``-S`` options and assignments; replace only the utility.

    When the string contains no utility, it is returned unchanged so the
    command after ``-S`` in the outer argv stays the utility.
    """

    spans = _split_string_tokens(text)
    index = 0
    seen_assignment = False
    while index < len(spans):
        start, end = spans[index]
        token = _unquote_token(text[start:end])
        if not seen_assignment:
            kind = _env_option_kind(token)
            if kind == "flag":
                index += 1
                continue
            if kind == "argument":
                if index + 1 >= len(spans):
                    return text
                index += 2
                continue
            if kind == "end":
                index += 1
                if index >= len(spans):
                    return text
                start = spans[index][0]
                return _replace_utility_from(text, start, dump)
        if _is_assignment(token):
            seen_assignment = True
            index += 1
            continue
        return _replace_utility_from(text, start, dump)
    return text


def _replace_utility_from(text: str, start: int, dump: list[str]) -> str:
    suffix = " ".join(_env_s_word(part) for part in dump)
    prefix = text[:start].rstrip()
    if not prefix:
        return suffix
    return f"{prefix} {suffix}"


def _unquote_token(token: str) -> str:
    if len(token) >= 2 and token[0] == token[-1] and token[0] in {"'", '"'}:
        return token[1:-1]
    return token


def _split_string_tokens(text: str) -> list[tuple[int, int]]:
    """Argument spans in an ``env -S`` string, without expanding ``${VAR}``."""

    tokens: list[tuple[int, int]] = []
    index = 0
    length = len(text)
    while index < length:
        while index < length and text[index] in " \t":
            index += 1
        if index >= length or text[index] == "#":
            break
        start = index
        while index < length and text[index] not in " \t":
            character = text[index]
            if character == "'":
                index += 1
                while index < length and text[index] != "'":
                    index += 2 if text[index] == "\\" and index + 1 < length else 1
                index = min(index + 1, length)
                continue
            if character == '"':
                index += 1
                while index < length and text[index] != '"':
                    index += 2 if text[index] == "\\" else 1
                index = min(index + 1, length)
                continue
            if character == "\\" and index + 1 < length:
                if text[index + 1] == "c":
                    return tokens
                index += 2
                continue
            index += 1
        tokens.append((start, index))
    return tokens


def _env_s_word(text: str) -> str:
    if text and all(character.isalnum() or character in "/._-+" for character in text):
        return text
    return "'" + text.replace("'", "'\\''") + "'"


def _delegate_env(argv: list[str]) -> int:
    real = _real_env()
    os.execv(real, [real, *argv])
    return 127


def record_tmux_argv(binary: Path, log: Path) -> None:
    """Append each tmux invocation's argv to ``log`` before the observer runs it.

    The log is the command tmux received. A header value that appears there is on
    the tmux command line.
    """

    path = binary / "tmux"
    text = path.read_text(encoding="utf-8")
    needle = "from tests.otel_observe import tmux_stub_main\n"
    if needle not in text:
        raise AssertionError("tmux observer has no stub entry point")
    insertion = (
        "import json\n"
        "from pathlib import Path\n"
        f"_argv_log = Path({str(log)!r})\n"
        "_argv_log.parent.mkdir(parents=True, exist_ok=True)\n"
        "with _argv_log.open('a', encoding='utf-8') as _argv_handle:\n"
        "    _argv_handle.write(json.dumps(sys.argv) + '\\n')\n"
        + needle
    )
    path.write_text(text.replace(needle, insertion, 1), encoding="utf-8")


def observe_coordinator_start(
    tmp: Path, monkeypatch: Any, settings: dict[str, str], *,
    prepare: Callable[[Path], None] | None = None, run: str = "otel",
) -> dict[str, Any]:
    """Start a coordinator and return the seat-wrapper environments it produced.

    ``run_record.start`` is the public launcher. The tmux stand-in runs each window
    command; the recorded environment is the one the seat wrapper process receives
    after that command's own environment replacement. ``prepare`` runs after the run
    root exists and before the seats start.
    """

    from harness import run_record

    layout = coordinator_layout(tmp)
    argv_log = tmp / "tmux-argv.jsonl"
    record_tmux_argv(layout["binary"], argv_log)
    root: Path | None = None
    watchers: list[tuple[int, str]] = []
    apply_env(monkeypatch, {**layout["env"], **settings})
    # After the environment is in place, and again once start returns: this
    # worker must not keep the decision from an earlier test, or leave its own.
    reset_process_telemetry(monkeypatch)
    try:
        root = run_record.create(
            layout["runs"], run, layout["repo"], b"Forward telemetry settings.\n")
        if prepare is not None:
            prepare(root)
        (root / "orchestrator-process.json").write_text(json.dumps({
            "schema": "factory-worker-process/1",
            "slot": "orchestrator",
            "status": "exited",
            "wrapper": {"pid": 2_000_000_001, "started": "not-running"},
            "worker": {"pid": 2_000_000_002, "started": "not-running"},
        }), encoding="utf-8")
        run_record.start(layout["runs"], run)
        # Read the watcher while it is alive. Stopping it first makes a later
        # lookup observe nothing, including after the seats are given their settings.
        deadline = time.monotonic() + 2
        while True:
            watchers = watcher_commands(root)
            if watchers or time.monotonic() >= deadline:
                break
            time.sleep(0.05)
    finally:
        if root is not None:
            stop_watchers(root)
        reset_process_telemetry()
    return {
        **layout,
        "root": root,
        "argv_log": argv_log,
        "panes": pane_environments(layout["pane_log"]),
        "watchers": watchers,
    }


def _record_environment(
    child: dict[str, str], *, window: str | None = None, log: str | None = None,
) -> None:
    log_path = log if log is not None else os.environ.get("TMUX_OBSERVE_LOG", "")
    if not log_path:
        return
    path = Path(log_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    recorded_window = window if window is not None else os.environ.get("TMUX_OBSERVE_WINDOW", "")
    row = {"window": recorded_window, "env": child}
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(row) + "\n")
