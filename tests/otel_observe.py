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


def assert_resource(resource: dict[str, Any], *, user_id: str) -> None:
    """Resource attributes on every signal.

    Version and revision come from ``build_identity()``.
    """

    from factory_runtime.version import build_identity

    identity = build_identity()
    assert resource["service.name"] == "factory"
    assert resource["service.version"] == identity["version"]
    assert resource["factory.version"] == identity["version"]
    assert resource["factory.revision"] == identity["revision"]
    assert identity["revision"]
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
    home.mkdir()
    repo = git_repo(tmp / "source")
    binary = tmp / "bin"
    binary.mkdir()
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


def watcher_commands(root: Path) -> list[tuple[int, str]]:
    needle = f"-m harness.run_lifecycle {root}"
    result = subprocess.run(
        ["ps", "eww", "-ax", "-o", "pid=,command="],
        capture_output=True, text=True, check=True,
    )
    found = []
    for line in result.stdout.splitlines():
        pid_text, _, command = line.strip().partition(" ")
        if needle in command and pid_text.isdigit():
            found.append((int(pid_text), command))
    return found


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

    The pane receives the session environment (the first client's), plus ``-e`` and
    ``set-environment``. The window command then runs there, so a shell can expand
    ``$FACTORY_OTEL_HEADERS`` into the process ``env`` builds. The stand-in ``env``
    is first on that pane's PATH and records the environment the wrapper would get.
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
            f"  {env_path} --dump-shell",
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


def _load_session(path: Path) -> dict[str, str]:
    if path.is_file():
        saved = json.loads(path.read_text(encoding="utf-8"))
        return {str(key): str(value) for key, value in saved["env"].items()}
    env = dict(os.environ)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"env": env}), encoding="utf-8")
    return env


def _save_session(path: Path, env: dict[str, str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"env": env}), encoding="utf-8")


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


def tmux_stub_main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    socket, command = _client_command(args)
    if not command:
        return 0
    sub, rest = command[0], command[1:]
    state = _session_file(socket)
    if sub == "has-session":
        _load_session(state)
        return 1
    if sub == "set-environment":
        env = _load_session(state)
        _apply_set_environment(rest, env)
        _save_session(state, env)
        return 0
    if sub in {"new-session", "new-window"}:
        return _run_window(state, rest)
    return 0


def _run_window(state: Path, rest: list[str]) -> int:
    name, overlays, cwd, command = _window_invocation(rest)
    pane = dict(_load_session(state))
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
        _record_environment(dict(os.environ))
        return 0
    parsed = _parse_env(args)
    if parsed is None:
        return _delegate_env(args)
    child, command = parsed
    if command and _is_wrapper(command):
        _record_environment(child)
        return 0
    return _delegate_env(args)


def _is_wrapper(command: list[str]) -> bool:
    return any(Path(part).name in _WRAPPERS for part in command)


def _parse_env(argv: list[str]) -> tuple[dict[str, str], list[str]] | None:
    clear = False
    removed: list[str] = []
    index = 0
    while index < len(argv):
        arg = argv[index]
        if arg == "--":
            index += 1
            break
        if arg in {"-i", "-"}:
            clear = True
            index += 1
            continue
        if arg == "-u" and index + 1 < len(argv):
            removed.append(argv[index + 1])
            index += 2
            continue
        if arg.startswith("-u") and len(arg) > 2:
            removed.append(arg[2:])
            index += 1
            continue
        if arg.startswith("-"):
            return None
        break
    child: dict[str, str] = {} if clear else dict(os.environ)
    for name in removed:
        child.pop(name, None)
    while index < len(argv) and "=" in argv[index]:
        key, value = argv[index].split("=", 1)
        if not key:
            break
        child[key] = value
        index += 1
    return child, argv[index:]


def _delegate_env(argv: list[str]) -> int:
    os.execv("/usr/bin/env", ["/usr/bin/env", *argv])
    return 127


def _record_environment(child: dict[str, str]) -> None:
    log = os.environ.get("TMUX_OBSERVE_LOG")
    if not log:
        return
    path = Path(log)
    path.parent.mkdir(parents=True, exist_ok=True)
    row = {"window": os.environ.get("TMUX_OBSERVE_WINDOW", ""), "env": child}
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(row) + "\n")
