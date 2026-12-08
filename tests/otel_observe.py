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
# A4 names one 2s budget for the added wall time of a dead endpoint. One extra
# second covers scheduler delay around a single blocking timeout. Two sequential
# 2s timeouts still land near 4s and fail this bound.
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
    write_executable(
        binary / "tmux",
        "#!" + sys.executable + "\n"
        "import json, os, sys\n"
        "from pathlib import Path\n"
        "Path(os.environ['TMUX_STUB_LOG']).open('a').write(json.dumps(sys.argv[1:]) + '\\n')\n"
        "raise SystemExit(1 if 'has-session' in sys.argv[1:] else 0)\n",
    )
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
    env["FACTORY_SEAT_BILLING"] = "plan"
    for role in ("VALIDATOR", "ORCHESTRATOR", "CODER", "TESTER"):
        env[f"FACTORY_{role}_AGENT"] = "agy" if role == "ORCHESTRATOR" else "codex"
        env[f"FACTORY_{role}_MODEL"] = ""
        env[f"FACTORY_{role}_EFFORT"] = ""
    return {
        "home": home, "repo": repo, "runs": tmp / "runs", "log": log, "env": env,
        "binary": binary, "agent_env": tmp / "codex-env.json",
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


def wrapper_assignments(shell: str) -> dict[str, str]:
    import shlex

    words = shlex.split(shell)
    index = words.index("-i")
    assert words[index - 1] == "env"
    index += 1
    found = {}
    while index < len(words) and "=" in words[index] and not words[index].startswith("/"):
        key, value = words[index].split("=", 1)
        found[key] = value
        index += 1
    return found


def seat_shells(log: Path) -> dict[str, str]:
    shells = {}
    for line in log.read_text(encoding="utf-8").splitlines():
        argv = json.loads(line)
        if "new-session" in argv or "new-window" in argv:
            shell = argv[-1]
            if "lane_agent.py" not in shell:
                continue
            role = argv[argv.index("-n") + 1]
            shells[role] = shell
    return shells
