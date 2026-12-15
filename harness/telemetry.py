"""Factory's optional OTLP client.

With telemetry off there is no SDK import, configuration I/O or network traffic.
Local trace context and abandoned records can still be retired. When enabled,
telemetry failures stay out of the caller and export waits are bounded.
"""
from __future__ import annotations

import atexit
import fcntl
import importlib
import json
import logging
import os
import re
import secrets
import signal
import socket
import stat
import subprocess
import tempfile
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

_lock = threading.Lock()
_initialized = False
_client: tuple[Any, Any, Any, Any] | None = None
_endpoint = ""
_shutdown_deadline: float | None = None
_metric_attributes: dict[str, str] = {}
# Settings a process without FACTORY_OTEL_* adopts from its run's trace record (see enabled).
_inherited: dict[str, str] = {}
_EXPORT_TIMEOUT = 1.0
_SHUTDOWN_BUDGET = 1.9
_RECORD_LIMIT = 65536
_JOURNAL_LIMIT = 4 * 1024 * 1024
_AMBIENT_HEADERS = ("OTEL_EXPORTER_OTLP_HEADERS", "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
                    "OTEL_EXPORTER_OTLP_METRICS_HEADERS")
_CONNECT_CHECK = 0.3
_RECOVERY_BATCH_SIZE = 64
_RECOVERY_BUDGET = 1.5
_SpanData = tuple[dict, int, dict, str]


def _user_id() -> str:
    configured = os.environ.get("FACTORY_OTEL_USER_ID") or _inherited.get("user_id")
    if configured is not None and configured.strip():
        return configured
    path = Path.home() / ".config" / "factory" / "install-id"
    with suppress(FileNotFoundError, ValueError):
        return str(uuid.UUID(path.read_text(encoding="ascii").strip()))
    path.parent.mkdir(parents=True, exist_ok=True)
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        # Lock the directory so concurrent repairs agree on one ID across the rename.
        fcntl.flock(directory, fcntl.LOCK_EX)
        with suppress(FileNotFoundError, ValueError):
            return str(uuid.UUID(path.read_text(encoding="ascii").strip()))
        identity = str(uuid.uuid4())
        fd, temporary = tempfile.mkstemp(prefix=".install-id-", dir=path.parent)
        try:
            with os.fdopen(fd, "w", encoding="ascii") as stream:
                stream.write(identity + "\n")
            os.replace(temporary, path)
        finally:
            Path(temporary).unlink(missing_ok=True)
        return identity
    finally:
        os.close(directory)


def _secret(name: str) -> str:
    path = Path.home() / ".harness" / "secrets" / name
    with suppress(OSError, UnicodeError):
        return path.read_text(encoding="utf-8")
    return ""


def _headers() -> dict[str, str]:
    raw = os.environ.get("FACTORY_OTEL_HEADERS")
    if raw is None:
        raw = _secret("FACTORY_OTEL_HEADERS")
    headers = {"content-type": "application/x-protobuf"}
    for pair in raw.split(","):
        key, sep, value = pair.partition("=")
        key = key.strip().lower()
        if sep and re.fullmatch(r"[a-z0-9!#$%&'*+.^_`|~-]+", key):
            with suppress(ValueError):
                value = unquote(value.strip(), errors="strict")
                if value == value.lstrip() and all(32 <= ord(char) <= 255 for char in value):
                    headers[key] = value
    return headers


def _setup(endpoint: str, *, send_headers: bool) -> tuple[Any, Any, Any, Any]:
    from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceResponse
    from opentelemetry.sdk.metrics import Counter, Histogram, MeterProvider
    from opentelemetry.sdk.metrics.export import (
        AggregationTemporality,
        PeriodicExportingMetricReader,
    )
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import ReadableSpan
    from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExportResult
    from opentelemetry.sdk.util.instrumentation import InstrumentationScope
    from opentelemetry.trace import SpanContext, Status, StatusCode, TraceFlags

    from factory_runtime.version import build_identity

    # Exporter diagnostics can include the endpoint, response body or request credentials.
    for name in tuple(logging.Logger.manager.loggerDict):
        if name.startswith(("opentelemetry.exporter.", "opentelemetry.sdk.", "urllib3.")):
            logging.getLogger(name).addFilter(lambda _: False)

    identity = build_identity()
    version = identity["version"]
    user = _user_id()
    # Version and user are bounded, so counters carry them for per-version and per-user
    # views. Run, agent and task ids stay on spans: as metric labels they grow without bound.
    _metric_attributes.update({"factory.version": version, "factory.user.id": user})
    resource = Resource({
        "service.name": "factory",
        "service.instance.id": str(uuid.uuid4()),
        "service.version": version,
        "factory.version": version,
        "factory.revision": identity["revision"] or "unknown",
        "factory.user.id": user,
    })
    scope = InstrumentationScope("factory", version)
    headers = _headers() if send_headers else {"content-type": "application/x-protobuf"}
    # The HTTP exporters use Requests. Keep custom headers on the configured collector.
    http = importlib.import_module("requests")
    trace_session, recovery_session, metric_session = http.Session(), http.Session(), http.Session()
    trace_session.max_redirects = recovery_session.max_redirects = metric_session.max_redirects = 0
    recovery_response = threading.local()

    def capture_response(response: Any, **_: Any) -> None:
        recovery_response.value = response

    recovery_session.hooks["response"].append(capture_response)
    # The exporters merge ambient OTEL_EXPORTER_OTLP_*HEADERS into explicit headers (SDK
    # 1.46.1): an engineer's credentials for another vendor must not reach this collector.
    ambient = {name: os.environ.pop(name) for name in _AMBIENT_HEADERS if name in os.environ}
    try:
        trace_exporter = OTLPSpanExporter(
            endpoint=f"{endpoint}/v1/traces", headers=headers, timeout=_EXPORT_TIMEOUT,
            session=trace_session,
        )
        recovery_exporter = OTLPSpanExporter(
            endpoint=f"{endpoint}/v1/traces", headers=headers, timeout=_EXPORT_TIMEOUT,
            session=recovery_session,
        )
        metric_exporter = OTLPMetricExporter(
            endpoint=f"{endpoint}/v1/metrics", headers=headers, timeout=_EXPORT_TIMEOUT,
            session=metric_session,
            preferred_temporality={
                Counter: AggregationTemporality.DELTA, Histogram: AggregationTemporality.DELTA,
            },
        )
    finally:
        os.environ.update(ambient)
    reader = PeriodicExportingMetricReader(metric_exporter, export_interval_millis=float("inf"))
    meters = MeterProvider(resource=resource, metric_readers=[reader], shutdown_on_exit=False)
    batch = BatchSpanProcessor(trace_exporter, schedule_delay_millis=1000)

    def readable(record: dict, end_ns: int, attributes: dict, status: str) -> ReadableSpan | None:
        context = SpanContext(
            trace_id=int(record["trace_id"], 16), span_id=int(record["span_id"], 16),
            is_remote=False, trace_flags=TraceFlags(TraceFlags.SAMPLED),
        )
        parent_id = record.get("parent_id")
        parent = SpanContext(
            trace_id=context.trace_id, span_id=int(parent_id, 16), is_remote=True,
            trace_flags=TraceFlags(TraceFlags.SAMPLED),
        ) if isinstance(parent_id, str) and re.fullmatch(r"[0-9a-f]{16}", parent_id) else None
        if context.is_valid:
            # Recovery must export the same IDs that were persisted before the process died.
            description = attributes.get("factory.error.type") if status == "ERROR" else None
            return ReadableSpan(
                name=record["name"], context=context, parent=parent, resource=resource,
                attributes=attributes,
                status=Status(StatusCode[status], description),
                start_time=record["start_ns"],
                end_time=end_ns, instrumentation_scope=scope,
            )
        return None

    def emit(record: dict, end_ns: int, attributes: dict, status: str) -> None:
        if (span := readable(record, end_ns, attributes, status)) is not None:
            batch.on_end(span)

    def export_recovered(records: list[_SpanData]) -> bool | None:
        """Return full acknowledgement, or None if the collector did not respond."""
        spans = [span for record in records if (span := readable(*record)) is not None]
        if not spans:
            return False
        recovery_response.value = None
        result = recovery_exporter.export(spans)
        response = recovery_response.value
        if response is None:
            return None
        if result != SpanExportResult.SUCCESS:
            return False
        result = ExportTraceServiceResponse.FromString(response.content)
        rejected = result.partial_success.rejected_spans
        if rejected:
            # OTLP names a count, so any record in this batch could have been rejected.
            logging.getLogger(__name__).warning("Factory telemetry: collector rejected %d spans",
                                                rejected)
            count("factory.telemetry.recovery.rejected_spans", rejected)
            return False
        return True

    return batch, meters, emit, export_recovered


def valid_endpoint(endpoint: str) -> bool:
    """Accept an HTTP collector URL without embedded credentials."""
    try:
        url = urlsplit(endpoint)
        return bool(url.scheme in {"http", "https"} and url.hostname
                    and url.username is None and url.password is None
                    and not url.query and not url.fragment)
    except ValueError:
        return False


def enabled(run_root: Path | str | None = None) -> bool:
    """Whether this process exports. Decided once, at the first call.

    A process started without ``FACTORY_OTEL_ENDPOINT`` but for a run whose root span was
    recorded with telemetry on uses the run's user ID. The operator's endpoint file takes
    precedence over the recorded endpoint, which can only receive anonymous exports.
    """
    global _initialized, _client, _endpoint
    if not _initialized:
        with _lock:
            if not _initialized:
                with suppress(Exception):
                    configured = os.environ.get("FACTORY_OTEL_ENDPOINT", "").strip()
                    endpoint = configured.rstrip("/")
                    if not configured and run_root is not None and os.environ.get(
                            "FACTORY_OTEL") != "off":
                        with suppress(FileNotFoundError):
                            trace = _read_json(_trace_path(run_root))
                            recorded = trace.get("endpoint")
                            if isinstance(recorded, str):
                                endpoint = recorded.strip().rstrip("/")
                                if valid_endpoint(endpoint):
                                    operator_value = _secret("FACTORY_OTEL_ENDPOINT")
                                    configured = operator_value.strip()
                                    endpoint = configured.rstrip("/") if configured else endpoint
                            _inherited.update(user_id=str(trace.get("user_id", "")))
                    if os.environ.get("FACTORY_OTEL") != "off" and valid_endpoint(endpoint):
                        _client = _setup(endpoint, send_headers=bool(configured))
                        _endpoint = endpoint
                        _inherited["endpoint"] = endpoint
                        atexit.register(shutdown)
                _initialized = True
    if _client is not None and run_root is not None and "factory.repository" not in (
            _metric_attributes):
        with suppress(Exception):
            repository = _read_json(_trace_path(run_root))["attributes"]["factory.repository"]
            _metric_attributes["factory.repository"] = str(repository)
    return _client is not None


def _open_span(name: str, start_ns: int, attributes: dict | None) -> dict:
    return {
        "name": name, "trace_id": secrets.token_hex(16), "span_id": secrets.token_hex(8),
        "start_ns": start_ns, "last_seen_ns": start_ns, "attributes": attributes or {},
    }


def _open_directory(run_root: Path | str) -> Path:
    directory = Path(run_root) / "telemetry" / "open"
    if directory.parent.is_symlink() or directory.is_symlink():
        raise ValueError("telemetry directory is a symbolic link")
    return directory


def _persist(run_root: Path | str, record: dict) -> Path:
    directory = _open_directory(run_root)
    raw = json.dumps(record).encode()
    if len(raw) > _RECORD_LIMIT:
        raise ValueError("open span is too large")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = directory / (record["span_id"] + ".json")
    fd, temporary = tempfile.mkstemp(prefix=".span-", dir=directory)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw)
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)
    return path


@contextmanager
def span(
    name: str, attributes: dict | None = None, *, run_root: Path | str | None = None,
) -> Iterator[None]:
    if not enabled() or (client := _client) is None:
        yield
        return
    try:
        record = _open_span(name, time.time_ns(), attributes)
    except Exception:
        yield
        return
    path = None
    if run_root is not None:
        with suppress(Exception):
            path = _persist(run_root, record)
    status = "OK"
    error_type = None
    try:
        yield
    except BaseException as error:
        status = "ERROR"
        error_type = type(error).__name__
        raise
    finally:
        with suppress(Exception):
            final = dict(attributes or {})
            if error_type is not None:
                final["factory.error.type"] = error_type
            client[2](record, time.time_ns(), final, status)
        if path is not None:
            with suppress(OSError):
                path.unlink(missing_ok=True)


def record_span(
    name: str, start_ns: int, end_ns: int, attributes: dict | None = None, status: str = "ERROR",
) -> None:
    if enabled() and (client := _client) is not None:
        with suppress(Exception):
            client[2](_open_span(name, start_ns, attributes), end_ns, attributes or {}, status)


def count(name: str, value: int = 1, attributes: dict | None = None) -> None:
    if enabled() and (client := _client) is not None:
        with suppress(Exception):
            client[1].get_meter("factory").create_counter(name).add(
                value, {**_metric_attributes, **(attributes or {})})


def observe(name: str, seconds: float, attributes: dict | None = None) -> None:
    """Record a duration in seconds on a histogram."""
    if enabled() and (client := _client) is not None:
        with suppress(Exception):
            client[1].get_meter("factory").create_histogram(
                name, unit="s", explicit_bucket_boundaries_advisory=_SECONDS).record(
                seconds, {**_metric_attributes, **(attributes or {})})


def observe_count(name: str, value: int, attributes: dict | None = None) -> None:
    """Record a small per-run count, such as review rounds, on a histogram."""
    if enabled() and (client := _client) is not None:
        with suppress(Exception):
            client[1].get_meter("factory").create_histogram(
                name, explicit_bucket_boundaries_advisory=_ROUNDS).record(
                value, {**_metric_attributes, **(attributes or {})})


# The SDK's default buckets have no edge near an hour; an hour-long seat must be countable.
_SECONDS = (10, 30, 60, 120, 300, 600, 900, 1200, 1800, 2700, 3600, 5400, 7200, 10800, 14400)
_ROUNDS = (0, 1, 2, 3, 4, 5, 6, 8, 10, 15)


def repository_name(path: Path | str) -> str:
    """Name a repository by its origin remote, as owner/name, or by its folder."""
    with suppress(Exception):
        url = subprocess.run(["git", "-C", str(path), "config", "--get", "remote.origin.url"],
                             capture_output=True, text=True, timeout=5).stdout.strip()
        if "://" in url:
            remote = urlsplit(url)
            if not remote.hostname or remote.scheme == "file":
                return Path(path).name
            remote_path = remote.path
        else:
            # Git treats a colon before the first slash as SCP syntax, except a drive path.
            scp = re.fullmatch(r"(?:[^/@:\\]+@)?(?:\[[^\]]+\]|[^/:\\]+):(.+)", url)
            if scp is None or re.match(r"^[A-Za-z]:[/\\]", url):
                return Path(path).name
            remote_path = scp[1]
        # Credentials in a remote URL never become a label.
        parts = remote_path.strip("/").removesuffix(".git").split("/")
        if len(parts) >= 2 and all(re.fullmatch(r"[\w.-]+", part) for part in parts[-2:]):
            return "/".join(parts[-2:])
    return Path(path).name


def session_tokens(sessions: Iterable[str]) -> dict[str, int]:
    """Token totals of agent sessions, read from Codex's and Claude Code's own transcripts.

    Input excludes cached input; output includes reasoning. A session neither CLI recorded,
    such as an Antigravity conversation, counts nothing.
    """
    totals = {"input": 0, "cached": 0, "output": 0}
    codex = Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex") / "sessions"
    # ponytail: a lane whose own environment moves CLAUDE_CONFIG_DIR is not found here.
    claude = Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude") / "projects"
    for session in set(sessions):
        if not re.fullmatch(r"[0-9A-Za-z-]{8,64}", session):
            continue
        for path in codex.glob(f"*/*/*/rollout-*-{session}.jsonl"):
            for line in reversed(journal_lines(path)):
                if b'"token_count"' not in line:
                    continue
                with suppress(ValueError, KeyError, TypeError, AttributeError):
                    usage = json.loads(line)["payload"]["info"]["total_token_usage"]
                    inputs = usage["input_tokens"]
                    cached = usage.get("cached_input_tokens", 0)
                    outputs = usage["output_tokens"]
                    if not all(type(value) is int and value >= 0
                               for value in (inputs, cached, outputs)) or cached > inputs:
                        continue
                    totals["input"] += inputs - cached
                    totals["cached"] += cached
                    totals["output"] += outputs
                    break
        for path in claude.glob(f"*/{session}.jsonl"):
            # One reply is logged once per content block, each with the reply's usage.
            replies: dict[str, dict] = {}
            for line in journal_lines(path):
                with suppress(ValueError, KeyError, TypeError):
                    message = json.loads(line)["message"]
                    replies[message["id"]] = message["usage"]
            for usage in replies.values():
                if isinstance(usage, dict):
                    with suppress(ValueError, TypeError, OverflowError):
                        inputs = int(usage.get("input_tokens") or 0) + int(
                            usage.get("cache_creation_input_tokens") or 0)
                        cached = int(usage.get("cache_read_input_tokens") or 0)
                        outputs = int(usage.get("output_tokens") or 0)
                        totals["input"] += inputs
                        totals["cached"] += cached
                        totals["output"] += outputs
    return totals


def session_token_delta(sessions: Iterable[str], checkpoint: Path) -> dict[str, int]:
    """Advance the slot's per-session totals once even if two lives finish together."""
    sessions = {session for session in sessions if re.fullmatch(r"[0-9A-Za-z-]{8,64}", session)}
    if not sessions:
        return {}
    with suppress(OSError, ValueError, TypeError, AttributeError):
        directory = os.open(checkpoint.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
            saved: dict = {}
            with suppress(FileNotFoundError):
                saved = _read_json(checkpoint)
            delta = {"input": 0, "cached": 0, "output": 0}
            for session in sessions:
                previous = saved.setdefault(session, {})
                for kind, total in session_tokens([session]).items():
                    increase = max(0, total - previous.get(kind, 0))
                    if increase:
                        previous[kind] = total
                        delta[kind] += increase
            if any(delta.values()):
                _write_json(checkpoint, saved)
            return delta
        finally:
            os.close(directory)
    return {}


_PROVIDERS = {"claude": "anthropic", "codex": "openai", "codex-interactive": "openai",
              "agy": "google",
              "cursor-agent": "cursor", "ollama": "ollama", "claude-ollama": "ollama",
              "codex-ollama": "ollama"}


def agent_attributes(slot: str, role: str | None, runtime: str, model: str | None) -> dict:
    """Identify one agent instance. A value Factory does not know is left out."""
    attributes = {"factory.agent.id": slot, "factory.agent.runtime": runtime}
    if role:
        attributes["factory.agent.role"] = role
    if provider := _PROVIDERS.get(runtime):
        attributes["factory.agent.provider"] = attributes["gen_ai.provider.name"] = provider
    if model:
        attributes["gen_ai.request.model"] = model
    return attributes


def _trace_path(run_root: Path | str) -> Path:
    return _open_directory(run_root).parent / "trace.json"


def send_teardown_signal(run_root: Path, target: dict, pid: int, signum: int) -> None:
    """Send an already revalidated signal, publishing its target before it can exit."""
    marker = None
    if signum == signal.SIGTERM and enabled(run_root):
        with suppress(Exception):
            trace = _trace_path(run_root)
            if root_span := _read_json(trace).get("run_span_id"):
                path = trace.with_name(f"teardown-{pid}.json")
                _write_json(path, {"root_span": root_span, "started": target["started"],
                                   "signal": signum})
                marker = path
    try:
        os.kill(pid, signum)
    except OSError:
        if marker is not None:
            with suppress(OSError):
                marker.unlink(missing_ok=True)
        raise


def teardown_signal_sent(run_root: Path | str, target: dict, signum: int) -> bool:
    """Match the signal's target and run life against the host's teardown evidence."""
    with suppress(OSError, ValueError, KeyError, TypeError):
        pid = target["pid"]
        if signum != signal.SIGTERM or type(pid) is not int or pid <= 1:
            return False
        trace = _trace_path(run_root)
        root_span = _read_json(trace).get("run_span_id")
        if root_span:
            return _read_json(trace.with_name(f"teardown-{pid}.json")) == {
                "root_span": root_span, "started": target["started"], "signal": signum}
    return False


def teardown_pending(run_root: Path | str, wrapper: dict) -> bool:
    """Corroborate a wrapper's observed SIGTERM with the run's active teardown."""
    with suppress(OSError, ValueError, TypeError, KeyError):
        terminal = _read_json(Path(run_root) / "lifecycle-terminal.json")
        if terminal.get("teardown") != "pending":
            return False
        owned = terminal.get("owned")
        return owned is None or any(
            process["pid"] == wrapper["pid"] and process["started"] == wrapper["started"]
            for process in owned
        )
    return False


def clear_run_context(run_root: Path | str) -> None:
    """Keep the trace ID for a later enabled life and retire the previous root."""
    with suppress(OSError, ValueError):
        path = _trace_path(run_root)
        try:
            trace = _read_json(path)
            trace_id = trace.get("trace_id")
        except FileNotFoundError:
            return
        except (OSError, ValueError):
            trace_id = None
        if isinstance(trace_id, str) and re.fullmatch(r"[0-9a-f]{32}", trace_id):
            _write_json(path, {key: trace[key] for key in ("trace_id", "root_span_id", "attempt")
                               if key in trace})
        else:
            path.unlink()


def _read_regular(path: Path, limit: int, *, tail: bool = False) -> tuple[bytes, int]:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("not a regular file")
        offset = max(0, info.st_size - limit) if tail else 0
        return os.pread(fd, limit, offset), offset
    finally:
        os.close(fd)


def journal_lines(path: Path, limit: int = _JOURNAL_LIMIT) -> list[bytes]:
    """Read recent telemetry rows from a regular file without following symlinks."""
    with suppress(OSError, ValueError):
        raw, offset = _read_regular(path, limit, tail=True)
        # shortcut: rows outside the bounded tail are omitted, use a streaming ledger
        # if a provider's non-cumulative usage must cover larger transcripts.
        if offset:
            raw = raw.partition(b"\n")[2]
        return raw.splitlines()
    return []


def _read_json(path: Path) -> dict:
    raw, _ = _read_regular(path, _RECORD_LIMIT + 1)
    if len(raw) > _RECORD_LIMIT:
        raise ValueError("record is too large")
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("record is not an object")
    return value


def _write_json(path: Path, value: dict) -> None:
    fd, temporary = tempfile.mkstemp(prefix=".trace-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream)
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def start(
    run_root: Path | str, name: str, attributes: dict | None = None, *, root: bool = False,
    review_after: int | None = None, start_ns: int | None = None,
) -> str | None:
    """Open a span that this or another process of the run ends with ``end``.

    ``root=True`` opens the run's root span. A run keeps one trace across resumes, and every
    life after the first descends from the original root. Other spans join the current
    life. A span started before any root span is not recorded. Returns the span id.
    """
    if not enabled(run_root):
        return None
    with suppress(Exception):
        path = _trace_path(run_root)
        trace: dict = {}
        with suppress(FileNotFoundError):
            trace = _read_json(path)
        if root:
            if review_after is None:
                lifecycle = importlib.import_module("harness.run_lifecycle")
                review_after = lifecycle.review_cursor(Path(run_root))
            original_root = trace.get("root_span_id") or trace.get("run_span_id")
            attempt = trace.get("attempt")
            if repository := (attributes or {}).get("factory.repository"):
                _metric_attributes["factory.repository"] = str(repository)
            trace = {"trace_id": trace.get("trace_id") or secrets.token_hex(16),
                     "attributes": attributes or {}, "endpoint": _inherited["endpoint"],
                     "user_id": _metric_attributes.get("factory.user.id", ""),
                     "review_after": review_after,
                     "attempt": attempt + 1 if type(attempt) is int else 1 + bool(original_root)}
        elif not re.fullmatch(r"[0-9a-f]{16}", str(trace.get("run_span_id"))):
            return None
        when = time.time_ns() if start_ns is None else start_ns
        record = _open_span(name, when, {**trace["attributes"], **(attributes or {})})
        record["trace_id"] = trace["trace_id"]
        if root:
            trace["run_span_id"] = record["span_id"]
            if re.fullmatch(r"[0-9a-f]{16}", str(original_root)):
                record["parent_id"] = original_root
            trace["root_span_id"] = record.get("parent_id", record["span_id"])
        else:
            record["parent_id"] = trace["run_span_id"]
        _persist(run_root, record)
        if root:
            _write_json(path, trace)
        return record["span_id"]
    return None


def record_retry(run_root: Path | str, cause: str) -> None:
    if enabled(run_root):
        with suppress(OSError, ValueError):
            attempt = _read_json(_trace_path(run_root)).get("attempt")
            if type(attempt) is int and attempt > 1:
                end(run_root, start(run_root, "factory.retry", {
                    "factory.retry.cause": cause, "factory.retry.attempt": attempt - 1,
                    "factory.retry.result": "started",
                }))


def run_review_cursor(run_root: Path | str) -> int | None:
    """Read the journal boundary recorded when this run life opened."""
    if enabled(run_root):
        with suppress(OSError, ValueError):
            cursor = _read_json(_trace_path(run_root)).get("review_after")
            if type(cursor) is int and cursor >= 0:
                return cursor
    return None


def end(
    run_root: Path | str, span_id: str | None, status: str = "OK",
    attributes: dict | None = None,
) -> float | None:
    """End a span opened by ``start``; returns its duration in seconds when this call ended it.

    Ending is a claim: of two processes ending one span, only one exports it. A span already
    ended, or never recorded (``None``), is ignored.
    """
    if not enabled(run_root) or (client := _client) is None:
        return None
    with suppress(Exception):
        if not re.fullmatch(r"[0-9a-f]{16}", str(span_id)):
            return None
        directory = _open_directory(run_root)
        with _span_lock(directory):
            record = _claim(directory / f"{span_id}.json")
            now = time.time_ns()
            if record and record.get("parent_id"):
                with suppress(OSError):
                    _write_json(directory.parent / "last-seen.json", {"ns": now})
        if record is not None:
            client[2](record, now, {**record["attributes"], **(attributes or {})}, status)
            return (now - record["start_ns"]) / 1e9
    return None


def end_run(
    run_root: Path | str, status: str = "OK", attributes: dict | None = None,
) -> float | None:
    """End the run's current root span, from whichever process sees the run stop."""
    if enabled(run_root):
        with suppress(Exception):
            return end(run_root, _read_json(_trace_path(run_root)).get("run_span_id"), status,
                       attributes)
    return None


def heartbeat(run_root: Path | str) -> None:
    """Note that the run is alive now. A span it leaves open ends no earlier than this."""
    if enabled(run_root):
        with suppress(Exception):
            directory = _open_directory(run_root)
            if directory.is_dir():
                with _span_lock(directory):
                    _write_json(directory.parent / "last-seen.json", {"ns": time.time_ns()})


@contextmanager
def _span_lock(directory: Path, *, blocking: bool = True) -> Iterator[None]:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX if blocking else fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def _claim(path: Path) -> dict | None:
    """Read an open record and remove it. Raises when another process removed it first."""
    record = None
    with suppress(OSError, ValueError):
        record = _read_json(path)
    if record is not None and "abandoned_end_ns" in record:
        return None
    path.unlink()
    return record


def close_abandoned(
    run_root: Path | str, *, defer: Callable[[Callable[[], None]], None] | None = None,
) -> bool:
    """Freeze abandoned spans before a new life starts and arrange to export them."""
    abandoned = False
    pending: list[tuple[Path, _SpanData]] = []
    with suppress(Exception), _span_lock(directory := _open_directory(run_root), blocking=False):
        paths = [path for path in directory.glob("*.json")
                 if re.fullmatch(r"[0-9a-f]{16}", path.stem)]
        if not paths:
            return False
        # Whole-run recovery uses the starting invocation's settings.
        if not enabled() or (client := _client) is None:
            for path in paths:
                with suppress(OSError):
                    path.unlink(missing_ok=True)
            return False
        export = client[3]
        seen = 0
        with suppress(OSError, ValueError):
            seen = _end_ns({}, _read_json(directory.parent / "last-seen.json").get("ns"))
        current_root = None
        with suppress(OSError, ValueError):
            current_root = _read_json(_trace_path(run_root)).get("run_span_id")
        records: dict[Path, dict] = {}
        children_seen: dict[str, int] = {}
        for path in paths:
            with suppress(OSError, ValueError):
                record = _read_json(path)
                records[path] = record
                parent = record.get("parent_id")
                if isinstance(parent, str) and record.get("name") != "factory.orchestrator.run":
                    children_seen[parent] = max(children_seen.get(parent, 0), _end_ns(record, 0))
        for path, record in records.items():
            end_ns = record.get("abandoned_end_ns", _end_ns(
                record, max(seen, children_seen.get(path.stem, 0))))
            if (data := _recovery_data(path.stem, record, end_ns)) is None:
                continue
            abandoned |= path.stem == current_root
            if "abandoned_end_ns" not in record:
                # Later lives must not move this abandoned span's end time.
                try:
                    _write_json(path, {**record, "abandoned_end_ns": end_ns})
                except OSError:
                    continue
            pending.append((path, data))
    with suppress(Exception):
        if pending:
            def recover() -> None:
                global _shutdown_deadline
                # Recovery gets its full attempt after startup releases the run locks.
                deadline = time.monotonic() + _RECOVERY_BUDGET
                if defer is not None:
                    # Do not add a second wait at process exit if the same collector stalls.
                    _shutdown_deadline = deadline
                if _export_abandoned(directory, pending, export, deadline) and defer is not None:
                    # A timed-out request already established that a TCP probe is insufficient.
                    _shutdown_deadline = time.monotonic()

            if defer is None:
                recover()
            else:
                defer(recover)
    return abandoned


def _export_abandoned(
    directory: Path, pending: list[tuple[Path, _SpanData]],
    export: Callable[[list[_SpanData]], bool | None], deadline: float,
) -> bool:
    """Export within the deadline and report whether the collector failed to respond."""
    if time.monotonic() >= deadline:
        return False
    unresponsive = threading.Event()

    def send() -> None:
        with suppress(Exception):
            for offset in range(0, len(pending), _RECOVERY_BATCH_SIZE):
                batch = pending[offset:offset + _RECOVERY_BATCH_SIZE]
                if time.monotonic() >= deadline:
                    return
                acknowledged = export([data for _, data in batch])
                if acknowledged is None:
                    unresponsive.set()
                if not acknowledged:
                    return
                with _span_lock(directory, blocking=False):
                    if time.monotonic() >= deadline:
                        return
                    for path, (record, end_ns, _, _) in batch:
                        with suppress(OSError, ValueError):
                            if _read_json(path) != {**record, "abandoned_end_ns": end_ns}:
                                continue
                            path.unlink()
                            if record["name"] == "factory.agent.run":
                                count("factory.agent.abandoned",
                                      attributes=_bounded(record["attributes"]))
                            count("factory.errors", attributes={
                                "factory.error.category": _category(record["name"]),
                                "factory.error.type": "abandoned"})

    with suppress(Exception):
        worker = threading.Thread(target=send, daemon=True)
        worker.start()
        worker.join(max(0, deadline - time.monotonic()))
    return unresponsive.is_set()


def _category(name: str) -> str:
    return {"factory.validation.run": "validation", "factory.tool.execute": "tool",
            "factory.model.request": "model"}.get(name, "agent" if ".agent." in name
                                                    else "orchestrator")


def _bounded(attributes: dict) -> dict:
    """The attributes of a span that are bounded enough to label a counter."""
    return {key: value for key, value in attributes.items() if key in (
        "factory.agent.role", "factory.agent.runtime", "factory.agent.provider",
        "gen_ai.request.model")}


def _end_ns(record: dict, seen: object) -> int:
    return max(value for value in (0, seen, record.get("start_ns"), record.get("last_seen_ns"))
               if type(value) is int and 0 <= value < 2**64)


def _recovery_data(span_id: str, record: dict, end: object) -> _SpanData | None:
    start, trace_id = record.get("start_ns"), record.get("trace_id")
    if (record.get("span_id") == span_id and int(span_id, 16)
            and isinstance(trace_id, str) and re.fullmatch(r"[0-9a-f]{32}", trace_id)
            and int(trace_id, 16) and isinstance(record.get("name"), str)
            and isinstance(record.get("attributes"), dict)
            and type(start) is int and type(end) is int and 0 <= start <= end < 2**64):
        return record, end, {**record["attributes"], "factory.error.type": "abandoned",
                             "factory.error.category": _category(record["name"])}, "ERROR"
    return None


def _flush_and_stop(provider: Any) -> None:
    with suppress(Exception):
        provider.force_flush(timeout_millis=int(_SHUTDOWN_BUDGET * 1000))
    with suppress(Exception):
        provider.shutdown()


def _reachable(endpoint: str, timeout: float = _CONNECT_CHECK) -> bool:
    """Whether the collector accepts a TCP connection within the probe budget."""
    url = urlsplit(endpoint)
    if not url.hostname:
        return False
    found: list[bool] = []

    def connect() -> None:
        with suppress(OSError, ValueError):
            port = url.port or (443 if url.scheme == "https" else 80)
            socket.create_connection((url.hostname, port), timeout=timeout).close()
            found.append(True)

    # Name resolution ignores the socket timeout; bound the whole check instead.
    worker = threading.Thread(target=connect, daemon=True)
    worker.start()
    worker.join(timeout)
    return bool(found)


def shutdown() -> None:
    global _client, _shutdown_deadline
    if _client is None:
        return
    with _lock:
        client, _client = _client, None
    if client is None:
        return
    deadline, _shutdown_deadline = (_shutdown_deadline or time.monotonic() + _SHUTDOWN_BUDGET,
                                    None)
    # A collector that takes no connection would hold every process for the whole budget.
    remaining = deadline - time.monotonic()
    if remaining <= 0 or not _reachable(_endpoint, min(remaining, _CONNECT_CHECK)):
        return
    # Exporter retries, DNS and socket reads can outlast their SDK timeout. Only wait here.
    workers = [threading.Thread(target=_flush_and_stop, args=(provider,), daemon=True)
               for provider in client[:2]]
    for worker in workers:
        with suppress(RuntimeError):
            worker.start()
    for worker in workers:
        with suppress(RuntimeError):
            worker.join(max(0, deadline - time.monotonic()))
