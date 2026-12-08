"""Factory's optional OTLP client.

With telemetry off there is no SDK import, configuration I/O or network traffic.
Explicit abandoned-record cleanup still removes local records. When enabled,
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
import stat
import tempfile
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

_lock = threading.Lock()
_initialized = False
_client: tuple[Any, Any, Any] | None = None
_EXPORT_TIMEOUT = 1.0
_SHUTDOWN_BUDGET = 1.9
_RECORD_LIMIT = 65536


def _user_id() -> str:
    configured = os.environ.get("FACTORY_OTEL_USER_ID")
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


def _headers() -> dict[str, str]:
    raw = os.environ.get("FACTORY_OTEL_HEADERS")
    if raw is None:
        path = Path.home() / ".harness" / "secrets" / "FACTORY_OTEL_HEADERS"
        try:
            raw = path.read_text(encoding="utf-8")
        except OSError:
            raw = ""
    # An explicit mapping also prevents the exporters consulting ambient OTEL_* headers.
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


def _setup(endpoint: str) -> tuple[Any, Any, Any]:
    from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.metrics import Counter, MeterProvider
    from opentelemetry.sdk.metrics.export import (
        AggregationTemporality,
        PeriodicExportingMetricReader,
    )
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import ReadableSpan
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.sdk.util.instrumentation import InstrumentationScope
    from opentelemetry.trace import SpanContext, Status, StatusCode, TraceFlags

    from factory_runtime.version import build_identity

    # Exporter diagnostics can include the endpoint, response body or request credentials.
    for name in tuple(logging.Logger.manager.loggerDict):
        if name.startswith(("opentelemetry.exporter.", "opentelemetry.sdk.", "urllib3.")):
            logging.getLogger(name).addFilter(lambda _: False)

    identity = build_identity()
    version = identity["version"]
    resource = Resource({
        "service.name": "factory",
        "service.version": version,
        "factory.version": version,
        "factory.revision": identity["revision"] or "unknown",
        "factory.user.id": _user_id(),
    })
    scope = InstrumentationScope("factory", version)
    headers = _headers()
    # The HTTP exporters use Requests. Keep custom headers on the configured collector.
    http = importlib.import_module("requests")
    trace_session, metric_session = http.Session(), http.Session()
    trace_session.max_redirects = metric_session.max_redirects = 0
    trace_exporter = OTLPSpanExporter(
        endpoint=f"{endpoint}/v1/traces", headers=headers, timeout=_EXPORT_TIMEOUT,
        session=trace_session,
    )
    metric_exporter = OTLPMetricExporter(
        endpoint=f"{endpoint}/v1/metrics", headers=headers, timeout=_EXPORT_TIMEOUT,
        session=metric_session, preferred_temporality={Counter: AggregationTemporality.DELTA},
    )
    reader = PeriodicExportingMetricReader(metric_exporter, export_interval_millis=float("inf"))
    meters = MeterProvider(resource=resource, metric_readers=[reader], shutdown_on_exit=False)
    batch = BatchSpanProcessor(trace_exporter, schedule_delay_millis=1000)

    def emit(record: dict, end_ns: int, attributes: dict, status: str) -> None:
        context = SpanContext(
            trace_id=int(record["trace_id"], 16), span_id=int(record["span_id"], 16),
            is_remote=False, trace_flags=TraceFlags(TraceFlags.SAMPLED),
        )
        if context.is_valid:
            # Recovery must export the same IDs that were persisted before the process died.
            description = attributes.get("factory.error.type") if status == "ERROR" else None
            batch.on_end(ReadableSpan(
                name=record["name"], context=context, resource=resource, attributes=attributes,
                status=Status(StatusCode[status], description),
                start_time=record["start_ns"],
                end_time=end_ns, instrumentation_scope=scope,
            ))

    return batch, meters, emit


def enabled() -> bool:
    global _initialized, _client
    if not _initialized:
        with _lock:
            if not _initialized:
                with suppress(Exception):
                    endpoint = os.environ.get("FACTORY_OTEL_ENDPOINT", "").strip().rstrip("/")
                    if endpoint and os.environ.get("FACTORY_OTEL") != "off":
                        url = urlsplit(endpoint)
                        if (url.scheme in {"http", "https"} and url.hostname
                                and not url.query and not url.fragment):
                            _client = _setup(endpoint)
                            atexit.register(shutdown)
                _initialized = True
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
            client[1].get_meter("factory").create_counter(name).add(value, attributes)


def close_abandoned(run_root: Path | str) -> None:
    with suppress(OSError, ValueError):
        directory = _open_directory(run_root)
        for path in directory.glob("*.json"):
            if not re.fullmatch(r"[0-9a-f]{16}", path.stem):
                continue
            with suppress(Exception):
                if enabled() and (client := _client) is not None:
                    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                    with os.fdopen(fd, "rb") as stream:
                        if stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                            raw = stream.read(_RECORD_LIMIT + 1)
                            if len(raw) <= _RECORD_LIMIT:
                                _recover(client[2], path.stem, json.loads(raw))
            with suppress(OSError):
                path.unlink(missing_ok=True)


def _recover(emit: Any, span_id: str, record: dict) -> None:
    start, end = record["start_ns"], record["last_seen_ns"]
    if (record["span_id"] == span_id and re.fullmatch(r"[0-9a-f]{32}", record["trace_id"])
            and isinstance(record["name"], str) and isinstance(record["attributes"], dict)
            and type(start) is int and type(end) is int and 0 <= start <= end < 2**64):
        emit(record, end, {**record["attributes"], "factory.error.type": "abandoned"}, "ERROR")


def _flush_and_stop(provider: Any) -> None:
    with suppress(Exception):
        provider.force_flush(timeout_millis=int(_SHUTDOWN_BUDGET * 1000))
    with suppress(Exception):
        provider.shutdown()


def shutdown() -> None:
    global _client
    if _client is None:
        return
    with _lock:
        client, _client = _client, None
    if client is None:
        return
    # Exporter retries, DNS and socket reads can outlast their SDK timeout. Only wait here.
    deadline = time.monotonic() + _SHUTDOWN_BUDGET
    workers = [threading.Thread(target=_flush_and_stop, args=(provider,), daemon=True)
               for provider in client[:2]]
    for worker in workers:
        with suppress(RuntimeError):
            worker.start()
    for worker in workers:
        with suppress(RuntimeError):
            worker.join(max(0, deadline - time.monotonic()))
