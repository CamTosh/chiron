"""Read a compact index of retained Validator evidence; never grant acceptance or resume a seat.

The index stands for the run only while it is true: the tracked PR still has that head on
GitHub, every retained journal row parses, and each indexed output log is the regular file
whose digest it records. Anything else refuses, and the Validator reads the raw evidence.
"""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import json
import os
import re
import stat
import subprocess
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

_RUN_SCHEMA = "factory-harness/3"
_RUN_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
_SHA = re.compile(r"[0-9a-f]{40}")
_ATTEMPT = re.compile(r"[0-9a-f]{32}")
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
_PR_URL = re.compile(r"https://github\.com/[^/]+/[^/]+/pull/[1-9][0-9]*")
_MAX_RECORD = 128 * 1024
_MAX_JOURNAL = 4 * 1024 * 1024
# Match the retained readers in harness/orchestrator_channel.py and harness/lane_dialogue.py
# without importing the source-only harness into the distributed CLI.
_SOURCE_LIMITS = {
    "orchestrator/reports.jsonl": 128 * 1024 * 1024,
    "orchestrator/inbox.jsonl": 128 * 1024 * 1024,
    "dialogue/journal.jsonl": 8 * 1024 * 1024,
    "lanes/validator.blocking": 1024 * 1024,  # harness/attention_gate.py _MAX_BLOCKING_BYTES
}
_MAX_OUTPUT = 256 * 1024 * 1024
_HASH_CHUNK = 64 * 1024
_MAX_ATTEMPTS = 64
_MAX_VALIDATION_ENTRIES = 256
_SOURCES = (
    "lifecycle-terminal.json",
    "validator-mode.json",
    "validator/inbox.jsonl",
    "validator/notices.jsonl",
    "orchestrator/reports.jsonl",
    "orchestrator/inbox.jsonl",
    "orchestrator/OUTSTANDING-WORK.md",
    "dialogue/journal.jsonl",
    "lanes/validator.blocking",
)
#: One JSON object per line; a damaged row refuses rather than hiding in a digest.
_JSONL = frozenset(path for path in _SOURCES
                   if path.endswith(".jsonl") or path.endswith(".blocking"))
_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_Stamp = tuple[int, int, int, int, int, int]


def _stamp(info: os.stat_result) -> _Stamp:
    return (info.st_dev, info.st_ino, info.st_mode, info.st_size,
            info.st_mtime_ns, info.st_ctime_ns)


def _digest(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def _path_problem(
    parent: int | None, name: str | Path, label: str, error: OSError,
) -> ValueError:
    if error.errno == errno.ENOENT:
        return ValueError(f"missing retained {label}")
    if error.errno in {errno.ELOOP, errno.ENOTDIR}:
        try:
            info = os.stat(name, dir_fd=parent, follow_symlinks=False)
        except OSError:
            pass
        else:
            if stat.S_ISLNK(info.st_mode):
                return ValueError(f"retained {label} is a symlink; refusing to follow it")
    return ValueError(f"cannot read retained {label}: {error.strerror or type(error).__name__}")


@contextmanager
def _dir(parent: int, name: str, *, label: str | None = None) -> Iterator[int]:
    try:
        fd = os.open(name, _DIR_FLAGS, dir_fd=parent)
    except FileNotFoundError:
        raise
    except OSError as error:
        raise _path_problem(parent, name, label or name, error) from error
    try:
        yield fd
    finally:
        os.close(fd)


def _bytes(
    parent: int, name: str, limit: int, *, missing_ok: bool = False,
    stamps: dict[str, _Stamp | None] | None = None, entry: str = "",
    label: str | None = None,
) -> bytes | None:
    subject = label or name
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    except FileNotFoundError as error:
        if missing_ok:
            return None
        raise _path_problem(parent, name, subject, error) from error
    except OSError as error:
        raise _path_problem(parent, name, subject, error) from error
    with os.fdopen(fd, "rb") as stream:
        a = os.fstat(stream.fileno())
        if not stat.S_ISREG(a.st_mode) or a.st_size > limit:
            raise ValueError(f"{subject} must be a bounded regular retained file")
        data = stream.read(limit + 1)
        b = os.fstat(stream.fileno())
    if len(data) != a.st_size or _stamp(a) != _stamp(b):
        raise ValueError(f"{subject} changed while reading; retry or use native resume")
    if stamps is not None:
        stamps[entry] = _stamp(b)
    return data


def _doc(data: bytes | None) -> dict[str, Any]:
    result = json.loads(data if data is not None else b"null")
    if not isinstance(result, dict):
        raise ValueError("expected an object in the retained Factory record")
    return result


def _source(
    parent: int, name: str, limit: int, *, label: str, stamp_only: bool,
) -> tuple[str | None, _Stamp]:
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    except FileNotFoundError:
        raise
    except OSError as error:
        raise _path_problem(parent, name, label, error) from error
    with os.fdopen(fd, "rb", buffering=0) as stream:
        info = os.fstat(stream.fileno())
        before = _stamp(info)
        if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
            raise ValueError(f"{label} must be a bounded regular retained file")
        if stamp_only:
            return None, before
        digest = hashlib.sha256()
        remaining = info.st_size
        rows = label in _JSONL
        pending, row = b"", 0
        while remaining:
            data = stream.read(min(_HASH_CHUNK, remaining))
            if not data:
                raise ValueError(f"{label} changed while reading; retry or use native resume")
            digest.update(data)
            remaining -= len(data)
            if rows:
                *complete, pending = (pending + data).split(b"\n")
                for line in complete:
                    row += 1
                    _row(line, label, row)
        if stream.read(1) or _stamp(os.fstat(stream.fileno())) != before:
            raise ValueError(f"{label} changed while reading; retry or use native resume")
        if pending:
            raise ValueError(f"incomplete retained {label}; read the native evidence instead")
        return "sha256:" + digest.hexdigest(), before


def _row(line: bytes, label: str, number: int) -> None:
    try:
        parsed = json.loads(line)
    except ValueError:
        parsed = None
    if not isinstance(parsed, dict):
        raise ValueError(f"damaged retained {label} row {number}; read the native evidence "
                         "instead")


def _lstamp(parent: int, name: str) -> _Stamp | None:
    try:
        return _stamp(os.stat(name, dir_fd=parent, follow_symlinks=False))
    except FileNotFoundError:
        return None


def _same_remote_head(url: str, candidate: str) -> None:
    remote = _remote_head(url)
    if remote is None:
        raise ValueError("cannot read the tracked PR's current head from GitHub; recheck it and "
                         "use the ordinary resume path")
    if remote != candidate:
        raise ValueError(f"the tracked PR's head moved to {remote}; re-track the PR at its new "
                         "head before indexing its evidence")


def _remote_head(url: str) -> str | None:
    """The tracked PR's head as GitHub shows it now, read like harness/run_record.py's
    github_command (gh outside any repository and Git configuration); None if unreadable."""
    from factory_runtime.kindex_workspace import mark_no_index

    env = {key: os.environ[key] for key in (
        "HOME", "USER", "PATH", "LANG", "LC_ALL", "TMPDIR", "XDG_CONFIG_HOME", "GH_CONFIG_DIR",
        "GH_TOKEN", "GITHUB_TOKEN",
    ) if key in os.environ}
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GH_HOST="github.com")
    try:
        with tempfile.TemporaryDirectory(prefix="factory-github-") as temporary:
            mark_no_index(Path(temporary))
            shown = subprocess.run(["gh", "pr", "view", url, "--json", "headRefOid"],
                                   cwd=temporary, env=env, capture_output=True, text=True,
                                   timeout=20, check=False)
        head = json.loads(shown.stdout).get("headRefOid") if shown.returncode == 0 else None
    except (OSError, ValueError, AttributeError, subprocess.SubprocessError):
        return None
    return head if isinstance(head, str) and _SHA.fullmatch(head) else None


def _refs(root: int, *, stamp_only: bool = False) -> tuple[
    dict[str, str | None], dict[str, _Stamp | None]
]:
    refs: dict[str, str | None] = {}
    stamps: dict[str, _Stamp | None] = {}
    for path in _SOURCES:
        directory, _, name = path.rpartition("/")
        try:
            if not directory:
                refs[path], stamps[path] = _source(
                    root, name, _MAX_RECORD, label=path, stamp_only=stamp_only,
                )
            else:
                limit = _SOURCE_LIMITS.get(path, _MAX_JOURNAL)
                with _dir(root, directory, label=f"{directory} directory for {path}") as parent:
                    refs[path], stamps[path] = _source(
                        parent, name, limit, label=path, stamp_only=stamp_only,
                    )
        except FileNotFoundError:
            refs[path], stamps[path] = None, None
        except OSError as exc:
            raise ValueError(f"cannot read retained {path}: {exc.strerror}") from exc
    return refs, stamps


def _attempt(raw: bytes, run: str, candidate: str, result_path: str) -> dict[str, Any] | None:
    """The indexed fields of one exact-candidate receipt; None for another candidate."""
    record = _doc(raw)
    if record.get("run") != run:
        raise ValueError("retained validation names another run")
    materialized = record.get("candidate", {})
    if not isinstance(materialized, dict):
        raise ValueError(f"invalid retained validation candidate in {result_path}")
    head = materialized.get("commit", record.get("requested_commit"))
    if head != candidate:
        return None
    if record.get("acceptance") != "not-evaluated":
        raise ValueError("unrecognized retained validation receipt")
    status, code = record.get("status"), record.get("exit_code")
    if not isinstance(status, str) or status not in {
        "tests-passed", "tests-failed", "tests-timed-out",
        "validation-failed", "validation-unavailable",
        "command-not-found", "command-not-executable",
    } or type(code) is not int or (status == "tests-passed") != (code == 0):
        raise ValueError("invalid retained validation outcome")
    finished = record.get("finished_at")
    try:
        stamp = dt.datetime.fromisoformat(finished) if isinstance(finished, str) else None
    except ValueError:
        stamp = None
    if stamp is None or stamp.tzinfo is None:
        raise ValueError("retained validation has no completion time")
    return {"materialized": bool(materialized), "status": status, "exit_code": code,
            "finished_at": stamp.astimezone(dt.UTC).isoformat()}


def _attempts(
    root: int, run: str, candidate: str, stamps: dict[str, _Stamp | None], *,
    stamps_only: bool = False,
) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    try:
        os.stat("validation", dir_fd=root, follow_symlinks=False)
    except FileNotFoundError:
        return []
    with _dir(root, "validation") as parent:
        with os.scandir(parent) as entries:
            count = 0
            for i, entry in enumerate(entries):
                if i >= _MAX_VALIDATION_ENTRIES:
                    raise ValueError("too many validation directory entries; use the full record")
                if not _ATTEMPT.fullmatch(entry.name):
                    continue
                count += 1
                if count > _MAX_ATTEMPTS:
                    raise ValueError("too many validation attempts; use the full retained record")
                report = f"validation/{entry.name}"
                result_path = f"{report}/result.json"
                output_path = f"{report}/output.log"
                with _dir(parent, entry.name, label=report) as attempt:
                    # Both passes stamp every attempt's log, so a log that appears, disappears
                    # or changes between them refuses like a changed receipt.
                    stamps[f"{entry.name}/output.log"] = _lstamp(attempt, "output.log")
                    if stamps_only:
                        try:
                            info = os.stat("result.json", dir_fd=attempt, follow_symlinks=False)
                        except OSError as error:
                            problem = _path_problem(attempt, "result.json", result_path, error)
                            raise problem from error
                        stamps[entry.name] = _stamp(info)
                        continue
                    raw = _bytes(attempt, "result.json", _MAX_RECORD, missing_ok=True,
                                 stamps=stamps, entry=entry.name, label=result_path)
                    if raw is None:
                        raise ValueError(f"validation is incomplete: missing {result_path}")
                    row = _attempt(raw, run, candidate, result_path)
                    if row is None:
                        continue
                    log: str | None = output_path
                    output: str | None = None
                    try:
                        output, _ = _source(attempt, "output.log", _MAX_OUTPUT,
                                            label=output_path, stamp_only=False)
                    except FileNotFoundError:
                        # Only an attempt that ended before its check ran (materializing, LFS)
                        # has no log; validate_candidate.py records it as exit 70.
                        if row["exit_code"] != 70 or row["status"] not in (
                                "validation-failed", "validation-unavailable"):
                            raise ValueError(
                                f"validation is incomplete: missing {output_path}") from None
                        log = None
                found.append({
                    "result": result_path,
                    "output": log,
                    "output_digest": output,
                    "receipt_digest": _digest(raw),
                    **row,
                })
    return sorted(found, key=lambda record: (record["finished_at"], record["result"]))


def validator_context(
    runs: Path, run: str, candidate: str, *, expected_digest: str | None = None,
) -> dict[str, Any]:
    """Index exact-head mechanical results while pointing back to undecided raw evidence."""
    if not _SHA.fullmatch(candidate):
        raise ValueError("validator-context requires an exact 40-character candidate SHA")
    if expected_digest is not None and not _DIGEST.fullmatch(expected_digest):
        raise ValueError("invalid expected context digest")
    if not _RUN_NAME.fullmatch(run):
        raise ValueError("invalid run name")
    path = runs.resolve() / run
    try:
        root = os.open(path, _DIR_FLAGS)
    except OSError as error:
        raise _path_problem(None, path, f"run root {run}", error) from error
    try:
        meta_raw = _bytes(root, "harness.json", _MAX_RECORD)
        meta = _doc(meta_raw)
        task = _bytes(root, "TASK.md", _MAX_RECORD, missing_ok=True)
        if task is None:
            raise ValueError("validator-context requires a retained TASK.md")
        task_digest = _digest(task)
        base = meta.get("resolved_commit")
        if (
            meta.get("schema_version") != _RUN_SCHEMA or meta.get("run_id") != run
            or meta.get("task_digest") != task_digest
            or not isinstance(base, str) or not _SHA.fullmatch(base)
        ):
            raise ValueError("invalid retained task identity")
        tracked = _bytes(root, "lifecycle-pr.json", _MAX_RECORD, missing_ok=True)
        if tracked is None:
            raise ValueError("validator-context requires a retained tracked PR")
        tracked_doc = _doc(tracked)
        if tracked_doc.get("head") != candidate:
            raise ValueError("candidate does not match the retained tracked PR head")
        url = tracked_doc.get("url")
        if not isinstance(url, str) or not _PR_URL.fullmatch(url):
            raise ValueError("invalid retained tracked PR")
        # Tracking moves only when someone re-tracks. A repair push without that leaves the
        # retained head behind GitHub's, and its evidence describes code no longer under review.
        _same_remote_head(url, candidate)
        # The second snapshot detects movement while collecting. It is not a lock on GitHub
        # or later evidence and does not turn a digest into an authorization.
        refs, source_stamps = _refs(root)
        stamps: dict[str, _Stamp | None] = {}
        checked_stamps: dict[str, _Stamp | None] = {}
        attempts = _attempts(root, run, candidate, stamps)
        if not attempts:
            raise ValueError("no retained validation for this candidate; read the full evidence")
        _attempts(root, run, candidate, checked_stamps, stamps_only=True)
        if (
            checked_stamps != stamps or _refs(root, stamp_only=True)[1] != source_stamps
            or _bytes(root, "harness.json", _MAX_RECORD) != meta_raw
            or _bytes(root, "TASK.md", _MAX_RECORD) != task
            or _bytes(root, "lifecycle-pr.json", _MAX_RECORD) != tracked
        ):
            raise ValueError("retained evidence advanced; refresh the context before using it")
        _same_remote_head(url, candidate)  # Again: a push while indexing refuses too.
    finally:
        os.close(root)
    packet = {
        "schema": "factory-validator-context/1",
        "role": "validator",
        "run": run,
        "task": {"path": "TASK.md", "digest": task_digest, "base_commit": base},
        "tracked_candidate": candidate,
        "tracked_pr_digest": _digest(tracked),
        "validation": attempts,
        "raw_context": refs,
        "acceptance": "not-evaluated",
        "note": "Evidence index only. GitHub showed this head for the tracked PR when it was "
        "indexed. Read the raw task, inbox, blocking events, dialogue and review before "
        "judging. Missing means not observed, not approved. Each output log is listed with "
        "the digest of the bytes indexed; an attempt that ended before its check ran has none.",
    }
    digest = _digest(json.dumps(packet, sort_keys=True, separators=(",", ":")).encode("utf-8"))
    if expected_digest is not None and digest != expected_digest:
        raise ValueError("retained context changed; read current evidence rather than reusing it")
    return {**packet, "digest": digest}
