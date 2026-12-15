"""The resumed Validator can locate bounded exact-head evidence without taking authority."""
from __future__ import annotations

import hashlib
import io
import json
import os
import subprocess
import sys
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

import pytest

from factory_runtime.cli import main
from harness.run_record import SCHEMA

_RUN = "resume-fixture"
_BASE = "a" * 40
_HEAD = "b" * 40
_OLDER = "c" * 40
_VALIDATION = "validation"


def _digest(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def fixture(directory: Path, old: int = 0) -> Path:
    root = directory / _RUN
    root.mkdir()
    task = b"Recover the Validator's exact candidate evidence."
    (root / "TASK.md").write_bytes(task)
    _write(root / "harness.json", {
        "schema_version": SCHEMA, "run_id": _RUN, "resolved_commit": _BASE,
        "task_digest": _digest(task), "repository": str(directory),
        "tmux_socket": "factory-" + hashlib.sha256(str(root).encode()).hexdigest()[:20],
    })
    _write(root / "lifecycle-pr.json", {
        "head": _HEAD, "url": "https://github.com/example/project/pull/17",
        "expected_checks": ["verify/unit"],
    })
    for sub in ("validator", "orchestrator", "dialogue", "lanes"):
        (root/sub).mkdir()
    (root/"validator/inbox.jsonl").write_text('{"text":"inbox-content-not-inlined"}\n')
    (root/"orchestrator/reports.jsonl").write_text('{"text":"raw-review-not-inlined"}\n')
    (root/"orchestrator/inbox.jsonl").write_text('{"text":"orchestrator-inbox-not-inlined"}\n')
    (root/"lanes/validator.blocking").write_text('{"class":"pending-block-not-inlined"}\n')
    for index, head, status, code in [
        (0, _HEAD, "tests-passed", 0), (1, _HEAD, "tests-failed", 1),
        *((num+2, _OLDER, "tests-passed", 0) for num in range(old)),
    ]:
        attempt = root / _VALIDATION / f"{index:032x}"
        attempt.mkdir(parents=True)
        _write(attempt/"result.json", {
            "run": _RUN, "candidate": {"commit": head},
            "status": status, "exit_code": code, "acceptance": "not-evaluated",
            "finished_at": f"2026-01-10T12:{index // 60:02}:{index % 60:02}+00:00",
            "command": "retained-command-not-inlined",
            "example_provenance": "synthetic metadata" * 240,
        })
        (attempt/"output.log").write_text("full-test-output-not-inlined\n")
    return root


def _write(path: Path, value: object) -> None:
    path.write_text(json.dumps(value), encoding="utf-8")


def invoke(root: Path, *options: str, head: str = _HEAD) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        code = main(["validator-context", _RUN, "--runs", str(root.parent),
                     "--candidate", head, *options])
    return code, out.getvalue(), err.getvalue()


@pytest.fixture
def root(tmp_path: Path) -> Path:
    return fixture(tmp_path, old=2)


@pytest.fixture(autouse=True)
def github(tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A `gh` on PATH that reports the PR head written in the returned file ("" fails)."""
    bin_dir = tmp_path_factory.mktemp("gh-bin")
    head = bin_dir / "head"
    head.write_text(_HEAD)
    gh = bin_dir / "gh"
    gh.write_text(f'#!/bin/sh\nh=$(cat "{head}")\n[ -n "$h" ] || exit 1\n'
                  'printf \'{"headRefOid":"%s"}\\n\' "$h"\n'
                  f'[ -f "{head}.next" ] && mv "{head}.next" "{head}"\nexit 0\n')
    gh.chmod(0o700)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    return head


def test_exact_candidate_and_real_raw_receipt_recovery(root: Path) -> None:
    code, raw, err = invoke(root)
    assert (code, err) == (0, "")
    packet = json.loads(raw)
    assert packet["tracked_candidate"] == _HEAD
    assert packet["acceptance"] == "not-evaluated"
    for value in ("inbox-content-not-inlined", "raw-review-not-inlined",
                  "orchestrator-inbox-not-inlined", "pending-block-not-inlined",
                  "retained-command-not-inlined", "full-test-output-not-inlined", _OLDER):
        assert value not in raw
    assert [(row["status"], row["exit_code"]) for row in packet["validation"]] == [
        ("tests-passed", 0), ("tests-failed", 1),
    ]
    for row in packet["validation"]:
        original = (root / row["result"]).read_bytes()
        parsed = json.loads(original)
        assert row["receipt_digest"] == _digest(original)
        assert parsed["candidate"]["commit"] == _HEAD
        assert row["exit_code"] == parsed["exit_code"]
        assert row["status"] == parsed["status"]
        assert row["output_digest"] == _digest((root / row["output"]).read_bytes())
    for item in ("validator/inbox.jsonl", "orchestrator/reports.jsonl",
                 "orchestrator/inbox.jsonl", "lanes/validator.blocking"):
        assert packet["raw_context"][item] == _digest((root / item).read_bytes())
    assert invoke(root, "--expect-digest", packet["digest"]) == (0, raw, "")


def test_changed_evidence_or_check_policy_is_not_reused(root: Path) -> None:
    _, raw, _ = invoke(root)
    digest = json.loads(raw)["digest"]
    tracked = root / "lifecycle-pr.json"
    doc = json.loads(tracked.read_text())
    _write(tracked, {**doc, "expected_checks": ["verify/other"]})
    code, out, err = invoke(root, "--expect-digest", digest)
    assert (code, out) == (2, "")
    assert "retained context changed" in err
    _write(tracked, doc)
    with (root / "validator/inbox.jsonl").open("a") as stream:
        stream.write('{"text":"new review finding"}\n')
    code, out, err = invoke(root, "--expect-digest", digest)
    assert (code, out) == (2, "")
    assert "retained context changed" in err


def test_terminal_transition_refuses_cached_context(root: Path) -> None:
    _, raw, _ = invoke(root)
    _write(root / "lifecycle-terminal.json", {"outcome": "incomplete"})
    code, out, err = invoke(root, "--expect-digest", json.loads(raw)["digest"])
    assert (code, out) == (2, "")
    assert "retained context changed" in err


def test_stale_or_untracked_head_is_not_an_evidence_packet(root: Path) -> None:
    code, out, err = invoke(root, head=_OLDER)
    assert (code, out) == (2, "")
    assert "does not match" in err
    (root / "lifecycle-pr.json").unlink()
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert "requires a retained tracked PR" in err


def test_incomplete_or_symlinked_record_does_not_produce_a_packet(root: Path) -> None:
    attempt = root / _VALIDATION / f"{0:032x}" / "result.json"
    content = attempt.read_bytes()
    attempt.unlink()
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert "validation is incomplete" in err
    assert attempt.relative_to(root).as_posix() in err
    outside = root.parent / "outside.json"
    outside.write_bytes(content)
    attempt.symlink_to(outside)
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert f"{attempt.relative_to(root).as_posix()} is a symlink" in err


def test_validation_unavailable_before_materialization_is_not_a_pass(root: Path) -> None:
    attempt = root / _VALIDATION / f"{0:032x}" / "result.json"
    record = json.loads(attempt.read_text())
    del record["candidate"]
    _write(attempt, {**record, "requested_commit": _HEAD, "exit_code": 70,
                     "status": "validation-unavailable"})
    code, raw, err = invoke(root)
    assert (code, err) == (0, "")
    packet = json.loads(raw)
    row = packet["validation"][0]
    assert (row["status"], row["exit_code"]) == ("validation-unavailable", 70)
    assert not row["materialized"]
    assert packet["acceptance"] == "not-evaluated"
    # It ended before any check ran, so it may have no log; a later retry is still indexed.
    (attempt.parent / "output.log").unlink()
    code, raw, err = invoke(root)
    assert (code, err) == (0, "")
    row = json.loads(raw)["validation"][0]
    assert (row["output"], row["output_digest"], row["status"]) == (
        None, None, "validation-unavailable")


def test_pending_notice_is_raw_and_non_authoritative(root: Path) -> None:
    path = root / "validator/notices.jsonl"
    path.write_text('{"op":"post","id":"decision-owed","text":"do not recycle consent"}\n')
    code, raw, _ = invoke(root)
    assert code == 0
    value = json.loads(raw)
    assert value["raw_context"]["validator/notices.jsonl"] == _digest(path.read_bytes())
    assert value["acceptance"] == "not-evaluated"
    assert "decision-owed" not in raw
    path.write_text('{"op":"post"')
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert "incomplete retained" in err


@pytest.mark.parametrize("source", ["orchestrator/reports.jsonl", "dialogue/journal.jsonl"])
def test_journal_larger_than_four_mebibytes_is_hashed_in_full(root: Path, source: str) -> None:
    path = root / source
    row = b'{"text":"' + b"x" * (64 * 1024) + b'"}\n'
    digest = hashlib.sha256()
    with path.open("wb") as stream:
        for _ in range(72):
            stream.write(row)
            digest.update(row)
    assert path.stat().st_size > 4 * 1024 * 1024
    code, raw, err = invoke(root)
    assert (code, err) == (0, "")
    packet = json.loads(raw)
    assert packet["raw_context"][source] == "sha256:" + digest.hexdigest()
    assert len(raw) < 4096
    with path.open("r+b") as stream:
        stream.seek(row.index(b"x"))
        stream.write(b"y")  # Change an old byte without growing the journal.
    code, out, err = invoke(root, "--expect-digest", packet["digest"])
    assert (code, out) == (2, "")
    assert "retained context changed" in err


@pytest.mark.parametrize(("source", "limit_mib"), [
    ("orchestrator/reports.jsonl", 128), ("dialogue/journal.jsonl", 8),
])
def test_journal_above_the_retained_reader_limit_refuses(
    root: Path, source: str, limit_mib: int,
) -> None:
    path = root / source
    with path.open("wb") as stream:
        stream.truncate(limit_mib * 1024 * 1024 + 1)  # Sparse, never read in this test.
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert f"{source} must be a bounded regular retained file" in err


def test_missing_task_refuses_with_readable_context_error(root: Path) -> None:
    (root / "TASK.md").unlink()
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert "requires a retained TASK.md" in err


def test_stray_names_do_not_count_as_attempts_but_directory_work_is_bounded(tmp_path: Path) -> None:
    root = fixture(tmp_path, old=62)
    validation = root / _VALIDATION
    for name in ("notes", "manual.log", "README"):
        (validation / name).touch()
    code, raw, err = invoke(root)
    assert (code, err) == (0, "")
    assert len(json.loads(raw)["validation"]) == 2
    for i in range(257):
        (validation / f"non-attempt-{i}").touch()
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert "too many validation directory entries" in err


def test_more_than_sixty_four_matching_attempts_refuses_the_index(tmp_path: Path) -> None:
    root = fixture(tmp_path, old=63)
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert "too many validation attempts" in err


def test_seat_harness_command_gives_the_same_index(root: Path) -> None:
    # The Antigravity seat allowlist admits harness script paths, not `python -m`.
    checkout = Path(__file__).resolve().parents[1]
    run = subprocess.run(
        [sys.executable, str(checkout / "harness" / "run_record.py"), "validator-context",
         "--runs", str(root.parent), "--run", _RUN, "--commit", _HEAD],
        cwd=root.parent,
        env={"PYTHONPATH": str(checkout), "PYTHONDONTWRITEBYTECODE": "1",
             "PATH": os.environ["PATH"]},
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert (run.returncode, run.stdout, run.stderr) == invoke(root)


def test_missing_and_unsafe_run_root_errors_name_the_run(tmp_path: Path) -> None:
    missing = tmp_path / _RUN
    code, out, err = invoke(missing)
    assert (code, out) == (2, "")
    assert f"missing retained run root {_RUN}" in err
    missing.symlink_to(tmp_path, target_is_directory=True)
    code, out, err = invoke(missing)
    assert (code, out) == (2, "")
    assert f"retained run root {_RUN} is a symlink" in err


def test_unsafe_source_directory_does_not_mislabel_a_regular_file(root: Path) -> None:
    source_directory = root / "orchestrator"
    source_directory.rename(root.parent / "outside")
    source_directory.symlink_to(root.parent / "outside", target_is_directory=True)
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert "orchestrator/reports.jsonl is a symlink" in err
    source_directory.unlink()
    source_directory.write_text("not a directory")
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert "orchestrator directory for orchestrator/reports.jsonl" in err
    assert "symlink" not in err


def test_unsafe_task_and_invalid_candidate_errors_name_the_source(root: Path) -> None:
    task = root / "TASK.md"
    task.rename(root.parent / "outside-task")
    task.symlink_to(root.parent / "outside-task")
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert "retained TASK.md is a symlink" in err
    task.unlink()
    (root.parent / "outside-task").rename(task)
    relative = f"validation/{0:032x}/result.json"
    path = root / relative
    _write(path, {**json.loads(path.read_text()), "candidate": []})
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert f"invalid retained validation candidate in {relative}" in err


def test_a_pr_head_github_no_longer_shows_is_not_indexed(root: Path, github: Path) -> None:
    moved = "d" * 40
    github.write_text(moved)  # A repair push nobody has re-tracked yet.
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert f"head moved to {moved}" in err
    github.write_text("")
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert "cannot read the tracked PR's current head" in err
    github.write_text(_HEAD)
    github.with_name("head.next").write_text(moved)  # Pushed while the index is built.
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert f"head moved to {moved}" in err


@pytest.mark.parametrize("source", ["lanes/validator.blocking", "orchestrator/inbox.jsonl"])
def test_blocking_events_and_orchestrator_inbox_are_in_the_digest(root: Path, source: str) -> None:
    _, raw, _ = invoke(root)
    with (root / source).open("a") as stream:
        stream.write('{"text":"arrived after the index"}\n')
    code, out, err = invoke(root, "--expect-digest", json.loads(raw)["digest"])
    assert (code, out) == (2, "")
    assert "retained context changed" in err


def test_a_damaged_interior_row_refuses(root: Path) -> None:
    inbox = root / "validator/inbox.jsonl"
    inbox.write_text('{"text":"first"}\n{"text": truncated\n{"text":"last"}\n')
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert "damaged retained validator/inbox.jsonl row 2" in err


def test_output_log_must_be_the_regular_file_whose_digest_is_indexed(root: Path) -> None:
    _, raw, _ = invoke(root)
    log = root / _VALIDATION / f"{0:032x}" / "output.log"
    relative = log.relative_to(root).as_posix()
    log.write_text("different test output\n")
    code, out, err = invoke(root, "--expect-digest", json.loads(raw)["digest"])
    assert (code, out) == (2, "")
    assert "retained context changed" in err
    outside = root.parent / "outside.log"
    log.rename(outside)
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert f"validation is incomplete: missing {relative}" in err
    log.symlink_to(outside)
    code, out, err = invoke(root)
    assert (code, out) == (2, "")
    assert f"{relative} is a symlink" in err
