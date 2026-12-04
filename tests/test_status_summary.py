"""``status --summary`` is a few readable lines (booking#199: the JSON dump was unreadable)."""
from __future__ import annotations

import json
from pathlib import Path

from harness import lane_dialogue, run_record


def _doc(validation: list[dict[str, object]]) -> dict[str, object]:
    return {"repository": "/repo", "resolved_commit": "abc" * 10,
            "seats": {"orchestrator": {"native": True, "phase": "started",
                                       "process_state": "alive"},
                      "validator": {"native": True, "process_state": "unavailable",
                                    "detail": "session record unreadable"}},
            "validation": validation}


def test_summary_names_seats_lanes_validation_and_open_questions(tmp_path: Path) -> None:
    (tmp_path / "tmux-lanes").mkdir()
    (tmp_path / "tmux-lanes/coder-watch.json").write_text(json.dumps(
        {"status": "watching", "completion_claim": True,
         "dialog": {"kinds": ["hook_trust"], "digest": "x"}}))
    lane_dialogue.record_question(tmp_path, "coder", "Merge dev first?")
    text = run_record.status_summary(tmp_path, _doc([
        {"status": "command-not-found", "exit_code": 127, "finished_at": "2026-12-04T10:00",
         "candidate": {"commit": "def" * 10}, "error": "exit 127: missing"}]))
    assert len(text.splitlines()) <= 8
    for expected in ("orchestrator", "started", "session record unreadable", "coder",
                     "hook_trust", "command-not-found", "exit 127", "Q-0001", "Merge dev first?"):
        assert expected in text


def test_latest_validation_is_the_last_finished_and_falls_back_to_the_requested_commit(
        tmp_path: Path) -> None:
    text = run_record.status_summary(tmp_path, _doc([
        {"status": "tests-passed", "exit_code": 0, "finished_at": "2026-12-04T12:00",
         "requested_commit": "new" * 10},
        {"status": "tests-failed", "exit_code": 1, "finished_at": "2026-12-04T09:00",
         "candidate": {"commit": "old" * 10}}]))
    assert "latest tests-passed exit 0 on newnewnewnew" in text
