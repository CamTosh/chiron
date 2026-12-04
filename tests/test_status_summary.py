"""``status --summary`` is a few readable lines (booking#199: the JSON dump was unreadable)."""
from __future__ import annotations

import json
from pathlib import Path

from harness import run_record


def test_summary_names_seats_lanes_validation_and_open_questions(tmp_path: Path) -> None:
    (tmp_path / "tmux-lanes").mkdir()
    (tmp_path / "tmux-lanes/coder-watch.json").write_text(json.dumps(
        {"status": "watching", "completion_claim": True,
         "dialog": {"kinds": ["hook_trust"], "digest": "x"}}))
    (tmp_path / "dialogue").mkdir()
    (tmp_path / "dialogue/journal.jsonl").write_text(json.dumps(
        {"record_type": "question", "question_id": "Q-0001-a", "lane": "coder",
         "text": "Merge dev first?"}) + "\n")
    doc = {"repository": "/repo", "resolved_commit": "abc" * 10,
           "seats": {"orchestrator": {"native": True, "phase": "started",
                                      "process_state": "alive"}},
           "validation": [{"status": "command-not-found", "exit_code": 127,
                           "candidate": {"commit": "def" * 10}, "error": "exit 127: missing"}]}
    text = run_record.status_summary(tmp_path, doc)
    assert len(text.splitlines()) <= 8
    for expected in ("orchestrator", "started", "coder", "hook_trust", "command-not-found",
                     "exit 127", "Q-0001-a", "Merge dev first?"):
        assert expected in text
