"""A lane's FACTORY_QUESTION reaches the Orchestrator and the Validator.

Regression (2026-12): questions lanes asked (booking-kafka-events, auth-guardrails-215) never
reached the Orchestrator: only the retired dispatcher loop recorded and routed them."""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

from harness import lane_dialogue, lane_watchdog


def _stop(text: str) -> str:
    return json.dumps({"type": "native-stop-report", "last_assistant_message": text}) + "\n"


def test_questions_in_reads_typed_responses_only() -> None:
    log = (_stop("Working.\nFACTORY_QUESTION: Keep NOT_OWNED or 404?\n\nmore")
           + json.dumps({"type": "tool", "output": "FACTORY_QUESTION: from a fixture"}) + "\n")
    assert lane_watchdog._questions_in(log) == ["Keep NOT_OWNED or 404?"]


def test_a_question_is_recorded_and_told_once_to_both_seats(tmp_path: Path) -> None:
    watch = SimpleNamespace(root=tmp_path, slot="coder")
    for _ in range(2):
        lane_watchdog.LaneWatch._forward_questions(watch, {"lane": "coder"},
                                                   ["Which status code?"])
    pending = lane_dialogue.pending_questions(tmp_path, "coder")
    assert [q["text"] for q in pending] == ["Which status code?"]
    for seat in ("orchestrator", "validator"):
        rows = (tmp_path / seat / "inbox.jsonl").read_text().splitlines()
        assert len(rows) == 1 and "Which status code?" in rows[0] and "spec-answer" in rows[0]


def test_screen_questions_read_past_agent_ui_chrome() -> None:
    screen = "│ ⏺ FACTORY_QUESTION: Merge dev first?   │\n│ ok │\n\n> prompt"
    assert lane_watchdog._screen_questions(screen) == ["Merge dev first?\nok"]
