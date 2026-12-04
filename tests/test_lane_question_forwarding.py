"""A lane's FACTORY_QUESTION reaches the Orchestrator and the Validator.

Regression (2026-12): questions lanes asked (booking-kafka-events, auth-guardrails-215) never
reached the Orchestrator: only the retired dispatcher loop recorded and routed them."""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from harness import lane_watchdog

lane_watchdog._lane_dialogue()  # the watchdog's own imports: harness modules by bare name
import lane_dialogue  # noqa: E402
import run_record  # noqa: E402


def _stop(text: str) -> str:
    return json.dumps({"type": "native-stop-report", "last_assistant_message": text}) + "\n"


def _watch(root: Path) -> Any:
    watch = SimpleNamespace(root=root, slot="coder")
    watch._tell_seats = lambda text: lane_watchdog.LaneWatch._tell_seats(watch, text)
    return watch


def _forward(watch: Any, state: dict[str, Any], questions: list[str]) -> None:
    lane_watchdog.LaneWatch._forward_questions(watch, {"lane": "coder"}, state, questions)


def _inbox(root: Path, seat: str) -> list[str]:
    path = root / seat / "inbox.jsonl"
    return path.read_text().splitlines() if path.exists() else []


def test_questions_in_reads_typed_responses_only() -> None:
    log = (_stop("Working.\nFACTORY_QUESTION: Keep NOT_OWNED or 404?\n\nmore")
           + json.dumps({"type": "tool", "output": "FACTORY_QUESTION: from a fixture"}) + "\n")
    assert lane_watchdog._questions_in(log) == ["Keep NOT_OWNED or 404?"]


def test_screen_questions_read_only_the_marker_line_past_ui_chrome() -> None:
    screen = "│ ⏺ FACTORY_QUESTION: Merge dev first?   │\n│ status bar │\n\n> prompt"
    assert lane_watchdog._screen_questions(screen) == ["Merge dev first?"]


def test_a_question_is_recorded_and_told_once_to_both_seats(tmp_path: Path) -> None:
    watch, state = _watch(tmp_path), {}
    for _ in range(2):
        _forward(watch, state, ["Which status code?"])
    pending = lane_dialogue.pending_questions(tmp_path, "coder")
    assert [q["text"] for q in pending] == ["Which status code?"]
    for seat in ("orchestrator", "validator"):
        [row] = _inbox(tmp_path, seat)
        assert "Which status code?" in row and "tmux_lane_message.sh" in row
        assert f"answer --question-id {pending[0]['question_id']}" in row


def test_the_screen_copy_of_a_typed_question_is_not_told_twice(tmp_path: Path) -> None:
    watch, state = _watch(tmp_path), {}
    _forward(watch, state, ["Merge dev first?\nThe PR touches four files."])
    _forward(watch, state, lane_watchdog._screen_questions("● FACTORY_QUESTION: Merge dev first?"))
    assert len(_inbox(tmp_path, "orchestrator")) == 1


def test_an_answered_question_still_on_screen_is_not_resurrected(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    watch, state = _watch(tmp_path), {}
    _forward(watch, state, ["Which status code?"])
    # Once answered it is no longer open, so record_question alone would record it anew.
    monkeypatch.setattr(lane_dialogue, "_answered_question_ids",
                        lambda rows: {row.get("question_id") for row in rows})
    _forward(watch, state, ["Which status code?"])
    assert len(lane_dialogue._read(tmp_path / "dialogue" / "journal.jsonl")) == 1
    assert len(_inbox(tmp_path, "validator")) == 1


def test_a_failed_telling_is_retried_and_inbox_waits_are_bounded(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[float | None] = []

    def locked(*args: Any, wait_s: float | None = None, **kwargs: Any) -> None:
        calls.append(wait_s)
        raise OSError("inbox lock held")

    watch, state = _watch(tmp_path), {}
    monkeypatch.setattr(run_record, "message", locked)
    _forward(watch, state, ["Which status code?"])
    assert calls and all(wait == run_record.SUPERVISOR_WAIT_S for wait in calls)
    assert state["questions_told"] == []
    monkeypatch.undo()
    _forward(watch, state, ["Which status code?"])
    assert len(_inbox(tmp_path, "orchestrator")) == 1


def test_codex_hook_review_is_a_held_dialog() -> None:
    screen = ("work\nHooks need review – 3 hooks are new or changed\n"
              "1. Review hooks\n2. Trust all and continue")
    dialog = lane_watchdog.LaneWatch._dialog(screen)
    assert dialog is not None and dialog["kinds"] == ["hook_trust"]
