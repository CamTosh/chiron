"""A lane's FACTORY_QUESTION reaches the Orchestrator and the Validator, once.

Regression (2026-12): questions lanes asked (booking-kafka-events, auth-guardrails-215) never
reached the Orchestrator: only the retired dispatcher loop recorded and routed them.

Contract (task brief, pr167): a lane ends a turn with a line `FACTORY_QUESTION: <question>`.
The watcher records it in the run's dialogue (`lane_dialogue.pending_questions`) and tells
both seats, one row in `<run>/orchestrator/inbox.jsonl` and one in
`<run>/validator/inbox.jsonl`, once. The message tells the Validator how to answer with
`tmux_lane_message.sh <run> validator <slot> answer ...`.

Fidelity: the real `LaneWatch.check()` poll over a synthetic run root, through the `Lane`
fixture of tests/test_lane_turn_end.py (doubles only at the watcher's declared seams: clock,
tmux, process table, stop, delivery). `ScreenLane` only adds what that fixture's tmux double
lacks: a pane whose `capture-pane` prints a screen, or fails. The answer goes through the real
dialogue path (`plan_message` then `record_delivery`). Nothing is patched; a seat's inbox
fails through the filesystem.

A question row is an inbox row that carries the question's text and is not the turn-end
notice (whose text starts with the fixture's PREFIX).
"""
from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from harness import lane_dialogue, lane_watchdog
from tests.test_lane_turn_end import PREFIX, T0, Lane

SEATS = ("orchestrator", "validator")
QUESTION = "Should an unknown reservation state be rejected or preserved?"
WORK = "Reading TASK.md\nRan 12 tests in 0.41s\nOK\n"


class ScreenLane(Lane):
    """The turn-end `Lane` with a pane: `capture-pane` prints ``screen`` or raises ``fault``.
    The window carries the slot's name, as the launcher names it."""

    def __init__(self, tmp_path: Path, **options: Any) -> None:
        self.screen = WORK
        self.fault: BaseException | None = None
        super().__init__(tmp_path, **options)
        launch = self.lanes / f"{self.slot}-launch.jsonl"
        row = json.loads(launch.read_text())
        row["tmux_target"] = f"r1:{self.slot}"
        launch.write_text(json.dumps(row) + "\n")
        self.restart()  # watch the corrected launch row from the start

    def _value(self, name: str) -> str:
        return self.slot if name == "window_name" else super()._value(name)

    def _tmux(self, *arguments: str) -> subprocess.CompletedProcess[str]:
        if arguments and arguments[0] == "capture-pane":
            self.tmux_calls.append(arguments)
            if self.fault is not None:
                raise self.fault
            return subprocess.CompletedProcess(arguments, 0, self.screen, "")
        if arguments and arguments[0] == "list-windows":
            self.tmux_calls.append(arguments)
            return subprocess.CompletedProcess(arguments, 0, f"{self.slot} @1\n", "")
        return super()._tmux(*arguments)


def _inbox(root: Path, seat: str) -> list[str]:
    path = root / seat / "inbox.jsonl"
    if not path.is_file():
        return []
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    return [str(row.get("text", "")) for row in rows]


def _asked(root: Path, seat: str, question: str = QUESTION) -> list[str]:
    return [text for text in _inbox(root, seat)
            if question in text and not text.startswith(PREFIX)]


def _pending(root: Path) -> list[dict[str, Any]]:
    return list(lane_dialogue.pending_questions(root))


def _told_once(watched: Lane, question: str = QUESTION) -> None:
    assert [row["text"] for row in _pending(watched.root)] == [question]
    for seat in SEATS:
        assert len(_asked(watched.root, seat, question)) == 1, (seat, _inbox(watched.root, seat))


def _screen_lane(tmp_path: Path, lane: str = "tester", **options: Any) -> ScreenLane:
    """A Cursor lane mid-turn: its stop report carries no text, so a question it asks is only
    on its pane."""
    watched = ScreenLane(tmp_path, record={"phase": "prompt-observed", "stop_reports": 0},
                         agent="cursor-agent", lane=lane, **options)
    assert watched.at(60) == "watching"
    return watched


def _screen_turn_end(watched: ScreenLane, count: int, at: float) -> str:
    watched.report(phase="stop-reported", stop_reports=count)
    return watched.at(at)


@pytest.mark.parametrize("agent", ["claude", "codex-interactive"])
def test_a_typed_question_is_recorded_and_told_once_to_both_seats(
    tmp_path: Path, agent: str,
) -> None:
    """Typed path: the native stop report carries the question; the pane does not show it.
    A FACTORY_QUESTION line in tool output is not the lane asking.

    Falsifier: the watcher reads questions only from the screen, tells only the Validator,
    records no pending question, or takes a tool's output for the lane's question."""
    watched = ScreenLane(tmp_path, record={"phase": "started", "stop_reports": 0},
                         agent=agent, lane="tester")
    assert watched.at(60) == "watching"
    watched.tool_output("FACTORY_QUESTION: a fixture printed this\n")
    watched.stop_report(f"Tests drafted.\nFACTORY_QUESTION: {QUESTION}\n")
    watched.report(phase="stop-reported", stop_reports=1)
    watched.at(120)
    _told_once(watched)
    assert watched.stops == []


def test_a_screen_question_is_recorded_and_told_once_to_both_seats(tmp_path: Path) -> None:
    """Screen path: a Cursor turn end whose stop report has no text; the question is a line on
    the pane inside the agent's UI chrome.

    Falsifier: a lane whose agent reports no text never has its question forwarded; or the
    recorded question keeps the chrome (box rules, bullets, padding)."""
    watched = _screen_lane(tmp_path)
    watched.screen = WORK + f"│ ⏺ FACTORY_QUESTION: {QUESTION}   │\n│ status bar │\n\n> \n"
    _screen_turn_end(watched, 1, 120)
    _told_once(watched)


def test_the_screen_copy_of_a_typed_question_is_not_told_twice(tmp_path: Path) -> None:
    """A Claude lane's question is in its stop report and also on its pane.

    Falsifier: the typed and the screen reading are each forwarded as a question."""
    watched = ScreenLane(tmp_path, record={"phase": "started", "stop_reports": 0},
                         agent="claude", lane="tester")
    assert watched.at(60) == "watching"
    watched.screen = WORK + f"● FACTORY_QUESTION: {QUESTION}\n"
    watched.stop_report(f"FACTORY_QUESTION: {QUESTION}\nThe PR touches four files.\n")
    watched.report(phase="stop-reported", stop_reports=1)
    watched.at(120)
    for seat in SEATS:
        assert len(_asked(watched.root, seat)) == 1, (seat, _inbox(watched.root, seat))
    assert len(_pending(watched.root)) == 1


def test_a_second_turn_end_with_the_question_still_visible_adds_nothing(tmp_path: Path) -> None:
    """Falsifier: every turn end re-reads the pane and records or tells the same question
    again (a duplicate question for the Validator to answer, stacked wakes)."""
    watched = _screen_lane(tmp_path)
    watched.screen = WORK + f"FACTORY_QUESTION: {QUESTION}\n"
    _screen_turn_end(watched, 1, 120)
    _screen_turn_end(watched, 2, 180)
    watched.at(240)
    _told_once(watched)


def test_an_answered_question_still_on_screen_is_not_asked_again_in_a_new_life(
    tmp_path: Path,
) -> None:
    """The Validator answers through the real dialogue path; the answer's delivery resumes the
    lane (a new watcher life). The old question line is still on the pane at the next turn end.

    Falsifier: an answered question is no longer open, so re-reading the stale line records a
    new occurrence and tells both seats again; the lane is held on a question already
    answered."""
    watched = _screen_lane(tmp_path, thread=True)
    watched.screen = WORK + f"FACTORY_QUESTION: {QUESTION}\n"
    _screen_turn_end(watched, 1, 120)
    [question] = _pending(watched.root)
    _answer(watched, question)
    assert _pending(watched.root) == []
    before = {seat: _inbox(watched.root, seat) for seat in SEATS}
    watched.clock.value = T0 + 300
    watched.watch.arm(new_life=True)
    watched.report(phase="prompt-observed")
    watched.at(330)
    _screen_turn_end(watched, 2, 390)
    watched.at(420)
    assert _pending(watched.root) == []
    for seat in SEATS:
        assert len(_asked(watched.root, seat)) == 1
        new = _inbox(watched.root, seat)[len(before[seat]):]
        assert [t for t in new if QUESTION in t and not t.startswith(PREFIX)] == [], new


def _answer(watched: Lane, question: dict[str, Any]) -> None:
    """The Validator answers through the real dialogue path and the answer is delivered."""
    answer = lane_dialogue.plan_message(
        watched.root, sender="validator", lane="tester", message_kind="spec-answer",
        text="Reject it with the contract's typed unknown-state error.",
        basis="task specification", authority="task-specification",
        question_id=str(question["question_id"]),
    )
    lane_dialogue.record_delivery(
        watched.root, message_id=str(answer["message_id"]),
        thread_id="12345678-1234-4234-8234-123456789abc", transport="resume",
    )


@pytest.mark.parametrize("life", ["same-life", "new-life"])
def test_an_answered_question_asked_again_in_new_typed_output_is_a_new_question(
    tmp_path: Path, life: str,
) -> None:
    """Validator clarification (pr167): only stale screen text is suppressed. A lane that asks
    the identical question again in a new native stop report, after the answer was delivered,
    in the same watcher life or after a resume, has a new pending question and each seat one
    new notice. Pairs with the stale-screen case above.

    Falsifier: suppression keyed on the question's text (or kept across the answer), so a
    lane that genuinely asks again is held with nobody told."""
    watched = ScreenLane(tmp_path, record={"phase": "started", "stop_reports": 0},
                         agent="claude", lane="tester", thread=True)
    assert watched.at(60) == "watching"
    watched.stop_report(f"FACTORY_QUESTION: {QUESTION}\n")
    watched.report(phase="stop-reported", stop_reports=1)
    watched.at(120)
    [first] = _pending(watched.root)
    _answer(watched, first)
    assert _pending(watched.root) == []
    if life == "new-life":
        watched.clock.value = T0 + 300
        watched.watch.arm(new_life=True)
    watched.report(phase="started", turn_started_at=T0 + 310)
    watched.at(330)
    watched.stop_report(f"Still unclear after the answer.\nFACTORY_QUESTION: {QUESTION}\n")
    watched.report(phase="stop-reported", stop_reports=2)
    watched.at(390)
    watched.at(420)
    [again] = _pending(watched.root)
    assert again["text"] == QUESTION
    assert again["question_id"] != first["question_id"]
    for seat in SEATS:
        assert len(_asked(watched.root, seat)) == 2, (seat, _inbox(watched.root, seat))


@pytest.mark.parametrize("fault", [
    subprocess.TimeoutExpired(["tmux", "capture-pane"], 5),
    OSError("tmux server unreachable"),
], ids=["timeout", "oserror"])
def test_a_failed_pane_read_at_a_turn_end_still_delivers_the_turn_end_notice(
    tmp_path: Path, fault: BaseException,
) -> None:
    """Reading the pane for a question is extra; it must not cost the Validator the turn-end
    notice (the 2026-11-17 regression: a finished lane nobody was told about).

    Falsifier: the capture error escapes the poll or skips the notice."""
    watched = _screen_lane(tmp_path)
    watched.fault = fault
    _screen_turn_end(watched, 1, 120)
    watched.at(180)
    assert watched.notices() == 1
    assert watched.stops == []


def test_a_round_lanes_answer_command_targets_its_slot(tmp_path: Path) -> None:
    """A tester-b lane launched with `--round r3` runs in slot `tester-b.r3`; the answer the
    Validator is told to send must reach that slot.

    Falsifier: the command names the lane (`tester-b`) or the bare role, so the answer is
    refused or goes to another session."""
    watched = _screen_lane(tmp_path, slot="tester-b.r3", lane="tester-b")
    watched.screen = WORK + f"FACTORY_QUESTION: {QUESTION}\n"
    _screen_turn_end(watched, 1, 120)
    [told] = _asked(watched.root, "validator")
    commands = re.findall(
        r"tmux_lane_message\.sh['\"]?\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)", told)
    assert commands, told
    for _run, sender, slot, verb in commands:
        unquoted = [value.strip("'\"`") for value in (sender, slot, verb)]
        assert unquoted == ["validator", "tester-b.r3", "answer"], told


@pytest.mark.parametrize("failing", SEATS)
def test_a_seat_whose_inbox_failed_is_told_after_it_recovers_and_each_seat_once(
    tmp_path: Path, failing: str,
) -> None:
    """One seat's inbox cannot be written (its path is a directory) at the turn end, then
    recovers.

    Falsifier: the question is marked told although one seat's write failed (that seat never
    hears it); or the retry re-tells the seat that already heard it."""
    watched = _screen_lane(tmp_path)
    blocked = watched.root / failing / "inbox.jsonl"
    blocked.mkdir(parents=True)
    watched.screen = WORK + f"FACTORY_QUESTION: {QUESTION}\n"
    _screen_turn_end(watched, 1, 120)
    watched.at(150)
    shutil.rmtree(blocked)
    watched.at(180)
    watched.at(210)
    _told_once(watched)


def test_codex_hook_review_is_a_held_dialog() -> None:
    screen = ("work\nHooks need review – 3 hooks are new or changed\n"
              "1. Review hooks\n2. Trust all and continue")
    dialog = lane_watchdog.LaneWatch._dialog(screen)
    assert dialog is not None and dialog["kinds"] == ["hook_trust"]
