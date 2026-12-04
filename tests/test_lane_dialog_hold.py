"""Before any stall stop the watcher assesses the lane: hung, working, waiting or uncertain.

Code owner's review of #124 (2026-11-18): a timeout is a reason to investigate, not proof of a
hang; a failed pane read is uncertainty; a commit is no evidence that a dialog was answered; a
healthy session is kept while what it needs is resolved, and no host prompt is answered.
Regression (2026-11-17): a Tester sat 30 min at Cursor's command approval and was stopped here as
stalled, losing its work. The real ``LaneWatch`` runs with doubles only at its seams.
"""
from __future__ import annotations

import datetime
import json
import os
import re
import shutil
import subprocess
import textwrap
from collections.abc import Callable
from pathlib import Path

import pytest

from harness import lane_watchdog

T0 = 1_791_000_000.0
STALL_WINDOW_S = 1200
PAST = 900 + STALL_WINDOW_S + 1  # the stall window has run out
TARGET = "r1:tester"
INBOX = "validator/inbox.jsonl"
TYPING = {"send-keys", "send", "send-prefix", "paste-buffer", "pasteb"}


def payload(*lines: str) -> str:
    return "\n".join(lines) + "\n"



# Screens. Cursor's three identifying rows are quoted from the 2026-11-17 lane; the rest of every
# dialog is reconstructed for the fixture.
WORK = payload("Reading TASK.md", "Ran 12 tests in 0.41s", "OK")


def cursor_dialog(command: str, allowlist: str = "sha256sum, wc") -> str:
    return payload(f"  $ {command}", " Run this command?", f" Not in allowlist: {allowlist}",
                   " → Run (once) (y)", "   Skip (esc or n)", "   Run Everything (shift+tab)")




CURSOR_APPROVAL = WORK + cursor_dialog("sha256sum dist/factory-0.8.30.tar.gz | wc -c")


Call = tuple[str, ...]


def is_lookup(args: Call) -> bool:
    return args[0] == "list-windows"


def _targets_lane(args: Call) -> bool:
    target = next(((args[i + 1] if a == "-t" else a[2:]) for i, a in enumerate(args)
                   if a.startswith("-t") and i + (a == "-t") < len(args)), "")
    return target.split(":")[-1] == "@7"


def _prints(args: Call) -> bool:
    return any(a.startswith("-") and "p" in a[1:] for a in args[1:])



class Tmux:
    """The lane's tmux at ``LaneWatch``'s seam, answering as tmux does: the lane's window is @7,
    whose ``capture-pane -p`` prints ``screen``; its pane is dead once ``dead``. ``aimed`` raises
    from a check's n-th ``list-windows``; ``on_capture`` runs once inside the next capture."""

    def __init__(self, screen: str) -> None:
        self.screen = screen
        self.capture_rc = 0
        self.capture_fault: BaseException | None = None
        self.aimed: tuple[int, BaseException] | None = None
        self.on_capture: Callable[[], None] | None = None
        self.fired = 0
        self.dead = False
        self.pane_pid = "0"
        self.windows = "tester @7\nwatch-tester @8\n"
        self.calls: list[Call] = []
        self.checks: list[list[Call]] = [[]]

    def __call__(self, *args: str) -> subprocess.CompletedProcess[str]:
        self.calls.append(args)
        self.checks[-1].append(args)
        if self.aimed is not None and is_lookup(args):
            ordinal, error = self.aimed
            if sum(map(is_lookup, self.checks[-1])) == ordinal:
                self.fired += 1
                raise error
        out, rc = ("1\n" if self.dead else "0\n"), 0
        if is_lookup(args):
            out = self.windows
        elif "#{pane_pid}" in args:
            out = f"{self.pane_pid}\n"
        elif args[0] == "capture-pane":
            if self.capture_fault is not None:
                raise self.capture_fault
            if self.on_capture is not None and _targets_lane(args):
                hook, self.on_capture = self.on_capture, None
                hook()
            out = (self.screen if _targets_lane(args) else WORK) if _prints(args) else ""
            rc = self.capture_rc
        elif args[0] in {"display-message", "display"} and "#{pane_dead}" in args:
            out = (out if _targets_lane(args) else "0\n") if _prints(args) else ""
        return subprocess.CompletedProcess(args, rc, out, "")

    def typed(self) -> list[Call]:
        return [call for call in self.calls if call[0] in TYPING]


class Lane:
    """One Tester lane as tmux_lane.sh records it (by default an interactive Cursor session), its
    watcher armed at T0. ``thread=True`` records the resumable thread a review or wrap-up needs."""

    def __init__(self, tmp_path: Path, tmux: Tmux, *, agent: str = "cursor-agent",
                 prompt_via: str | None = "terminal", lane: str | None = "tester",
                 caps: dict[str, object] | None = None, watch: dict[str, object] | None = None,
                 thread: bool = False, table: dict[int, dict[str, str | int]] | None = None,
                 ) -> None:
        self.root, self.tmux, self.now, self.table = tmp_path / "run", tmux, T0, table or {}
        self.lanes = self.root / "tmux-lanes"
        self.lanes.mkdir(parents=True)
        self.repo = tmp_path / "clone"
        subprocess.run(["git", "init", "-q", "-b", "main", str(self.repo)], check=True)
        (self.lanes / "tester-lane.log").touch()
        row: dict[str, object] = {
            "status": "active", "ts": datetime.datetime.fromtimestamp(T0, datetime.UTC)
            .isoformat(), "run_id": "r1", "role": "tester", "lane": lane, "slot": "tester",
            "agent": agent, "model": "fixture-model", "terminal": False, "prompt_via": prompt_via,
            "repository": str(self.repo), "lane_log": str(self.lanes / "tester-lane.log"),
            "lane_exits": str(self.lanes / "tester-exits.jsonl"), "tmux_target": TARGET,
            "watch": {"read_allowance_s": 900, "stall_window_s": STALL_WINDOW_S, "poll_s": 30,
                      **(watch or {})},
            "caps": caps or {}, "qualify": None}
        (self.lanes / "tester-launch.jsonl").write_text(
            json.dumps({key: value for key, value in row.items()
                        if value is not None or key not in {"lane", "prompt_via"}}) + "\n")
        if thread:
            (self.lanes / "tester-thread-id").write_text("12345678-1234-4234-8234-123456789abc\n")
            (self.lanes / "tester-delivery.env").write_text("PATH=/usr/bin:/bin\n")
            (self.lanes / "tester-delivery.env").chmod(0o600)
        self.stops: list[str] = []
        self.said: list[str] = []
        self.delivered: list[list[str]] = []
        self.dies_at: str | None = None
        self.died: list[str] = []
        self.restart()
        self.watch.arm()

    def restart(self) -> None:
        """A fresh watcher, not armed again: all it knows is what the run's files hold."""
        self.watch = lane_watchdog.LaneWatch(
            root=self.root, slot="tester", now=lambda: self.now, stop=self._stop,
            tmux=self.tmux, echo=self._echo, deliver=self._deliver,
            processes=lambda: {pid: dict(row) for pid, row in self.table.items()})

    def _echo(self, line: str) -> None:
        self.said.append(line)
        if self.dies_at is not None and line.startswith(self.dies_at):
            self.dies_at = None
            self.died.append("died")
            raise SystemExit("fixture: the watcher died")

    def _stop(self, target: str) -> str:
        self.stops.append(target)
        self.tmux.dead = True
        return f"stopped {target}"

    def _deliver(self, argv: list[str]) -> str:
        self.delivered.append(argv)
        return "scheduled"

    def resume(self, seconds: float) -> None:
        """A review pause ends: the pane runs again and the watcher starts a new life."""
        self.now = T0 + seconds
        self.tmux.dead = False
        self.watch.arm(new_life=True)

    def at(self, seconds: float) -> str:
        self.now = T0 + seconds
        self.tmux.checks.append([])
        return self.watch.check()

    def rows(self, name: str) -> list[dict[str, object]]:
        path = self.root / name
        return [json.loads(row) for row in path.read_text().splitlines()] if path.is_file() else []

    def kinds(self) -> list[str]:
        return [str(row["kind"]) for row in self.rows("events.jsonl")]

    def notices(self) -> list[str]:
        return [str(row["text"]) for row in self.rows(INBOX)
                if str(row.get("text", "")).startswith("FACTORY_LANE_STATUS")]

    def wakes(self, kind: str) -> int:
        return [row["kind"] for row in self.rows("tmux-lanes/wake.jsonl")].count(kind)

    def dialog(self) -> object:
        return json.loads((self.lanes / "tester-watch.json").read_text()).get("dialog")


def commit(lane: Lane, at: float) -> None:
    name = f"commit-{at}"
    (lane.repo / name).write_text(name, encoding="utf-8")
    stamp = f"@{int(T0 + at)} +0000"
    env = {**os.environ, "GIT_AUTHOR_DATE": stamp, "GIT_COMMITTER_DATE": stamp,
           "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t",
           "GIT_COMMITTER_EMAIL": "t@t"}
    for argv in (["add", name], ["commit", "-q", "-m", name]):
        subprocess.run(["git", "-C", str(lane.repo), *argv], check=True, env=env)




def test_a_lane_at_a_dialog_is_kept_told_once_and_never_answered(tmp_path: Path) -> None:
    lane = Lane(tmp_path, Tmux(CURSOR_APPROVAL))
    for seconds in (60, PAST, PAST + 600, 3 * 3600):
        assert lane.at(seconds) == "watching"
    assert lane.stops == [] and lane.tmux.typed() == []
    assert len(lane.notices()) == 1 and lane.wakes("lane-waiting") == 1
    assert "sha256sum" not in lane.notices()[0]  # names the wait, never the screen's text


def test_a_wait_of_four_hours_is_told_again_never_stopped(tmp_path: Path) -> None:
    lane = Lane(tmp_path, Tmux(CURSOR_APPROVAL))
    lane.at(PAST)
    assert lane.at(PAST + lane_watchdog.REASSESS_S + 60) == "watching"
    assert lane.stops == [] and len(lane.notices()) == 2 and lane.wakes("lane-waiting") == 2


def test_a_commit_while_the_dialog_shows_does_not_end_the_wait(tmp_path: Path) -> None:
    # A background command can commit while the foreground session still waits at its dialog.
    lane = Lane(tmp_path, Tmux(CURSOR_APPROVAL))
    lane.at(PAST)
    commit(lane, PAST + 30)
    for seconds in (PAST + 60, PAST + STALL_WINDOW_S + 600, PAST + 2 * STALL_WINDOW_S + 900):
        assert lane.at(seconds) == "watching"
    assert lane.stops == [] and lane.tmux.typed() == []


@pytest.mark.parametrize("fault", ["timeout", "rc", "lookup"])
def test_a_failed_pane_read_is_uncertain_and_never_stops_the_lane(
    tmp_path: Path, fault: str,
) -> None:
    tmux = Tmux(WORK)
    if fault == "timeout":
        tmux.capture_fault = subprocess.TimeoutExpired(["tmux", "capture-pane"], 5)
    elif fault == "rc":
        tmux.capture_rc = 1
    lane = Lane(tmp_path, tmux)
    if fault == "lookup":
        tmux.aimed = (1, subprocess.TimeoutExpired(["tmux", "list-windows"], 5))
    for seconds in (PAST, PAST + 600, PAST + 3 * 3600):
        assert lane.at(seconds) == "watching"
        if fault == "lookup":
            tmux.aimed = (1, subprocess.TimeoutExpired(["tmux", "list-windows"], 5))
    assert lane.stops == []
    assert len(lane.notices()) == 1 and lane.wakes("lane-uncertain") == 1


def test_a_lane_whose_screen_keeps_changing_is_working_and_kept(tmp_path: Path) -> None:
    tmux = Tmux(WORK)
    lane = Lane(tmp_path, tmux)
    for name, seconds in zip(("alpha", "beta", "gamma", "delta"),
                             (PAST - 60, PAST, PAST + 300, PAST + 600), strict=True):
        tmux.screen = WORK + payload(f"compiled module {name}")
        assert lane.at(seconds) == "watching"
    assert lane.stops == [] and len(lane.notices()) == 1
    assert lane.wakes("lane-waiting") == lane.wakes("lane-uncertain") == 0


def test_the_wall_cap_still_stops_a_lane_at_a_dialog(tmp_path: Path) -> None:
    lane = Lane(tmp_path, Tmux(CURSOR_APPROVAL), caps={"wall_cap_s": 3600})
    assert lane.at(PAST) == "watching"
    assert lane.at(3601) == "capped"
    assert lane.stops == [TARGET] and lane.tmux.typed() == []


def test_a_cleared_dialog_ends_the_wait_and_the_next_one_is_told_again(tmp_path: Path) -> None:
    tmux = Tmux(CURSOR_APPROVAL)
    lane = Lane(tmp_path, tmux)
    lane.at(PAST)
    tmux.screen = WORK + payload("Hashes match.")
    lane.at(PAST + 60)
    tmux.screen = WORK + cursor_dialog("rm -rf build/tmp && mv out build", "rm, mv")
    # The cleared read re-anchors the window; the next dialog is told when it runs out again.
    assert lane.at(PAST + 120) == "watching"
    assert lane.at(PAST + 60 + STALL_WINDOW_S + 1) == "watching"
    assert lane.wakes("lane-waiting") == 2 and lane.stops == []


# Review of the reworked #124 (2026-11-18).

def test_an_uncapped_lane_at_a_dialog_is_escalated_at_the_hold_limit(tmp_path: Path) -> None:
    """A plan-billed lane has no wall or spend cap. Review: elapsed time asks the Validator for
    a decision, with a diagnosis, once per hold limit; it never stops the lane by itself."""
    lane = Lane(tmp_path, Tmux(CURSOR_APPROVAL))
    assert lane.at(PAST) == "watching"
    assert lane.at(900 + lane_watchdog.HOLD_LIMIT_S + 1) == "watching"
    assert lane.stops == [] and lane.tmux.typed() == []
    assert lane.wakes("lane-hold-limit") == 1
    told = [text for text in lane.notices() if "hold limit" in text]
    assert len(told) == 1 and "not stopped" in told[0]


def test_a_spinner_over_a_stalled_stream_is_hung_with_one_wake(tmp_path: Path) -> None:
    """A TUI stuck on a stalled stream redraws a spinner and an elapsed-time counter with a
    little CPU: not work. Its real stall wakes the operator once, by the stop."""
    tmux = Tmux(WORK)
    tmux.pane_pid = "4242"
    lane = Lane(tmp_path, tmux, table={4242: {"pid": 4242, "ppid": 1, "state": "S",
                                              "started": "Tue Nov 17 09:59:57 2026"}})
    for n, seconds in enumerate((PAST, PAST + 60, PAST + 120, PAST + 60 + 300)):
        tmux.screen = WORK + payload(f"{'⠋⠙⠹⠸'[n]} Generating… ({seconds}s · esc to interrupt)")
        lane.table[4242]["cpu"] = f"00:00:{n:02d}"  # 1 s a minute or less: a redraw
        lane.at(seconds)
    assert lane.stops == [TARGET]
    assert lane.wakes("lane-uncertain") == 0 and len(lane.notices()) == 1


@pytest.mark.parametrize("gone", ["pane-dead", "window-gone"])
def test_a_dialog_on_a_pane_that_died_or_went_away_is_no_longer_a_wait(
    tmp_path: Path, gone: str,
) -> None:
    """The dialog was rewritten only by a live read, so a lane whose pane died or whose window
    went away stayed waiting, and carried the dialog into its next life."""
    tmux = Tmux(CURSOR_APPROVAL)
    lane = Lane(tmp_path, tmux)
    lane.at(PAST)
    assert lane.dialog() is not None
    if gone == "pane-dead":
        tmux.dead = True
    else:
        tmux.windows = "validator @9\n"
    lane.at(PAST + 60)
    assert lane.dialog() is None
    lane.resume(PAST + 90)
    assert lane.dialog() is None


def test_a_lane_flipping_between_working_and_uncertain_is_told_once(tmp_path: Path) -> None:
    tmux = Tmux(WORK)
    lane = Lane(tmp_path, tmux)
    for rc, word, seconds in ((0, "alpha", PAST), (0, "beta", PAST + 30),
                              (1, "gamma", PAST + 30 + STALL_WINDOW_S + 1),
                              (0, "delta", PAST + 60 + STALL_WINDOW_S + 1),
                              (0, "epsilon", PAST + 90 + STALL_WINDOW_S + 1)):
        tmux.capture_rc, tmux.screen = rc, WORK + payload(f"compiled module {word}")
        assert lane.at(seconds) == "watching"
    assert len(lane.notices()) == 1 and lane.wakes("lane-uncertain") == 1


def test_dialog_words_above_the_pane_bottom_are_not_a_dialog(tmp_path: Path) -> None:
    """Detection scanned the last 15 rows, so a lane whose output said "Do you want to proceed"
    a few rows up was held as at a dialog."""
    screen = WORK + payload("Do you want to proceed with the migration?",
                            *(f"applied step {word}" for word in ("one", "two", "three",
                                                                  "four", "five")))
    lane = Lane(tmp_path, Tmux(screen))
    assert lane.at(PAST) == "watching"
    assert lane.dialog() is None and lane.wakes("lane-waiting") == 0


@pytest.mark.parametrize(
    ("field", "seconds"),
    [
        ("00:00:27", 27.0),  # Linux
        ("1-02:03:04", 93784.0),  # Linux, with days
        ("0:27.78", 27.78),  # macOS
        ("216:53.04", 13013.04),  # macOS: minutes past 59, no hours field
        ("  13:23.90\n", 803.9),  # macOS, as ps pads it
        ("garbage", None),
    ],
)
def test_cpu_time_reads_linux_and_macos_ps(field, seconds):
    # macOS ps prints a fractional seconds field; reading it as None left the CPU signal dead
    # there, so silent work could be stopped as hung.
    result = lane_watchdog._cpu_seconds(field)
    assert result is None if seconds is None else result == pytest.approx(seconds)


def _seat_messages(lane: Lane, seat: str) -> list[str]:
    """Every row in the seat's inbox. Used only by checks inside the stall window, where a
    lane with no session record has nothing else to tell: each row is a dialog notice. (The
    earlier filter on a sentence of the notice's prose pinned wording, T4.)"""
    return [str(row.get("text", "")) for row in lane.rows(f"{seat}/inbox.jsonl")]


SEATS = ("orchestrator", "validator")

# A tmux command a person would have to type: `tmux` followed by one of its subcommands or
# server flags. The word alone ("the lane's tmux window") is not a command.
TMUX_COMMAND = re.compile(
    r"(?<![\w.-])tmux\s+(?:-[LSt]\b|attach(?:-session)?\b|a\b|send(?:-keys)?\b|"
    r"select-(?:window|pane)\b|switch(?:-client)?\b|capture-pane\b|kill-\w+|"
    r"new(?:-session|-window)?\b|display(?:-message)?\b|resize-pane\b|respawn-\w+)")


def _no_tmux_command(texts: list[str]) -> None:
    for text in texts:
        assert not TMUX_COMMAND.search(text), text


def _seen_twice(lane: Lane, start: float = 60) -> None:
    """Two consecutive checks inside the stall window: a dialog is told only once it is seen
    on two consecutive checks (human reviewer, pr168), and still well before the window."""
    lane.at(start)
    lane.at(start + 30)


def test_both_seats_are_told_at_once_once_per_dialog_and_again_if_it_returns(
        tmp_path: Path) -> None:
    tmux = Tmux(CURSOR_APPROVAL)
    lane = Lane(tmp_path, tmux)
    lane.at(60)  # well inside the stall window
    lane.at(120)
    for seat in ("orchestrator", "validator"):
        [told] = _seat_messages(lane, seat)
        assert "sha256sum" not in told  # names the wait, never the screen's text
    _no_tmux_command(_seat_messages(lane, "orchestrator") + _seat_messages(lane, "validator"))
    tmux.screen = WORK
    lane.at(180)
    tmux.screen = CURSOR_APPROVAL
    _seen_twice(lane, 240)  # it returned and stayed: a distinct appearance, told again
    assert len(_seat_messages(lane, "orchestrator")) == 2


def test_a_dialog_seen_on_one_check_only_is_told_to_no_seat(tmp_path: Path) -> None:
    """A dialog that flashes past one poll (shown, then gone at the next check) blocks nobody.
    Falsifier: the watcher tells the seats on the first sighting, waking both for a dialog the
    agent closed by itself."""
    tmux = Tmux(CODEX_HOOK_TRUST)
    lane = Lane(tmp_path, tmux, agent="codex-interactive")
    lane.at(60)
    tmux.screen = WORK + payload("Hooks reviewed; continuing.")
    lane.at(90)
    lane.at(120)
    assert _told(lane) == {"orchestrator": [], "validator": []}


def test_a_usage_limit_is_not_told_as_a_dialog(tmp_path: Path) -> None:
    lane = Lane(tmp_path, Tmux(WORK + "\nYou've hit your usage limit · resets 3pm\n"))
    _seen_twice(lane)
    assert _seat_messages(lane, "orchestrator") == []


# -- pr168: agent dialogs reach both seats at once, per kind, without tmux -------------------
# Screens below are reconstructed from the dialogs' identifying rows (task brief, pr168, and
# the seat-dialog fixtures in tests/test_harness_scripts.py); the rest is fixture text.

CODEX_FOLDER_TRUST = WORK + payload(
    "> You are in /work/clone", "", "  Do you trust the contents of this directory?",
    "› 1. Yes, allow Codex to work in this folder", "  2. No, quit")
CODEX_HOOK_TRUST = WORK + payload(
    "Hooks need review – 3 hooks are new or changed", "› 1. Review hooks",
    "  2. Trust all and continue")
CLAUDE_HOST_PANEL = WORK + payload(
    "Teach auto mode about your environment?", "❯ 1. Yes, set it up", "  2. Not now")
BYPASS_LINES = (
    " WARNING: Claude Code running in Bypass Permissions mode",
    "",
    " In Bypass Permissions mode, Claude Code will not ask for your approval before running "
    "potentially dangerous commands.",
    " This mode should only be used in a sandboxed container/VM that has restricted internet "
    "access and can easily be restored if damaged.",
    "",
    " By proceeding, you accept all responsibility for actions taken while running in Bypass "
    "Permissions mode.",
    "",
    " ❯ 1. No, exit",
    "   2. Yes, I accept",
)
CLAUDE_BYPASS = WORK + payload(*BYPASS_LINES)

DIALOGS = {
    "codex-folder-trust": ("codex-interactive", CODEX_FOLDER_TRUST),
    "codex-hook-trust": ("codex-interactive", CODEX_HOOK_TRUST),
    "claude-bypass": ("claude", CLAUDE_BYPASS),
    "claude-host-panel": ("claude", CLAUDE_HOST_PANEL),
}


def _told(lane: Lane) -> dict[str, list[str]]:
    return {seat: _seat_messages(lane, seat) for seat in SEATS}


@pytest.mark.parametrize("name", sorted(DIALOGS))
def test_each_blocking_dialog_is_told_to_both_seats_at_once(tmp_path: Path, name: str) -> None:
    """Falsifier: a dialog kind the watcher does not recognise is told only when the stall
    window runs out (or never), or only one seat hears it."""
    agent, screen = DIALOGS[name]
    lane = Lane(tmp_path, Tmux(screen), agent=agent)
    _seen_twice(lane)
    told = _told(lane)
    assert all(len(rows) == 1 for rows in told.values()), told
    assert lane.stops == [] and lane.tmux.typed() == []


def test_codex_hook_trust_is_held_told_once_and_never_answered(tmp_path: Path) -> None:
    """Moved from tests/test_lane_question_forwarding.py, where it classified a screen through
    a private method. Through the real poll: the lane is kept past the stall window and nobody
    presses "Trust all and continue".

    Falsifier: hook review is not a dialog, so the lane is stall-stopped losing its work, or
    the watcher answers it."""
    lane = Lane(tmp_path, Tmux(CODEX_HOOK_TRUST), agent="codex-interactive")
    for seconds in (60, PAST, PAST + 600):
        assert lane.at(seconds) == "watching"
    assert lane.stops == [] and lane.tmux.typed() == []
    assert len(_seat_messages(lane, "orchestrator")) == 1


@pytest.mark.parametrize("failing", SEATS)
def test_a_seat_whose_write_failed_is_told_at_the_next_check_and_each_seat_once(
    tmp_path: Path, failing: str,
) -> None:
    """The seat's inbox path is a directory at the check that tells the dialog (the second
    consecutive sighting; a real write failure), then recovers.

    Falsifier: the dialog is marked told although one seat's write failed (that seat never
    hears of it), or the retry tells the other seat a second time."""
    lane = Lane(tmp_path, Tmux(CODEX_FOLDER_TRUST), agent="codex-interactive")
    blocked = lane.root / failing / "inbox.jsonl"
    blocked.mkdir(parents=True)
    _seen_twice(lane)
    shutil.rmtree(blocked)
    lane.at(120)
    lane.at(150)
    told = _told(lane)
    assert all(len(rows) == 1 for rows in told.values()), told


@pytest.mark.parametrize("name", sorted(DIALOGS))
def test_advice_never_directs_a_person_to_run_tmux(tmp_path: Path, name: str) -> None:
    """The human must never be told to run tmux commands. Falsifier: a notice that says to
    attach to or send keys into the lane's session."""
    agent, screen = DIALOGS[name]
    lane = Lane(tmp_path, Tmux(screen), agent=agent)
    _seen_twice(lane)
    told = _told(lane)
    assert told["orchestrator"] and told["validator"]
    _no_tmux_command(told["orchestrator"] + told["validator"])


@pytest.mark.parametrize("name", ["codex-folder-trust", "codex-hook-trust"])
def test_codex_trust_dialogs_name_the_seat_trust_switch(tmp_path: Path, name: str) -> None:
    """Both Codex trusts have a Factory remedy: FACTORY_SEAT_TRUST=1 before the run
    (docs/HARNESS.md, "Two trusts"). Falsifier: the notice gives generic advice, or the
    remedy for another kind, so the person cannot clear the dialog for the next run."""
    agent, screen = DIALOGS[name]
    lane = Lane(tmp_path, Tmux(screen), agent=agent)
    _seen_twice(lane)
    for seat, rows in _told(lane).items():
        assert rows and all("FACTORY_SEAT_TRUST=1" in text for text in rows), (seat, rows)


def test_the_host_panel_names_no_remedy_it_does_not_have(tmp_path: Path) -> None:
    """Claude's host panel ("Teach auto mode about your environment?") has no Factory switch;
    a person must close it. Turning the sandbox off does not remove it and gives up the
    lane's sandbox. Falsifier: one generic advice for every dialog (the seat-trust switch or
    the sandbox-off choice offered for a panel neither clears)."""
    lane = Lane(tmp_path, Tmux(CLAUDE_HOST_PANEL), agent="claude")
    _seen_twice(lane)
    told = _told(lane)
    assert told["orchestrator"] and told["validator"]
    for text in told["orchestrator"] + told["validator"]:
        # No relaunch remedy (Validator answer, pr168 item 3): no relaunch setting, and not
        # the launcher's --replace-session a relaunch over the lane's session needs.
        for remedy in ("FACTORY_LANE_SANDBOX", "FACTORY_SEAT_TRUST", "--replace-session"):
            assert remedy not in text, (remedy, text)


PANE_WIDTH = 80


def drawn(width: int, *lines: str) -> str:
    """What an agent draws on a pane ``width`` columns wide: it breaks its own text at word
    boundaries into separate screen lines (real line breaks), keeping each line's indent. tmux
    cannot rejoin these: they were never one wrapped row."""
    rows: list[str] = []
    for line in lines:
        indent = line[:len(line) - len(line.lstrip())]
        rows += textwrap.wrap(line.strip(), width, initial_indent=indent,
                              subsequent_indent=indent) or [""]
    return payload(*rows)


class AgentPane(Tmux):
    """The lane's pane at a known width: asked for ``#{pane_width}``, tmux reports it."""

    def __init__(self, screen: str, width: int = PANE_WIDTH) -> None:
        super().__init__(screen)
        self.width = width

    def __call__(self, *args: str) -> subprocess.CompletedProcess[str]:
        result = super().__call__(*args)
        if any("#{pane_width}" in a for a in args):
            return subprocess.CompletedProcess(result.args, 0, f"{self.width}\n", "")
        return result


def test_the_bypass_dialog_wrapped_on_an_80_column_pane_is_told(tmp_path: Path) -> None:
    """Claude Code lays out the bypass confirmation for an 80-column pane itself: "...while
    running in" / "Bypass Permissions mode." are two separate screen lines, which joining
    wrapped rows at capture does not change.

    Falsifier: detection matches only within one screen line, so the dialog as the agent draws
    it at 80 columns is missed and the lane sits unreported."""
    screen = WORK + drawn(PANE_WIDTH, *BYPASS_LINES)
    rows = screen.splitlines()
    assert all(len(row) <= PANE_WIDTH for row in rows)
    split = rows.index(" Bypass Permissions mode.")  # the fixture breaks where the agent does
    assert rows[split - 1].endswith("while running in")
    lane = Lane(tmp_path, AgentPane(screen), agent="claude")
    _seen_twice(lane)
    told = _told(lane)
    assert all(len(rows) == 1 for rows in told.values()), told


def test_agent_output_using_the_dialogs_words_on_separate_lines_is_not_a_dialog(
    tmp_path: Path,
) -> None:
    """Negative control for the wrap handling: joining every line of the screen would find the
    dialog's words in an agent's ordinary prose (short lines the agent drew, on the same
    80-column pane). Falsifier: such output is told to both seats
    as a blocking dialog."""
    prose = WORK + payload(
        "I checked how the lane starts. Claude Code running in Bypass",
        "Permissions mode would skip every approval, so I did not use it;",
        "the operator could say Yes, I accept later if they want that.",
        "Ran 14 tests in 0.52s",
        "OK",
    )
    lane = Lane(tmp_path, AgentPane(prose), agent="claude")
    lane.at(60)
    lane.at(120)
    assert _told(lane) == {"orchestrator": [], "validator": []}


@pytest.mark.parametrize("line", [
    "I'll warn when hooks are new or changed in the config.",
    "- Show 'Hooks need review' when hooks change",
], ids=["prose-new-or-changed", "plan-item-heading"])
def test_agent_output_about_hook_review_is_not_the_hook_review_dialog(
    tmp_path: Path, line: str,
) -> None:
    """Negative controls (human reviewer, pr168): a Codex lane's ordinary output that mentions
    hook review on its bottom rows is not the dialog; the real dialog is its heading together
    with its option rows (test_codex_hook_trust_is_held_told_once_and_never_answered).

    Falsifier: detection keys on the heading's words alone, so a lane writing about hooks is
    reported to both seats as blocked."""
    screen = WORK + payload("Planned changes:", line)
    lane = Lane(tmp_path, Tmux(screen), agent="codex-interactive")
    _seen_twice(lane)
    lane.at(120)
    assert _told(lane) == {"orchestrator": [], "validator": []}


RELAUNCH_KINDS = {
    "folder_trust": ("codex-interactive", CODEX_FOLDER_TRUST),
    "hook_trust": ("codex-interactive", CODEX_HOOK_TRUST),
    "bypass_permissions": ("claude", CLAUDE_BYPASS),
    "permission_prompt": ("cursor-agent", CURSOR_APPROVAL),
}


@pytest.mark.parametrize("kind", sorted(RELAUNCH_KINDS))
def test_a_relaunch_remedy_names_the_replace_session_option(tmp_path: Path, kind: str) -> None:
    """Validator answer (pr168 item 3): these kinds are cleared by relaunching the lane with a
    seat-trust or sandbox setting, and a launch over a lane that already has a session is
    refused without the launcher's --replace-session. Each seat's notice names that option;
    nothing about order or wording is asserted. The host panel, with no relaunch remedy, names
    it nowhere (test_the_host_panel_names_no_remedy_it_does_not_have).

    Falsifier: the advice says to relaunch with the setting but not how to replace the live
    session, so following it is refused."""
    agent, screen = RELAUNCH_KINDS[kind]
    lane = Lane(tmp_path, Tmux(screen), agent=agent)
    _seen_twice(lane)
    for seat, rows in _told(lane).items():
        assert rows and all("--replace-session" in text for text in rows), (seat, rows)
