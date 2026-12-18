"""TOOL-1346: a lane log keeps the text the terminal settles on, not every redraw.

Authority: normative (TASK.md R1-R7 of TOOL-1346 and its Tester brief). Every expected log
below is *derived* by applying the stated terminal rules by hand to a synthetic stream built
from the brief's real shapes: CR to column 0; a bare LF moves down and keeps the column;
ESC[nA/nC/nD move the cursor; ESC[K erases to end of row; ESC[J erases to end of screen;
SGR/OSC/mode sequences leave no text; blank rows and rows whose first visible character
is a spinner glyph are not written; each settled row is one line ending in LF (R4's plain
``raw\\xff\\n`` fixes the line ending). Fixtures avoid wrapping and pane width (R1 allows
approximations there), and avoid leading blanks, whose treatment is not stated.

Fidelity: the real ``capture_output`` in a child process, fed through a real pipe on fd 0
(the stated interface), with a declared minimal environment. No doubles.
"""

import signal
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Callable
from itertools import cycle
from pathlib import Path

import pytest

from harness import run_record

REPO = Path(run_record.__file__).resolve().parents[1]
CAPTURE = ("import sys\nfrom pathlib import Path\nfrom harness.run_record import capture_output\n"
           "capture_output(Path(sys.argv[1]), 'validator')\n")
# The stated quiet behavior puts everything in the log within about 5 s; allow 2x for a
# loaded host. A timeout fails with the log observed so far.
QUIET_DEADLINE_S = 10.0


def _env(tmp_path: Path) -> dict[str, str]:
    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    return {"PATH": "/usr/bin:/bin", "HOME": str(home), "PYTHONPATH": str(REPO)}


def _start(tmp_path: Path) -> subprocess.Popen[bytes]:
    return subprocess.Popen([sys.executable, "-c", CAPTURE, str(tmp_path)],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, env=_env(tmp_path))


def _log(tmp_path: Path) -> bytes:
    path = tmp_path / "validator-lane.log"
    return path.read_bytes() if path.exists() else b""


def _finish(child: subprocess.Popen[bytes]) -> None:
    out, err = child.communicate(timeout=30)  # closes stdin itself: that is the EOF
    assert child.returncode == 0, err
    assert out == b"", "capture must never write to the terminal (R8)"


def capture(tmp_path: Path, stream: bytes) -> bytes:
    """Feed the whole stream in one write, then EOF; return the log."""
    child = _start(tmp_path)
    assert child.stdin is not None
    child.stdin.write(stream)
    _finish(child)
    return _log(tmp_path)


def wait_for_log(tmp_path: Path, child: subprocess.Popen[bytes], want: bytes) -> None:
    """Bounded poll until the log equals ``want`` while input stays open (no EOF)."""
    deadline = time.monotonic() + QUIET_DEADLINE_S
    while _log(tmp_path) != want:
        assert child.poll() is None, f"capture exited early: {child.returncode}"
        assert time.monotonic() < deadline, f"after quiet, log is {_log(tmp_path)!r}"
        time.sleep(0.05)


def status_frame(glyph: str, text: str) -> str:
    """Antigravity's in-place spinner redraw (brief): the status row is 3 rows above the
    resting cursor; a bare LF keeps the column, so ESC[nD returns to column 0."""
    return (f"\x1b[?2026h\r\x1b[3A{glyph}  \x1b[90m{text}\x1b[m\n\n\n"
            f"\x1b[{3 + len(text)}D\x1b[?2026l")


# Raw-mode pane with a spinner redrawn in place, then settled (priority 1).
SPINNER = ("\x1b[?25lI'll list the files.\r\n"            # row 0; cursor (1, 0)
           "\r\n\r\n\r\n"                                  # rows 1-3 blank; cursor (4, 0)
           + "".join(status_frame(g, t) for g, t in zip(
               "⣯⣟⡿⢿⣻", ["R", "Runn", "Running c", "Running comm", "Running command..."],
               strict=True))
           + "\r\x1b[3ARan ls -la\x1b[K\n\n\n\x1b[10D"     # row 1 settles; back to (4, 0)
           + "Found 3 files.\r\n")                         # row 4
SPINNER_LOG = "I'll list the files.\nRan ls -la\nFound 3 files.\n"

# Live-region redraw (Codex/Claude shape): a half-streamed status and a footer are redrawn,
# then the region settles and ESC[J clears the footer.
LIVE = ("Thinking about the plan\r\n"                                     # row 0
        "Plan: inspe\x1b[K\r\n\x1b[2m• Working (1s)\x1b[0m\x1b[K\r\n"      # rows 1-2
        "\r\x1b[2APlan: inspect the parser\x1b[K\r\n• Working (2s)\x1b[K\r\n"
        "\r\x1b[2APlan: inspect the parser, then fix it\x1b[K\r\n\x1b[J"  # cursor (2, 0)
        "Done.\r\n")
LIVE_LOG = "Thinking about the plan\nPlan: inspect the parser, then fix it\nDone.\n"

# Colour, an OSC 8 link with multi-byte text, and a byte that is not UTF-8 (R2, R4).
STYLED = (b"Wrote \x1b]8;;file:///p\x1b\\r\xc3\xa9sum\xc3\xa9.md\x1b]8;;\x1b\\ and "
          b"\x1b[1;32mtests\x1b[0m\r\n\x1b[1mraw\xff\x1b[m\r\n")
STYLED_LOG = b"Wrote r\xc3\xa9sum\xc3\xa9.md and tests\nraw\xff\n"


def test_redrawn_spinner_and_partial_lines_never_reach_the_log(tmp_path):
    """R1/R2. Falsifier: raw bytes appended (baseline), a spinner frame or the half-streamed
    'Plan: inspe' written, or the settled 'Ran ls -la' / final plan line lost."""
    stream = (SPINNER + LIVE).encode()
    assert capture(tmp_path, stream).decode() == SPINNER_LOG + LIVE_LOG


def test_terminal_positioning_is_applied_like_a_terminal(tmp_path):
    """R1, raw-mode pane: a bare LF keeps the column, ESC[nC/nD move within a row.
    Falsifier: LF treated as CR+LF (row 1 would read 'XY23456789'), or cursor moves dropped
    (text appended instead of placed)."""
    stream = (b"top\r\n0123456789\r\n"       # rows 0-1; cursor (2, 0)
              b"\x1b[2A\x1b[3C!"            # (0, 3): row 0 -> 'top!'
              b"\nXY"                       # (1, 4): row 1 -> '0123XY6789'
              b"\n\x1b[6DKey:\x1b[2Cvalue\r\n")  # (2, 0): 'Key:', skip 2 cells, 'value'
    assert capture(tmp_path, stream) == b"top!\n0123XY6789\nKey:  value\n"


def test_control_sequences_leave_only_visible_text(tmp_path):
    """R2/R4: SGR and OSC 8 vanish, link text stays, a non-UTF-8 byte passes unchanged.
    Falsifier: escape bytes or the link target in the log, or 0xff replaced/dropped."""
    assert capture(tmp_path, STYLED) == STYLED_LOG


def test_spinner_status_rows_and_blank_rows_left_on_screen_are_not_written(tmp_path):
    """R2: a row whose first visible character is a spinner glyph (braille or Claude Code's
    set) is transient even if it is still on screen at EOF. Falsifier: glyph rows written,
    a glyph test applied to column 0 instead of the first visible character, or blank rows
    written."""
    rows = ["Kept line", "⣾  Running command...", "✢ Pondering…", "· Thinking",
            "  ✶ Brewing…", "", "Last line"]
    stream = "".join(f"\x1b[36m{row}\x1b[m\r\n" for row in rows).encode()
    assert capture(tmp_path, stream) == b"Kept line\nLast line\n"


def test_a_row_is_written_once_per_change_and_real_repeats_are_kept(tmp_path):
    """R6. Falsifier: an unchanged redraw written per frame ('Step 2 of 3' three times), or
    genuinely repeated output collapsed (adjacent 'x = 1' or the repeated command)."""
    stream = ("$ make test\r\n1 passed\r\n$ make test\r\n1 passed\r\nx = 1\r\nx = 1\r\n"
              "Step 2 of 3\x1b[K\r\n" + "\r\x1b[1AStep 2 of 3\x1b[K\r\n" * 3).encode()
    assert capture(tmp_path, stream) == (b"$ make test\n1 passed\n$ make test\n1 passed\n"
                                         b"x = 1\nx = 1\nStep 2 of 3\n")


def test_rows_scrolling_out_of_the_editable_window_are_written_in_order(tmp_path):
    """R7: only ~100 recent rows stay editable; rows leaving that window are written, not
    lost. Falsifier: the log holds only the last window of rows, or rows out of order."""
    stream = "".join(f"\x1b[32mline {i}\x1b[m\r\n" for i in range(300)).encode()
    assert capture(tmp_path, stream) == "".join(f"line {i}\n" for i in range(300)).encode()


def test_split_reads_give_the_same_log_as_one_read(tmp_path):
    """R3 (relation + derived value): splits inside a CSI, after a bare ESC, inside an OSC
    link target, between ESC and '\\' of its terminator, and inside multi-byte characters
    give the log that one read gives. Falsifier: a split sequence leaks bytes or text, or a
    split character is replaced.

    A 'ready' row, observed in the log after the quiet period, proves the reader is live
    before the split writes start; the short pauses between writes only make separate reads
    likely (they are far below the 2 s quiet period and no assertion depends on them)."""
    stream = (SPINNER + LIVE).encode() + STYLED
    expected = b"ready\n" + (SPINNER_LOG + LIVE_LOG).encode() + STYLED_LOG
    whole = tmp_path / "whole"
    whole.mkdir()
    assert capture(whole, b"ready\r\n" + stream) == expected

    marks = [(b"\x1b[3A", 2), (b"\x1b[K", 1), (b"file:///", 4), (b"\x1b\\", 1),
             ("⣯".encode(), 1), ("⡿".encode(), 2), (b"\xc3\xa9", 1), (b"\xff", 0)]
    cuts = sorted({stream.index(needle) + offset for needle, offset in marks})
    assert len(cuts) == len(marks)
    chunks = [stream[a:b] for a, b in zip([0, *cuts], [*cuts, len(stream)], strict=True)]

    split = tmp_path / "split"
    split.mkdir()
    child = _start(split)
    assert child.stdin is not None
    child.stdin.write(b"ready\r\n")
    child.stdin.flush()
    wait_for_log(split, child, b"ready\n")
    for chunk in chunks:
        child.stdin.write(chunk)
        child.stdin.flush()
        time.sleep(0.05)
    _finish(child)
    assert _log(split) == expected


def test_a_paused_program_keeps_its_last_words_without_eof(tmp_path):
    """R5/R6: with the pane quiet and input still open, settled rows and the footer reach
    the log (the spinner row does not); later identical redraws add nothing, a changed row
    is written once, and EOF repeats nothing. Falsifier: output held until EOF (the watchdog
    never sees the question), the footer never written while quiet, the spinner row written,
    or rows re-written at EOF or on an unchanged redraw."""
    footer = "\r\x1b[1A{}\x1b[K\r\n? for shortcuts\x1b[K"
    first = ("I need one decision.\r\nQuestion: which port should the server use?\r\n"
             "✻ Waiting…\x1b[K\r\n? for shortcuts\x1b[K" + footer.format("✶ Waiting…"))
    paused = (b"I need one decision.\nQuestion: which port should the server use?\n"
              b"? for shortcuts\n")
    child = _start(tmp_path)
    assert child.stdin is not None
    child.stdin.write(first.encode())
    child.stdin.flush()
    wait_for_log(tmp_path, child, paused)

    later = footer.format("✳ Waiting…") + "\r\x1b[1A\x1b[JThe server will use port 8080.\r\n"
    child.stdin.write(later.encode())
    _finish(child)
    assert _log(tmp_path) == paused + b"The server will use port 8080.\n"


def test_plain_output_with_a_tab_is_logged_byte_identical(tmp_path):
    """R4 with the Validator's clarification: a tab in plain output is kept, not expanded.
    Falsifier: the tab moved to a tab stop and written as spaces ('a       b')."""
    assert capture(tmp_path, b"a\tb\n") == b"a\tb\n"


@pytest.mark.parametrize("opener", [b"\x1b]0;", b"\x1bP"], ids=["OSC", "DCS"])
@pytest.mark.parametrize("ender", [b"title\x18", b"title\x1a", b"x\r\n" * 2000],
                         ids=["CAN", "SUB", "over-4KB"])
def test_an_unterminated_string_sequence_does_not_silence_the_log(tmp_path, opener, ender):
    """Validator clarification (R2/R4): a stray ESC ] or ESC P that is never terminated
    stops hiding text once CAN or SUB cancels it, or once it exceeds about 4 KB (here
    6000 bytes with no BEL or ESC \\). Falsifier: everything after the stray opener is
    swallowed until EOF, so 'after' never reaches the log. Only 'before' and 'after' are
    stated; what the cancelled or overflowed bytes leave between them is not, so it is
    not compared (the overflow payload uses short rows so no row-length limit applies)."""
    log = capture(tmp_path, b"before\r\n" + opener + ender + b"after\r\n")
    assert log.startswith(b"before\n"), log[:200]
    assert log.endswith(b"after\n"), log[-200:]


def test_plain_multi_line_output_is_logged_byte_identical(tmp_path):
    """R4 with the Validator's clarification: until the stream uses a CSI cursor move or
    erase, a line feed starts a new line at column 0. SGR is neither, so it does not switch
    to raw-mode line feeds. (After cursor addressing a bare LF keeps the column: see
    test_terminal_positioning_is_applied_like_a_terminal.) Falsifier: a bare LF keeps the
    column in plain piped output ('a\\n b'), or any control sequence flips that mode."""
    assert capture(tmp_path, b"first line\nsecond\tline\nraw\xff\n") == (
        b"first line\nsecond\tline\nraw\xff\n")
    styled = tmp_path / "styled"
    styled.mkdir()
    assert capture(styled, b"a\x1b[1mb\x1b[m\nc\n") == b"ab\nc\n"


@pytest.mark.parametrize("prefix", [b"", b"\x1b[K"], ids=["plain", "after-erase"])
def test_a_row_longer_than_the_bound_loses_no_text(tmp_path, prefix):
    """R7 with the Validator's clarification: one 20,000-character line loses no character
    (it may be split across lines), and capture finishes promptly. Checked in plain output
    and after an erase has switched on cursor addressing. Falsifier: the row is truncated
    at the bound, characters dropped or reordered at a split, or row growth that is
    quadratic enough to stall capture. 'Promptly' is bounded at 10 s (inferred margin)."""
    line = b"0123456789" * 2000
    started = time.monotonic()
    log = capture(tmp_path, prefix + line + b"\r\n")
    assert time.monotonic() - started < 10
    assert log.replace(b"\n", b"") == line
    assert log.endswith(b"\n")


def _goto(row: int, col: int) -> str:
    """Absolute positioning in both forms the real Claude Code fragment uses."""
    if row % 2:
        return f"\x1b[{row};{col}H"
    return f"\x1b[H\r\x1b[{row - 1}B\x1b[{col}G"


def _repaint_row(row: int, old: str, new: str) -> str:
    """Write only the cells that changed (skipping equal cells with ESC[nC), then erase
    whatever is left of a longer old row."""
    out, cursor = "", None
    for col, char in enumerate(new):
        if col < len(old) and old[col] == char:
            continue
        if cursor is None:
            out += _goto(row, col + 1)
        elif cursor < col:
            out += f"\x1b[{col - cursor}C"
        out += char
        cursor = col + 1
    if len(old) > len(new):
        if cursor is None:
            out += _goto(row, len(new) + 1)
        elif cursor < len(new):
            out += f"\x1b[{len(new) - cursor}C"
        out += "\x1b[K"
    return out


def test_a_full_screen_pane_keeps_each_line_once(tmp_path):
    """R9 (Validator decision). A 6-row full-screen pane: rows 1-4 show the last four lines
    of a transcript and scroll by repainting each fixed row with the next line, row 5 is a
    spinner status whose glyph cell changes between repaints, row 6 is a footer. The last
    line is streamed in place and only grows.

    Expected (direct from R9.1-R9.3 and the Validator's test instruction): every distinct
    content line and the footer appear exactly once, the streamed line once in its final
    form and never as a partial, no spinner row, no control bytes. Per the Validator's
    answer, a row's text counts only as it stands when the cursor leaves the row, so the
    log holds no other line at all. Order and real repeats are not asserted (R9.2's
    approximation drops repeats in this mode).
    Falsifier: text overwritten before it settles is lost (the reported 20-of-thousands
    lines), a line is written again each time it scrolls up a row, the streamed line is
    written per growth step, the spinner row is written when its glyph changes, or rows
    are compared per cell, so a half-updated mix such as 'Reading the tesk file' is
    written."""
    content = ["Reading the task file", "Reading the test file",
               "The launcher runs from the old checkout", "which doesn't have the fix",
               "So I'll turn signing off", "Ran make lint", "Ran make test",
               "Both checks pass"]
    streamed = ["Done:", "Done: the change", "Done: the change is committed"]
    glyphs = iter("✳✶✻✽·✢✳✶✻✽·✢")
    screen = ["", "", "", ""]
    stream = ("\x1b[?1049h\x1b[2J\x1b[H\x1b[5;1H✢ Working…\x1b[6;1H? for shortcuts")

    def repaint(transcript: list[str]) -> str:
        new = (transcript[-4:] + ["", "", "", ""])[:4]
        rows = "".join(_repaint_row(r + 1, screen[r], new[r]) for r in range(4))
        screen[:] = new
        spinner = f"\x1b[5;1H{next(glyphs)}"  # one cell, between repaints
        return f"\x1b[?25l{rows}\x1b[6;1H\x1b[?25h\x1b[?25l{spinner}\x1b[6;1H\x1b[?25h"

    transcript: list[str] = []
    for line in content:
        transcript.append(line)
        stream += repaint(transcript)
    transcript.append(streamed[0])
    stream += repaint(transcript)
    for grown in streamed[1:]:
        transcript[-1] = grown
        stream += repaint(transcript)

    log = capture(tmp_path, stream.encode())
    assert log.endswith(b"\n") and b"\x1b" not in log, log
    lines = Counter(log.decode().split("\n")[:-1])
    assert lines == Counter([*content, streamed[-1], "? for shortcuts"])


def test_text_on_screen_when_the_program_clears_it_reaches_the_log(tmp_path):
    """R10 (Validator decision): a wrapper line printed before a TUI switches to the
    alternate screen and clears it still reaches the log, before the TUI's own text
    (last_lane_line and the question scan read it). Falsifier: ESC[2J or the screen switch
    discards rows that were never written, so the wrapper's question is lost."""
    stream = (b"lane-agent: folder not pre-trusted; the agent asks\r\n"
              b"\x1b[?1049h\x1b[2J\x1b[HTUI title\r\n")
    assert capture(tmp_path, stream) == (
        b"lane-agent: folder not pre-trusted; the agent asks\nTUI title\n")


def test_a_full_screen_counter_or_blinking_bullet_is_written_once_in_final_form(tmp_path):
    """R9.4 (Validator decision): in full-screen mode a row whose text changes only in its
    digits (an elapsed-time counter) or in a blinking ⏺ bullet is written once, in its final
    form: when unrelated text replaces it, or at EOF. Rows change by cell-only repaints.
    Row 2 ticks 3m 24s..3m 27s with its bullet blinking off and back on, then 'CI passed'
    replaces it; row 3 ticks 9s..11s (digit count changes) and is still on screen at EOF.
    Expected (direct): the two final forms, the static row and 'CI passed', once each, and
    no other line (R9 answer: rows count only as the cursor leaves them). Digit-only-different
    lines that scroll are not tested (stated approximation). Falsifier: every tick or blink
    is written as a new line, or a mid-tick form (bullet off, earlier time) is the one kept."""
    frames = [
        ["Pushed the branch", "⏺ Waiting for CI · 3m 24s", "⏺ Running tests · 9s"],
        ["Pushed the branch", "  Waiting for CI · 3m 25s", "  Running tests · 10s"],
        ["Pushed the branch", "⏺ Waiting for CI · 3m 26s", "⏺ Running tests · 11s"],
        ["Pushed the branch", "  Waiting for CI · 3m 27s", "⏺ Running tests · 11s"],
        ["Pushed the branch", "⏺ Waiting for CI · 3m 27s", "⏺ Running tests · 11s"],
        ["Pushed the branch", "CI passed", "⏺ Running tests · 11s"],
    ]
    stream, screen = "\x1b[?1049h\x1b[2J\x1b[H", ["", "", ""]
    for frame in frames:
        stream += "\x1b[?25l" + "".join(
            _repaint_row(r + 1, screen[r], frame[r]) for r in range(3)) + "\x1b[5;1H\x1b[?25h"
        screen = frame
    log = capture(tmp_path, stream.encode())
    assert log.endswith(b"\n") and b"\x1b" not in log, log
    assert Counter(log.decode().split("\n")[:-1]) == Counter(
        ["Pushed the branch", "⏺ Waiting for CI · 3m 27s", "CI passed",
         "⏺ Running tests · 11s"])


@pytest.mark.parametrize(("stream", "expected"), [
    ((SPINNER + LIVE).encode(), (SPINNER_LOG + LIVE_LOG).encode()),
    (b"$ make test\r\nok\r\n$ make test\r\nok\r\nx = 1\r\nx = 1\r\n",
     b"$ make test\nok\n$ make test\nok\nx = 1\nx = 1\n"),
], ids=["spinner", "real-repeats"])
def test_an_inline_pane_that_clears_once_at_startup_still_follows_r1_to_r8(
        tmp_path, stream, expected):
    """R11 (Validator decision): ESC[?1049h ESC[2J ESC[H once at startup, then inline
    drawing, gives the same log as without that prefix (relation; the expected values are
    the R1 and R6 derivations above). Falsifier: the startup clear/home switches the pane
    to full-screen handling, so redrawn spinner text or partial lines are written, or real
    repeats are dropped as R9.2 does in full-screen mode."""
    assert capture(tmp_path, b"\x1b[?1049h\x1b[2J\x1b[H" + stream) == expected


# PR #182 review findings. Expected logs are direct from that task brief (normative).
# The brief gives no injected clock: R1 polls the log until the settled line is there or
# the stated ~8 s deadline fails, and the writes stay less than ~0.5 s apart so input
# never looks quiet. R2 waits until a ready line is in the log (capture is running),
# then the 1 s pause is the signal delay, under the ~2 s tick. Process exit is what
# the following poll waits for.

BUSY_DEADLINE_S = 8.0
BUSY_GAP_S = 0.4  # under the ~0.5 s gap that must not count as quiet
SPINNER_GLYPHS = "⣯⣟⡿⢿⣻⣽⣾⣷✢✳✶✻✽·"
SETTLED_LINE = b"The lane recorded this line.\n"


def _stop(child: subprocess.Popen[bytes]) -> None:
    if child.poll() is None:
        child.kill()
        try:
            child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            return
    for pipe in (child.stdin, child.stdout, child.stderr):
        if pipe is not None and not pipe.closed:
            pipe.close()


def _expect_settled_while_busy(tmp_path: Path, first: bytes, frame: Callable[[], bytes],
                               want: bytes) -> None:
    """Write ``first``, then ``frame`` with no quiet gap, until the log is ``want``."""
    child = _start(tmp_path)
    try:
        assert child.stdin is not None
        child.stdin.write(first)
        child.stdin.flush()
        deadline = time.monotonic() + BUSY_DEADLINE_S
        while True:
            assert child.poll() is None, f"capture exited early: {child.returncode}"
            child.stdin.write(frame())
            child.stdin.flush()
            if _log(tmp_path) == want:
                break
            assert time.monotonic() < deadline, (
                f"settled text missing while input stayed busy: {_log(tmp_path)!r}")
            time.sleep(BUSY_GAP_S)
        # The line was observed with stdin still open. A few more frames, still before
        # EOF, show that later input does not repeat it.
        for _ in range(3):
            child.stdin.write(frame())
            child.stdin.flush()
            time.sleep(BUSY_GAP_S)
        assert child.poll() is None
        assert _log(tmp_path) == want
        _finish(child)
    finally:
        if child.poll() is None:
            _stop(child)
    assert _log(tmp_path) == want


def _spinner_frame() -> Callable[[], bytes]:
    glyphs = cycle(SPINNER_GLYPHS)

    def frame() -> bytes:
        # Spinner on the row under the settled line: CR, up one, glyph, erase, return.
        return f"\r\x1b[1A{next(glyphs)}  \x1b[K\r\n".encode()

    return frame


def _sgr_frame() -> bytes:
    return b"\x1b[0m"


def test_a_settled_line_reaches_the_log_while_a_spinner_keeps_input_busy(tmp_path):
    """PR #182 R1. A finished line is logged while a spinner keeps redrawing on the next
    row every 0.4 s, before input stops and before EOF. Spinner glyphs never become text.

    Expected (direct): the log is exactly the settled line. Falsifier: the log stays empty
    until input pauses (the live 0-byte lane log), a glyph frame is written, or the line
    is written again on a later frame or at EOF."""
    _expect_settled_while_busy(
        tmp_path, b"The lane recorded this line.\r\n\r\n", _spinner_frame(), SETTLED_LINE)


def test_a_settled_line_reaches_the_log_while_sgr_resets_keep_input_busy(tmp_path):
    """PR #182 R1. The same line is logged while a bare ESC[0m arrives every 0.4 s. That
    reset adds no visible text and never leaves a quiet gap.

    Expected (direct): the log is exactly the settled line. Falsifier: any input, including
    an SGR reset, postpones the log until the stream goes quiet."""
    _expect_settled_while_busy(tmp_path, SETTLED_LINE, _sgr_frame, SETTLED_LINE)


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGHUP], ids=["SIGTERM", "SIGHUP"])
def test_a_held_line_is_in_the_log_after_the_capture_is_signalled(tmp_path, sig):
    """PR #182 R2. A ready line must appear in the log before the signal, so capture is
    already running. Then one held line, SIGTERM or SIGHUP about 1 s later (under the
    ~2 s tick), and after exit both lines are in the log.

    Expected (direct): the log is the ready line plus the held line. The exit status is
    not stated. Falsifier: the process dies and the held line is missing. The ready wait
    polls the log; the 1 s sleep is the stated signal delay; exit is polled to a deadline."""
    ready = b"ready\n"
    held = b"Flush this line on the signal.\n"
    child = _start(tmp_path)
    try:
        assert child.stdin is not None
        child.stdin.write(b"ready\r\n")
        child.stdin.flush()
        wait_for_log(tmp_path, child, ready)
        child.stdin.write(held)
        child.stdin.flush()
        time.sleep(1.0)
        child.send_signal(sig)
        deadline = time.monotonic() + BUSY_DEADLINE_S
        while child.poll() is None:
            assert time.monotonic() < deadline, "capture did not exit after the signal"
            time.sleep(0.05)
        assert _log(tmp_path) == ready + held
    finally:
        _stop(child)


def _redraw_rows(rows: list[str], *, bottom_up: bool = False) -> str:
    """Repaint every row at its absolute position. Row 2 and below mark a full-screen stream.

    ``bottom_up`` paints the bottom row first, then the row above, as a TUI can.
    """
    indexed = list(enumerate(rows, start=1))
    if bottom_up:
        indexed.reverse()
    return "".join(f"\x1b[{index};1H{text}\x1b[K" for index, text in indexed)


@pytest.mark.parametrize("bottom_up", [False, True], ids=["top-down", "bottom-up"])
def test_scrolled_lines_that_differ_only_by_a_number_are_all_logged(tmp_path, bottom_up):
    """PR #182 R3. A 2-row full-screen pane scrolls by repainting both rows, shifted up
    one, with the new line at the bottom: 'Failed test 1', then 'Failed test 2', then
    'Failed test 3'. Across frames those lines share a screen row and differ only by
    the number. Top-down paints row 1 then row 2; bottom-up paints the bottom row first.

    Expected (direct): the log is those three lines, in that order, once each.
    Falsifier: the later number replaces the earlier line, so the log keeps only
    'Failed test 2' or 'Failed test 3'."""
    emitted: list[str] = []
    stream = "\x1b[?1049h\x1b[2J\x1b[H"
    for line in ("Failed test 1", "Failed test 2", "Failed test 3"):
        emitted.append(line)
        window = emitted[-2:]
        window += [""] * (2 - len(window))
        stream += _redraw_rows(window, bottom_up=bottom_up)
    assert capture(tmp_path, stream.encode()) == (
        b"Failed test 1\nFailed test 2\nFailed test 3\n")


def test_an_in_place_counter_is_logged_once_in_its_final_form(tmp_path):
    """PR #182 R3 control. Each tick is a whole frame: row 1 and row 3 are repainted with
    the same text, row 2 shows 'Working (1s)' through 'Working (5s)', and the cursor
    parks on row 4 so it leaves the counter row between ticks.

    Expected (direct for the counter; the static rows are unchanged text, so they are
    logged once too): the counter appears once, as 'Working (5s)'. Order is not the
    claim. Falsifier: each tick is a new log line, or an earlier tick is the one kept."""
    frames = []
    for n in range(1, 6):
        frames.append(
            "\x1b[1;1HBuild started\x1b[K"
            f"\x1b[2;1HWorking ({n}s)\x1b[K"
            "\x1b[3;1HStill here\x1b[K"
            "\x1b[4;1H"
        )
    stream = "\x1b[?1049h\x1b[2J\x1b[H" + "".join(frames)
    log = capture(tmp_path, stream.encode())
    assert log.endswith(b"\n") and b"\x1b" not in log, log
    assert Counter(log.decode().split("\n")[:-1]) == Counter(
        ["Build started", "Working (5s)", "Still here"])


def test_an_in_place_edit_logs_the_finished_row_not_the_half_updated_one(tmp_path):
    """PR #182 R4. Full-screen before the edit: row 2 is painted as
    'So I'll update the task file' (ESC[2;1H, r > 1). ESC[2;9H then overwrites from
    column 9, so the row reads 'So I'll the task file', and a second ESC[2;9H on that
    same row writes the word back. The cursor then leaves to row 3.

    Column 9 is derived: 'So I'll ' is 8 characters, so the replaced word starts there.
    Expected (direct): the finished sentence is logged and the half-updated line is not.
    'Next line.' is the row the cursor left onto. Falsifier: the log contains
    'So I'll the task file'."""
    stream = (
        "\x1b[?1049h\x1b[2J\x1b[H"
        "\x1b[2;1HSo I'll update the task file\x1b[K"
        "\x1b[2;9Hthe task file\x1b[K"
        "\x1b[2;9Hupdate the task file\x1b[K"
        "\x1b[3;1HNext line.\x1b[K"
    )
    assert capture(tmp_path, stream.encode()) == (
        b"So I'll update the task file\nNext line.\n")


def test_a_stray_unterminated_csi_does_not_swallow_the_next_line(tmp_path):
    """PR #182 R5. A stray ESC[ with no terminator, then a newline and ordinary text.

    Expected (direct): 'The ordinary text stays intact.' is one whole log line. The
    plain line before the break is kept. What the broken sequence itself leaves between
    those lines is not stated, so it is not compared. Falsifier: the next line is
    missing, or its first characters are eaten."""
    log = capture(tmp_path, b"Kept before.\n\x1b[\nThe ordinary text stays intact.\n")
    assert log.startswith(b"Kept before.\n"), log[:200]
    assert b"The ordinary text stays intact." in log.split(b"\n"), log


# Cursor rests on the second line of the 2-line region. ESC[2K ESC[1A erases that line
# and moves up; ESC[2K ESC[G erases the top line and returns to column 1.
_ERASE_TWO_LINE_REGION = "\x1b[2K\x1b[1A\x1b[2K\x1b[G"
_INK_INTERVAL_S = 0.1  # ~10 frames/s
_INK_DURATION_S = 10.0
_SUMMARY_LINE = b"Static summary: 3 files changed"
_PLAIN_BEFORE_REGION = b"Noted before the live region."
_REGION_CONTENT = ("Read the manifest.", "Checked the parser.", "Wrote the notes.")
_FOOTER_RULE = "────"
_FOOTER_MODE = "> mode: …"
_REGION_GROW_S = 3.0


def _log_lines(log: bytes) -> list[bytes]:
    if not log:
        return []
    parts = log.split(b"\n")
    if log.endswith(b"\n"):
        return parts[:-1]
    return parts


def _ink_frame(tick: int, *, erase: bool) -> bytes:
    glyph = SPINNER_GLYPHS[tick % len(SPINNER_GLYPHS)]
    prefix = _ERASE_TWO_LINE_REGION if erase else ""
    return f"{prefix}Static summary: 3 files changed\n{glyph}  {tick}".encode()


def _no_spinner_glyphs(log: bytes) -> None:
    for glyph in SPINNER_GLYPHS:
        assert glyph.encode() not in log, log


def test_a_static_summary_is_logged_once_during_a_live_region_redraw(tmp_path):
    """PR #182 R1, ink / log-update redraw. One plain line, then a 2-line inline region
    rewritten at ~10 frames/s for ~10 s. After the first paint, each frame erases the
    spinner line and the summary line, then writes 'Static summary: 3 files changed',
    a newline, and a braille spinner with a ticking count.

    Expected (direct): the summary is one log line within ~8 s while frames are still
    arriving, and it is not written again. The plain line is logged once. Spinner glyphs
    stay out of the log. Falsifier: the summary is still absent while the redraw
    continues, or a later frame writes it again."""
    child = _start(tmp_path)
    try:
        assert child.stdin is not None
        child.stdin.write(_PLAIN_BEFORE_REGION + b"\n")
        child.stdin.flush()
        started = time.monotonic()
        appear_by = started + BUSY_DEADLINE_S
        stop_at = started + _INK_DURATION_S
        tick = 0
        appeared = None
        while True:
            assert child.poll() is None, f"capture exited early: {child.returncode}"
            child.stdin.write(_ink_frame(tick, erase=tick > 0))
            child.stdin.flush()
            tick += 1
            log = _log(tmp_path)
            lines = _log_lines(log)
            assert lines.count(_SUMMARY_LINE) <= 1, log
            if _SUMMARY_LINE in lines:
                if appeared is None:
                    appeared = time.monotonic()
                    assert appeared <= appear_by, f"summary late: {log!r}"
                if time.monotonic() >= stop_at:
                    break
            else:
                assert time.monotonic() < appear_by, (
                    f"summary missing while the region kept redrawing: {log!r}")
            time.sleep(_INK_INTERVAL_S)
        assert appeared is not None
        assert _log_lines(_log(tmp_path)).count(_PLAIN_BEFORE_REGION) == 1
        _no_spinner_glyphs(_log(tmp_path))
        _finish(child)
    finally:
        if child.poll() is None:
            _stop(child)
    final = _log_lines(_log(tmp_path))
    assert final.count(_SUMMARY_LINE) == 1
    assert final.count(_PLAIN_BEFORE_REGION) == 1
    _no_spinner_glyphs(_log(tmp_path))


def _growing_region(content: list[str], tick: int, previous: int) -> tuple[str, int]:
    """Redraw the inline region with ``\\r ESC[nA``, ``ESC[K\\r\\n`` per line, then ESC[J."""
    glyph = SPINNER_GLYPHS[tick % len(SPINNER_GLYPHS)]
    lines = [*content, f"{glyph}  working", _FOOTER_RULE, _FOOTER_MODE]
    move = f"\r\x1b[{previous}A" if previous else ""
    body = "".join(f"{line}\x1b[K\r\n" for line in lines)
    return move + body + "\x1b[J", len(lines)


def test_a_growing_region_logs_content_and_each_footer_line_once(tmp_path):
    """PR #182 R1, footer repeats. An inline region grows by one content line every ~3 s
    while a braille spinner row is redrawn every 0.4 s. The footer is the rule '────'
    and '> mode: …', rewritten with the region each frame (``\\r ESC[nA``, ``ESC[K\\r\\n``,
    ESC[J) so it moves down as content is inserted above it.

    Expected (direct for content; footer once is R1's settled text plus this review's
    'at most once'): each content line is in the log while the spinner is still running,
    and each footer line is logged once over the whole run. A plain repeated line with no
    redraw is already required by test_a_row_is_written_once_per_change_and_real_repeats_are_kept.
    Falsifier: a content line stays out of the log until the spinner stops, or a footer
    line is written again when the region moves down."""
    child = _start(tmp_path)
    try:
        assert child.stdin is not None
        content: list[str] = []
        previous = 0
        tick = 0
        next_grow = time.monotonic()
        introduced: dict[str, float] = {}
        seen: set[str] = set()
        while len(seen) < len(_REGION_CONTENT):
            assert child.poll() is None, f"capture exited early: {child.returncode}"
            now = time.monotonic()
            if len(content) < len(_REGION_CONTENT) and now >= next_grow:
                content.append(_REGION_CONTENT[len(content)])
                introduced[content[-1]] = now
                next_grow = now + _REGION_GROW_S
            frame, previous = _growing_region(content, tick, previous)
            child.stdin.write(frame.encode())
            child.stdin.flush()
            tick += 1
            lines = _log_lines(_log(tmp_path))
            for line in content:
                if line.encode() in lines:
                    seen.add(line)
                else:
                    assert time.monotonic() < introduced[line] + BUSY_DEADLINE_S, (
                        f"{line!r} missing while the spinner kept the region busy: "
                        f"{_log(tmp_path)!r}")
            for line in (*_REGION_CONTENT, _FOOTER_RULE, _FOOTER_MODE):
                assert lines.count(line.encode()) <= 1, _log(tmp_path)
            _no_spinner_glyphs(_log(tmp_path))
            time.sleep(BUSY_GAP_S)
        assert child.poll() is None
        _finish(child)
    finally:
        if child.poll() is None:
            _stop(child)
    final = _log_lines(_log(tmp_path))
    positions = [final.index(line.encode()) for line in _REGION_CONTENT]
    assert positions == sorted(positions)
    assert all(final.count(line.encode()) == 1 for line in _REGION_CONTENT)
    assert final.count(_FOOTER_RULE.encode()) == 1
    assert final.count(_FOOTER_MODE.encode()) == 1
    _no_spinner_glyphs(_log(tmp_path))
