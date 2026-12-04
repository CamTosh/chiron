"""The wake logs the launcher names at launch exist and are safe to open (pr170).

Contract (task brief, pr170): at launch `tmux_lane.sh` prints where wakes land, the slot's
`wake.jsonl` and the run's `events.jsonl`. A named log the operator is pointed at must exist
as a regular, owner-only file; the launcher must not follow a planted link, must not clobber
an existing log, and must not hang on a FIFO planted at a log path.

Path oracle: the watcher writes a slot's wakes to `<run>/tmux-lanes/wake.jsonl` and run events
to `<run>/events.jsonl` (the `Watched` fixture in tests/test_lane_controls.py and the
`Lane` fixture in tests/test_lane_turn_end.py read them there). The launcher must name the
logs wakes actually land in, so test 1 ties its printed paths to those.

Fidelity: the real launcher on a real ignited run (`Lanes`); tmux is the fixture's stub, so
no agent starts. Nothing is patched.
"""

from __future__ import annotations

import os
import re
import stat
import threading
from pathlib import Path

from tests.test_lane_controls import Lanes

LAUNCH_BOUND_S = 120  # far above a stubbed launch; only a hang reaches it


def _logs(lanes: Lanes) -> tuple[Path, Path]:
    return lanes.root / "tmux-lanes" / "wake.jsonl", lanes.root / "events.jsonl"


def _named(output: str, name: str) -> set[Path]:
    return {Path(p).resolve() for p in re.findall(rf"(/[^\s'\"`]*?{re.escape(name)})", output)}


def _owner_only_regular(path: Path) -> None:
    info = path.lstat()
    assert stat.S_ISREG(info.st_mode), f"{path} is not a regular file"
    assert stat.S_IMODE(info.st_mode) == 0o600, oct(stat.S_IMODE(info.st_mode))


def test_a_fresh_launch_creates_both_named_logs_owner_only(tmp_path: Path) -> None:
    """Falsifier: the launcher prints a wake log path it never creates, names a log other than
    the one wakes land in, or creates it group/world readable."""
    lanes = Lanes(tmp_path)
    wake, events = _logs(lanes)
    assert not wake.exists()  # precondition: the launch, not ignition, must create it
    events_existed = events.exists()
    launched = lanes.lane("coder")
    output = launched.stdout + launched.stderr
    assert launched.returncode == 0, output
    assert wake.resolve() in _named(output, "wake.jsonl"), output
    assert events.resolve() in _named(output, "events.jsonl"), output
    _owner_only_regular(wake)
    if events_existed:
        # Ignition made it; its mode belongs to the existing-log contract (test 3).
        assert stat.S_ISREG(events.lstat().st_mode)
    else:
        _owner_only_regular(events)


def test_dangling_symlinks_at_both_logs_are_not_followed(tmp_path: Path) -> None:
    """Falsifier: the launcher creates the logs with `touch`/`>>`, which follow the link and
    create a file wherever the planted link points."""
    lanes = Lanes(tmp_path)
    wake, events = _logs(lanes)
    wake.parent.mkdir(parents=True, exist_ok=True)
    events.unlink(missing_ok=True)
    targets = {wake: tmp_path / "elsewhere" / "wake-target", events: tmp_path / "events-target"}
    targets[wake].parent.mkdir()
    for link, target in targets.items():
        link.symlink_to(target)
    launched = lanes.lane("coder")
    assert launched.returncode == 0, launched.stdout + launched.stderr
    for target in targets.values():
        assert not target.exists() and not target.is_symlink(), target


def test_an_existing_log_keeps_its_content_and_mode(tmp_path: Path) -> None:
    """Falsifier: the launcher truncates (`: >`) or re-creates an existing log, or chmods a log
    the operator already owns."""
    lanes = Lanes(tmp_path)
    wake, events = _logs(lanes)
    wake.parent.mkdir(parents=True, exist_ok=True)
    wake.write_bytes(b'{"kind":"earlier-wake","slot":"coder"}\n')
    wake.chmod(0o640)
    if not events.exists():
        events.write_bytes(b'{"kind":"earlier-event"}\n')
    events.chmod(0o640)
    before = {path: path.read_bytes() for path in (wake, events)}
    launched = lanes.lane("coder")
    assert launched.returncode == 0, launched.stdout + launched.stderr
    for path, content in before.items():
        # Appending is allowed (the launch may record itself); losing earlier rows is not.
        assert path.read_bytes().startswith(content), path
        assert stat.S_IMODE(path.stat().st_mode) == 0o640, path


def test_a_fifo_at_a_log_path_does_not_hang_the_launch(tmp_path: Path) -> None:
    """Falsifier: the launcher opens the planted FIFO and blocks forever waiting for a peer.

    The launch runs on a thread with a generous bound. If it is still blocked at the bound, the
    test opens the FIFO read-write without blocking, which releases any opener of either end, so
    the launcher process exits and is reaped before the test fails."""
    lanes = Lanes(tmp_path)
    wake, _ = _logs(lanes)
    wake.parent.mkdir(parents=True, exist_ok=True)
    os.mkfifo(wake, 0o600)
    finished: list[object] = []
    worker = threading.Thread(target=lambda: finished.append(lanes.lane("coder")), daemon=True)
    worker.start()
    worker.join(LAUNCH_BOUND_S)
    hung = worker.is_alive()
    if hung:
        # Cleanup only (the test already failed): holding both ends wakes a blocked opener;
        # closing then gives a blocked reader EOF.
        release = os.open(wake, os.O_RDWR | os.O_NONBLOCK)
        try:
            worker.join(10)
        finally:
            os.close(release)
        worker.join(LAUNCH_BOUND_S)
    assert not hung, f"launch blocked on the FIFO at {wake} for {LAUNCH_BOUND_S}s"
    assert finished, "the launch raised instead of returning"
