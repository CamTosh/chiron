"""Bootstrap driver regressions using owned native-protocol fixtures, never tmux seats."""

from __future__ import annotations

import importlib
import json
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest


def eventually(function, timeout=5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = function()
        if value:
            return value
        time.sleep(0.02)
    raise AssertionError("owned native fixture did not reach expected state")


# Oracle: docs/HARNESS.md interactive Claude contract. These tests run the real
# wrapper, terminal, hook commands, receipt store and message transport. The fake
# executable only supplies native lifecycle reports, not Factory acknowledgments.
CLAUDE_TERMINAL = r"""
import json, os, pathlib, subprocess, sys, tty
args = sys.argv[1:]
folder = pathlib.Path(__file__).parent
settings = json.loads(pathlib.Path(args[args.index('--settings') + 1]).read_text())
flag = '--resume' if '--resume' in args else '--session-id'
session = args[args.index(flag) + 1]
assert os.isatty(0) and os.isatty(1)
assert '-p' not in args and '--print' not in args
assert '--input-format' not in args and '--output-format' not in args
(folder / 'argv.json').write_text(json.dumps(args))
def hook(event, **fields):
    payload = dict(hook_event_name=event, session_id=session, cwd=os.getcwd(), **fields)
    for group in settings['hooks'][event]:
        for entry in group['hooks']:
            subprocess.run(entry['command'], shell=True, input=json.dumps(payload),
                           text=True, check=True, timeout=5)
tty.setraw(0)
hook('SessionStart')
buffer = b''
import select
queued = []
while True:
    if (folder / 'emit-stop').exists():
        # The current turn ends; a program gives what it had queued at that point.
        (folder / 'emit-stop').unlink()
        hook('Stop', stop_hook_active=False)
        for text in queued:
            hook('UserPromptSubmit', prompt=text)
            hook('Stop', stop_hook_active=False)
        queued = []
    if not select.select([0], [], [], 0.05)[0]:
        continue
    byte = os.read(0, 1)
    if not byte: break
    buffer += byte
    if not buffer.endswith(b'\r'): continue
    text = buffer[:-1].decode().replace('\x1b[200~', '').replace('\x1b[201~', '')
    buffer = b''
    if (folder / 'dialog-open').exists():
        # A host dialog holds the screen: it takes the keys, the session never sees them.
        with (folder / 'swallowed.jsonl').open('a') as out:
            out.write(json.dumps(dict(text=text)) + '\n')
        continue
    if (folder / 'queue-mode').exists():
        # Busy: the program takes the prompt into its own queue and reports it later.
        queued.append(text)
        continue
    if (folder / 'drain-swallowed').exists() and (folder / 'swallowed.jsonl').exists():
        # A program that had queued them after all reports them before this one.
        for row in (folder / 'swallowed.jsonl').read_text().splitlines():
            hook('UserPromptSubmit', prompt=json.loads(row)['text'])
        (folder / 'swallowed.jsonl').unlink()
    with (folder / 'received.jsonl').open('a') as out:
        out.write(json.dumps(dict(text=text, pid=os.getpid())) + '\n')
    if 'EXIT' in text: break
    if 'WAIT_REPORT' in text:
        import time
        while not (folder / 'allow-report').exists(): time.sleep(.01)
    hook('UserPromptSubmit', prompt=text)
    if 'NO_STOP' not in text: hook('Stop', stop_hook_active=False)
hook('SessionEnd')
"""


@pytest.fixture
def claude_terminal(tmp_path, monkeypatch, request):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "harness"))
    driver = importlib.import_module("persistent_lane")
    dialogue = importlib.import_module("lane_dialogue")
    slot = getattr(request, "param", "coder")
    root = tmp_path / "native"
    folder = root / "tmux-lanes" if slot == "coder" else root
    folder.mkdir(parents=True)
    (root / "harness.json").write_text(json.dumps({"run_id": "r", "tmux_socket": "fixture"}))
    executable = folder / "cl"
    executable.write_text(f"#!{sys.executable}\n" + CLAUDE_TERMINAL)
    executable.chmod(0o755)
    prompt = root / "prompt"
    prompt.write_text("initial")
    harness = Path(__file__).resolve().parents[1] / "harness"
    output = (root / "wrapper-output").open("w")
    child = subprocess.Popen(
        [
            sys.executable,
            str(harness / "lane_agent.py"),
            "run",
            "--slot",
            slot,
            "--log",
            str(folder / f"{slot}-log"),
            "--exits",
            str(folder / f"{slot}-exits.jsonl"),
            "--prompt-arg",
            str(prompt),
            "--session-agent",
            "claude",
            "--session-file",
            str(folder / f"{slot}-thread-id"),
            "--persistent",
            "--run-root",
            str(root),
            "--",
            str(executable),
        ],
        stdout=output,
        stderr=subprocess.STDOUT,
    )

    class Terminal:
        def __init__(self):
            self.root, self.folder, self.driver, self.child = root, folder, driver, child

        def raw(self):
            path = folder / f"{slot}-persistent.json"
            return json.loads(path.read_text()) if path.exists() else {}

        def received(self):
            path = folder / "received.jsonl"
            return (
                [json.loads(row) for row in path.read_text().splitlines()] if path.exists() else []
            )

        def plan(self, text, kind="status-probe"):
            return dialogue.plan_message(
                root,
                sender="validator",
                lane="coder",
                message_kind=kind,
                text=text,
                basis="interactive contract regression",
                authority="task-specification" if kind == "progress-review" else "runtime-protocol",
            )["message_id"]

        def send(self, message, thread=None, **kwargs):
            return driver.request(root, slot, message, thread or self.raw()["session_id"], **kwargs)

    lane = Terminal()
    try:
        eventually(lambda: lane.raw().get("phase") == "stop-reported")
        yield lane
    finally:
        (folder / "allow-report").touch()
        if child.poll() is None:
            # Signal only our owned wrapper, which owns terminal child cleanup.
            child.terminate()
        child.wait(timeout=5)
        output.close()


def test_claude_prompt_observation_is_not_completion_and_native_queue_remains_available(
    claude_terminal,
):
    lane = claude_terminal
    before = lane.raw()
    first = lane.plan("NO_STOP work remains active")
    lane.send(first)
    eventually(lambda: lane.send(first)["state"] == "observed")
    assert lane.raw()["phase"] == "prompt-observed"
    second = lane.plan("NO_STOP FACTORY_REVIEW verdict=REDIRECT\nChange course.", "progress-review")
    lane.send(second)
    eventually(lambda: lane.send(second)["state"] == "observed")
    assert lane.raw()["phase"] == "prompt-observed"
    assert lane.raw()["worker"] == before["worker"]
    assert lane.raw()["session_id"] == before["session_id"]
    assert len(lane.received()) == 3
    with pytest.raises(ValueError):
        lane.driver.interrupt(lane.root, "coder")


def test_claude_retry_never_retypes_unobserved_or_observed_input(claude_terminal):
    lane = claude_terminal
    marker = lane.root / "must-not-execute"
    message = lane.plan(f"WAIT_REPORT literal $(touch {marker})")
    state = lane.raw()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.connect(state["socket"])
        client.shutdown(socket.SHUT_RD)
        client.sendall(
            json.dumps(
                {"token": state["token"], "message_id": message, "thread": state["session_id"]}
            ).encode()
            + b"\n"
        )
        client.shutdown(socket.SHUT_WR)
    eventually(lambda: len(lane.received()) == 2)
    for _ in range(2):
        assert lane.send(message)["state"] == "submitted"
    assert lane.send(lane.plan("cannot overtake unresolved custody"))["state"] == "busy"
    assert len(lane.received()) == 2
    (lane.folder / "allow-report").touch()
    eventually(lambda: lane.send(message)["state"] == "observed")
    assert lane.send(message)["state"] == "observed"
    assert len(lane.received()) == 2
    assert not marker.exists()


def test_claude_wrong_session_and_stale_worker_refuse_input(claude_terminal):
    lane = claude_terminal
    message = lane.plan("not for a foreign session")
    before = lane.received()
    with pytest.raises(ValueError):
        lane.send(message, thread="wrong-conversation")
    path = lane.folder / "coder-process.json"
    receipt = json.loads(path.read_text())
    altered = {**receipt, "worker": {**receipt["worker"], "started": "stale"}}
    lane.driver.store(path, altered)
    try:
        with pytest.raises(ValueError):
            lane.send(message)
        assert lane.received() == before
    finally:
        lane.driver.store(path, receipt)
    lane.send(message)
    eventually(lambda: lane.send(message)["state"] == "observed")


def watchdog_saw(lane, dialog, age=0.0, readable=True):
    """What the lane watchdog would write after reading the pane (its ``<slot>-watch.json``)."""
    record = {"last_check": time.time() - age,
              "evidence": {"pane": "fixture-digest" if readable else None},
              "dialog": {"kinds": dialog, "digest": "fixture"} if dialog else None}
    path = lane.folder / "coder-watch.json"
    path.with_suffix(".tmp").write_text(json.dumps(record))
    path.with_suffix(".tmp").replace(path)


def test_a_message_waits_untyped_while_the_watchdog_sees_a_host_dialog(claude_terminal):
    """Devon's Cursor Tester: input typed into a permission prompt is lost.

    Falsifier: the message is typed while a held dialog shows, or is never typed once it
    closes."""
    lane = claude_terminal
    watchdog_saw(lane, ["permission_prompt"])
    message = lane.plan("amendment while a dialog is open")
    assert lane.send(message)["state"] == "queued"
    held = eventually(lambda: lane.send(message).get("waiting_on"))
    assert held["kinds"] == ["permission_prompt"]  # the Validator is told why
    watchdog_saw(lane, None, readable=False)  # the next check could not read the pane
    time.sleep(2.5)  # more than two rereads of the watch record
    assert lane.send(message)["state"] == "queued"
    assert len(lane.received()) == 1 and not (lane.folder / "swallowed.jsonl").exists()
    watchdog_saw(lane, None)
    eventually(lambda: lane.send(message)["state"] == "observed")
    assert [row["text"] for row in lane.received()][1].startswith("amendment while a dialog")


def test_a_message_a_dialog_took_is_released_never_retyped_and_settles_late(claude_terminal):
    """Typed just before the watchdog saw the dialog: the dialog took it.

    Falsifier: the lane stays stuck behind it (later messages busy forever), it is typed
    again, or a later report of exactly it is not recorded as received."""
    lane = claude_terminal
    (lane.folder / "dialog-open").touch()
    taken = lane.plan("taken by the dialog")
    lane.send(taken)
    eventually(lambda: (lane.folder / "swallowed.jsonl").exists())
    assert lane.send(taken)["state"] == "submitted"
    assert lane.send(lane.plan("blocked behind it"))["state"] == "busy"  # as today
    watchdog_saw(lane, ["permission_prompt"])
    eventually(lambda: lane.raw()["deliveries"][taken].get("dialog_seen"))
    assert lane.send(taken)["state"] == "submitted"  # still showing: nothing released yet
    (lane.folder / "dialog-open").unlink()
    watchdog_saw(lane, None, readable=False)
    time.sleep(2.5)
    assert lane.send(taken)["state"] == "submitted"  # an unreadable check closes nothing
    watchdog_saw(lane, None)
    eventually(lambda: lane.raw()["deliveries"][taken].get("dialog_closed"))
    time.sleep(2.5)
    assert lane.send(taken)["state"] == "submitted"  # closed, but no turn has ended since
    (lane.folder / "emit-stop").touch()
    eventually(lambda: lane.send(taken)["state"] == "unknown", timeout=20)
    (lane.folder / "drain-swallowed").touch()
    after = lane.plan("accepted after the dialog closed")
    assert lane.send(after)["state"] in ("queued", "submitted", "observed")
    eventually(lambda: lane.send(after)["state"] == "observed")
    settled = eventually(lambda: lane.send(taken)["state"] == "observed" and lane.send(taken))
    assert settled["settled_from"] == "unknown"
    texts = [row["text"] for row in lane.received()]
    assert sum("taken by the dialog" in text for text in texts) == 0  # never typed again
    assert sum("accepted after the dialog" in text for text in texts) == 1


@pytest.mark.parametrize("dialog, age", [(["usage_limit"], 0.0), (["permission_prompt"], 600.0)])
def test_a_usage_limit_or_a_stale_watch_record_changes_nothing(claude_terminal, dialog, age):
    """Only a recent check that saw a held dialog holds input: a usage limit does not, and a
    stopped watchdog's old record must never hold a lane. Falsifier: the message waits."""
    lane = claude_terminal
    watchdog_saw(lane, dialog, age)
    message = lane.plan("typed as today")
    lane.send(message)
    eventually(lambda: lane.send(message)["state"] == "observed")


def test_a_message_the_program_queued_before_a_dialog_is_reported_not_released(claude_terminal):
    """The program had taken the message into its own queue when a dialog appeared.

    Falsifier: it is released as taken by the dialog (and its content resent as a duplicate)
    instead of being recorded as received when the program gives it at the turn's end."""
    lane = claude_terminal
    (lane.folder / "queue-mode").touch()
    message = lane.plan("queued by the program")
    lane.send(message)
    eventually(lambda: lane.send(message)["state"] == "submitted")
    watchdog_saw(lane, ["permission_prompt"])
    eventually(lambda: lane.raw()["deliveries"][message].get("dialog_seen"))
    watchdog_saw(lane, None)
    eventually(lambda: lane.raw()["deliveries"][message].get("dialog_closed"))
    (lane.folder / "queue-mode").unlink()
    (lane.folder / "emit-stop").touch()
    reported = eventually(lambda: lane.send(message)["state"] == "observed" and lane.send(message))
    assert "settled_from" not in reported  # received in order, never released
