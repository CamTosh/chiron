"""Terminal outcome and process scope through real, disposable tmux sessions."""
from __future__ import annotations

import importlib
import json
import os
import shlex
import shutil
import subprocess
import time
from pathlib import Path

import pytest

from factory_runtime.storage import run_storage_lock
from harness import lane_watchdog, run_lifecycle, run_record

BASE = Path(__file__).resolve().parents[1]
URL = "https://github.com/example/project/pull/17"
HEAD = "a" * 40


def wait_until(predicate, *, timeout=14):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := predicate():
            return result
        time.sleep(0.06)
    pytest.fail("timed out waiting for observed outcome")


@pytest.mark.parametrize("fixture", [
    "green", "empty", "blocked", "stale", "pending", "unknown",
    "explicit", "explicit-missing", "explicit-duplicate", "explicit-merged",
    "explicit-merged-stale", "explicit-merged-missing", "explicit-closed", "merged",
])
def test_green_requires_exact_head_and_complete_checks(tmp_path, monkeypatch, fixture):
    run_lifecycle.track(tmp_path, URL, HEAD, ("Verify/CI", "Verify/integration")
                        if fixture.startswith("explicit") else ())
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    gh = bin_dir / "gh"
    view = {
        "headRefOid": "b" * 40 if "stale" in fixture else HEAD,
        "state": "MERGED" if "merged" in fixture else (
            "CLOSED" if "closed" in fixture else "OPEN"),
        "isDraft": False,
        "mergeStateStatus": ("BLOCKED" if fixture == "blocked" or fixture.startswith("explicit")
                             else "CLEAN"),
    }
    checks = [] if fixture == "empty" else [
        {"name": "CI", "workflow": "Verify",
         "state": "PENDING" if fixture == "pending" else "SUCCESS"},
    ]
    if fixture.startswith("explicit") and "missing" not in fixture:
        checks.append({"name": "integration", "workflow": "Verify", "state": "SUCCESS"})
    if fixture == "explicit-duplicate":
        checks.append(dict(checks[0]))
    code = 1 if fixture == "unknown" else 0
    gh.write_text(
        "#!/bin/sh\ncase \"$2\" in\n"
        + f"view) printf '%s\\n' {shlex.quote(json.dumps(view))} ;;\n"
        + f"checks) printf '%s\\n' {shlex.quote(json.dumps(checks))}; exit {code} ;;\n"
        + "*) exit 90 ;;\nesac\n"
    )
    gh.chmod(0o700)
    monkeypatch.setenv("PATH", str(bin_dir) + os.pathsep + os.environ["PATH"])
    should_stop = fixture in {"green", "explicit", "explicit-merged"}
    assert bool(run_lifecycle.green(tmp_path)) == should_stop


@pytest.mark.parametrize("trigger", ["exit", "green", "merged"])
def test_terminal_stops_only_its_registered_run(tmp_path, monkeypatch, trigger):
    if not shutil.which("tmux"):
        pytest.skip("tmux unavailable")
    repo = tmp_path / "project"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=Test", "-c", "user.email=t@example.test",
         "commit", "-q", "--allow-empty", "-m", "base"], check=True,
    )
    task = tmp_path / "task"
    task.write_text("No processes outside this run should stop.")
    runs = tmp_path / "runs"
    # Preserve the normal short tmux socket parent, not pytest's long fixture path.
    monkeypatch.setenv("TMUX_TMPDIR", "/tmp")
    first = run_record.create(runs, "watched", repo, task.read_bytes())
    other = run_record.create(runs, "unrelated", repo, task.read_bytes())
    _, doc = run_record.load(runs, first.name)
    _, sibling = run_record.load(runs, other.name)

    def tmux(record, *args):
        return subprocess.run(
            [*run_record.tmux_command(record), *args], capture_output=True, text=True, timeout=6,
        )

    def window(record, name):
        p = tmux(record, "list-panes", "-t", name, "-F", "#{pane_pid}")
        p.check_returncode()
        return int(p.stdout.strip())

    def watcher():
        import threading

        done = threading.Thread(target=run_lifecycle.watch, args=(first,),
                                kwargs={"interval": 0.08, "ci_interval": 0.08}, daemon=True)
        done.start()
        return done

    try:
        tmux(doc, "new-session", "-d", "-s", first.name, "-n", "validator",
             "exec sleep 120").check_returncode()
        tmux(doc, "new-window", "-d", "-t", f"={first.name}", "-n", "coder",
             "exec sleep 120").check_returncode()
        for slot in ("validator", "coder"):
            tmux(doc, "set-option", "-w", "-t", f"{first.name}:{slot}",
                 "remain-on-exit", "on").check_returncode()
        tmux(sibling, "new-session", "-d", "-s", other.name, "-n", "untouched",
             "exec sleep 120").check_returncode()
        helper_pid = first / "helper-pid"
        tmux(doc, "run-shell", "-b", f"echo $$ > {shlex.quote(str(helper_pid))}; exec sleep 120"
             ).check_returncode()
        wait_until(lambda: helper_pid.is_file() and helper_pid.stat().st_size)
        helper = int(helper_pid.read_text())
        v, c = window(doc, f"{first.name}:validator"), window(doc, f"{first.name}:coder")
        table = wait_until(lambda: lane_watchdog.process_snapshot())
        identity = {"pid": v, "started": table[v]["started"]}
        (first / "validator-process.json").write_text(json.dumps({
            "schema": "factory-worker-process/1", "slot": "validator", "worker": identity,
        }))
        (first / "evidence").write_text("keep")
        green_ready = tmp_path / "green"
        bin_dir = tmp_path / "fake"
        bin_dir.mkdir()
        gh = bin_dir / "gh"
        gh_polled = tmp_path / "polled"
        view_pattern = json.dumps({
            "headRefOid": HEAD, "isDraft": False, "mergeStateStatus": "%s", "state": "%s",
        }) + "\n"
        checks_pattern = json.dumps([
            {"name": "verify", "workflow": "CI", "state": "%s"},
        ]) + "\n"
        gh.write_text(
            "#!/bin/sh\n"
            + f"if [ -f {shlex.quote(str(green_ready))} ]; then "
            + ("state=MERGED; merge=UNKNOWN; " if trigger == "merged"
               else "state=OPEN; merge=CLEAN; ")
            + "result=SUCCESS; else state=OPEN; merge=BLOCKED; result=PENDING; fi\n"
            + f'if [ "$2" = view ]; then printf {shlex.quote(view_pattern)} "$merge" "$state"; '
            + f"else touch {shlex.quote(str(gh_polled))}; "
            + f'printf {shlex.quote(checks_pattern)} "$result"; fi\n'
        )
        gh.chmod(0o700)
        monkeypatch.setenv("PATH", str(bin_dir) + os.pathsep + os.environ["PATH"])
        run_lifecycle.track(first, URL, HEAD, ("CI/verify",) if trigger == "merged" else ())
        monitor = watcher()
        if trigger == "merged":
            wait_until(gh_polled.is_file)
        else:
            time.sleep(0.2)
        assert not (first / run_lifecycle.TERMINAL).exists()
        def stopped():
            path = first / run_lifecycle.TERMINAL
            if path.exists():
                record = json.loads(path.read_text())
                if record["teardown"] == "stopped":
                    return record
            return None

        # A concurrent validation may still hold storage custody. It cannot veto
        # a terminal transition, although it would prevent storage compaction.
        with run_storage_lock(first, shared=True):
            if trigger == "exit":
                os.kill(v, 15)
            else:
                green_ready.touch()

            report = wait_until(stopped)
        monitor.join(timeout=2)
        assert not monitor.is_alive()
        assert report["outcome"] == ("incomplete" if trigger == "exit" else "ci-green")
        assert tmux(doc, "has-session", "-t", f"={first.name}").returncode != 0
        assert tmux(sibling, "has-session", "-t", f"={other.name}").returncode == 0
        table = lane_watchdog.process_snapshot()
        assert table is not None
        assert c not in table or str(table[c]["state"]).startswith("Z")
        assert helper not in table or str(table[helper]["state"]).startswith("Z")
        assert (first / "evidence").read_text() == "keep"
    finally:
        tmux(doc, "kill-session", "-t", f"={first.name}")
        tmux(sibling, "kill-session", "-t", f"={other.name}")


@pytest.mark.parametrize("trigger", ["close", "exit", "handoff", "expired-handoff"])
def test_kickoff_teardown_and_handoff(tmp_path, monkeypatch, trigger):
    import signal
    import threading

    from harness import inbox_wake, seat_supervisor

    if not shutil.which("tmux"):
        pytest.skip("tmux unavailable")
    monkeypatch.setenv("TMUX_TMPDIR", "/tmp")
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=Test", "-c", "user.email=t@example.test",
         "commit", "-q", "--allow-empty", "-m", "base"], check=True,
    )
    root = run_record.create(tmp_path / "runs", "watched", repo, b"kickoff acceptance")
    outside = run_record.create(tmp_path / "runs", "outside", repo, b"external seat")
    _, doc = run_record.load(root.parent, root.name)
    _, external_doc = run_record.load(outside.parent, outside.name)
    # Startup metadata is exercised separately through the real start entry point.
    run_lifecycle.record_validator_mode(root, "kickoff")

    def tmux(record, *args, check=True):
        process = run_lifecycle._tmux(record, *args)
        if check:
            process.check_returncode()
        return process.stdout.strip()

    def worker(name):
        pid_file = outside / name
        command = f"sleep 120 & p=$!; echo \"$p\" > {shlex.quote(str(pid_file))}; wait \"$p\""
        pane = tmux(external_doc, "new-window", "-d", "-t", "=outside", "-n", name,
                    "-P", "-F", "#{pane_id}", command)
        wait_until(lambda: pid_file.is_file() and pid_file.stat().st_size)
        pid = int(pid_file.read_text())
        table = lane_watchdog.process_snapshot()
        return pane, {"pid": pid, "started": table[pid]["started"]}

    def terminal():
        path = root / run_lifecycle.TERMINAL
        if path.is_file():
            record = json.loads(path.read_text())
            if record["teardown"] == "stopped":
                return record
        return None

    runner = None
    try:
        tmux(doc, "new-session", "-d", "-s", "watched", "-n", "coder", "exec sleep 120")
        tmux(doc, "set-option", "-w", "-t", "watched:coder", "remain-on-exit", "on")
        tmux(external_doc, "new-session", "-d", "-s", "outside", "-n", "parent", "exec sleep 120")
        socket, server = tmux(external_doc, "display-message", "-p",
                              "#{socket_path} #{pid}").split()
        monkeypatch.setenv("TMUX", f"{socket},{server},0")
        pane, old = worker("old")
        if trigger != "close":
            seat_supervisor.bind_validator(root, root.name, old["pid"], old["started"], pane)
        if "handoff" in trigger:
            seat_supervisor.prepare_validator_rebind(root, root.name)
        runner = threading.Thread(target=run_lifecycle.watch, args=(root,),
                                  kwargs={"interval": 0.08}, daemon=True)
        runner.start()
        if trigger == "close":
            inbox_wake.stop(root)
        else:
            os.kill(old["pid"], signal.SIGTERM)
        if trigger == "handoff":
            # Allow the watcher to observe the old process dead *before* there is a replacement.
            wait_until(lambda: old["pid"] not in lane_watchdog.process_snapshot())
            time.sleep(0.45)
            assert not (root / run_lifecycle.TERMINAL).exists()
            pane, new = worker("new")
            os.kill(new["pid"], signal.SIGSTOP)
            wait_until(lambda: "T" in lane_watchdog.process_snapshot()[new["pid"]]["state"])
            seat_supervisor._store(root / "orchestrator/seat-processes.json", {
                "validator": {"identity": old, "identities": [old]},
            })
            seat_supervisor.rebind_validator(
                root, root.name, new["pid"], new["started"], pane,
                old["pid"], old["started"], None, "disposable handoff fixture",
            )
            time.sleep(0.25)
            assert not (root / run_lifecycle.TERMINAL).exists()
            holds = seat_supervisor.load_state(root)["validator"]
            assert "stop:validator-rebind-validation" in holds
            os.kill(new["pid"], signal.SIGKILL)
        if trigger == "expired-handoff":
            path = root / "orchestrator/validator-handoff.json"
            seat_supervisor._store(path, {**json.loads(path.read_text()),
                                         "expires_at": "2000-01-01T00:00:00+00:00"})
        record = wait_until(terminal)
        expected = "validator-closed" if trigger == "close" else "validator-exited"
        assert record["reason"] == expected
        assert record["outcome"] == "incomplete"
        assert tmux(external_doc, "list-sessions", "-F", "#{session_name}") == "outside"
        assert old not in record["owned"]
        if trigger == "close":
            assert lane_watchdog.process_snapshot()[old["pid"]]["started"] == old["started"]
        runner.join(timeout=5)
        inbox = root / "validator/inbox.jsonl"
        assert "FACTORY_RUN_STOPPED" not in (inbox.read_text() if inbox.exists() else "")
    finally:
        tmux(doc, "kill-session", "-t", "=watched", check=False)
        tmux(external_doc, "kill-session", "-t", "=outside", check=False)
        if runner:
            runner.join(timeout=2)


def test_a_kickoff_run_whose_tmux_server_dies_tells_its_validator(tmp_path, monkeypatch):
    import threading

    if not shutil.which("tmux"):
        pytest.skip("tmux unavailable")
    monkeypatch.setenv("TMUX_TMPDIR", "/tmp")
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=Test", "-c", "user.email=t@example.test",
         "commit", "-q", "--allow-empty", "-m", "base"], check=True,
    )
    root = run_record.create(tmp_path / "runs", "crashed", repo, b"kickoff acceptance")
    _, doc = run_record.load(root.parent, root.name)
    run_lifecycle.record_validator_mode(root, "kickoff")
    inbox = root / "validator/inbox.jsonl"
    runner = None
    try:
        # A stray child outlives the server, as a lane's background command can.
        stray = tmp_path / "stray.pid"
        run_lifecycle._tmux(doc, "new-session", "-d", "-s", "crashed", "-n", "coder",
                            f"nohup sleep 120 >/dev/null 2>&1 & echo $! > {stray}; "
                            "exec sleep 120").check_returncode()
        runner = threading.Thread(target=run_lifecycle.watch, args=(root,),
                                  kwargs={"interval": 0.08}, daemon=True)
        runner.start()
        time.sleep(0.5)
        assert runner.is_alive() and not inbox.exists()
        # The whole server goes, as when a laptop sleeps through it or tmux is killed.
        run_lifecycle._tmux(doc, "kill-server")
        wait_until(inbox.exists)
        time.sleep(0.5)
        rows = [json.loads(line) for line in inbox.read_text().splitlines()]
        assert [row["text"].split(" ", 1)[0] for row in rows] == ["FACTORY_RUN_STOPPED"]
        assert "factory resume crashed" in rows[0]["text"]
    finally:
        run_lifecycle._tmux(doc, "kill-server")
        if stray.exists():
            subprocess.run(["kill", stray.read_text().strip()], check=False)
        if runner:
            runner.join(timeout=2)


def test_a_validator_hears_once_of_an_orchestrator_at_a_dialog_or_ended(tmp_path, monkeypatch):
    import threading

    if not shutil.which("tmux"):
        pytest.skip("tmux unavailable")
    monkeypatch.setenv("TMUX_TMPDIR", "/tmp")
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=Test", "-c", "user.email=t@example.test",
         "commit", "-q", "--allow-empty", "-m", "base"], check=True,
    )
    root = run_record.create(tmp_path / "runs", "seatwatch", repo, b"kickoff acceptance")
    _, doc = run_record.load(root.parent, root.name)
    run_lifecycle.record_validator_mode(root, "kickoff")
    inbox = root / "validator/inbox.jsonl"
    exits = root / "orchestrator-exits.jsonl"
    exits.write_text('{"rc":0,"slot":"orchestrator"}\n')  # an earlier life, before this watcher
    runner = None
    # Antigravity's command approval, as its pane shows it, held at the bottom.
    dialog = ("printf 'Requesting permission for:\\n   sleep 300\\nRun this command?\\n"
              "> 1. Yes, run command\\n  4. No, cancel\\n"
              "  ctrl+g edit/expand command\\n'; exec sleep 120")

    def texts():
        rows = inbox.read_text().splitlines() if inbox.exists() else []
        return [json.loads(row)["text"] for row in rows]

    try:
        run_lifecycle._tmux(doc, "new-session", "-d", "-s", "seatwatch", "-n", "orchestrator",
                            dialog).check_returncode()
        run_lifecycle._tmux(doc, "new-window", "-d", "-t", "=seatwatch", "-n", "coder",
                            "exec sleep 120").check_returncode()
        runner = threading.Thread(target=run_lifecycle.watch, args=(root,),
                                  kwargs={"interval": 0.08}, daemon=True)
        runner.start()
        wait_until(lambda: texts())
        time.sleep(0.5)
        assert [t.split(" ", 1)[0] for t in texts()] == ["FACTORY_SEAT_DIALOG"]
        assert "permission_prompt" in texts()[0]
        # The Orchestrator ends while the coder lane keeps the session.
        run_lifecycle._tmux(doc, "kill-window", "-t", "=seatwatch:=orchestrator")
        with exits.open("a") as stream:
            stream.write('{"rc":0,"slot":"orchestrator"}\n')
        wait_until(lambda: len(texts()) == 2)
        time.sleep(0.5)
        told = texts()
        assert [t.split(" ", 1)[0] for t in told] == ["FACTORY_SEAT_DIALOG", "FACTORY_SEAT_EXITED"]
        assert "(exit 0)" in told[1]
        assert f"factory resume seatwatch --runs {root.parent} --seat orchestrator" in told[1]
        # Once the Validator stops its inbox, an Orchestrator leaving is the run ending.
        importlib.import_module("harness.inbox_wake").stop(root)
        with exits.open("a") as stream:
            stream.write('{"rc":0,"slot":"orchestrator"}\n')
        time.sleep(0.6)
        assert len(texts()) == 2
    finally:
        run_lifecycle._tmux(doc, "kill-session", "-t", "=seatwatch")
        if runner:
            runner.join(timeout=2)


def test_dialog_words_on_a_working_orchestrator_screen_are_not_its_dialog(tmp_path, monkeypatch):
    import threading

    if not shutil.which("tmux"):
        pytest.skip("tmux unavailable")
    monkeypatch.setenv("TMUX_TMPDIR", "/tmp")
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=Test", "-c", "user.email=t@example.test",
         "commit", "-q", "--allow-empty", "-m", "base"], check=True,
    )
    root = run_record.create(tmp_path / "runs", "echoed", repo, b"kickoff acceptance")
    _, doc = run_record.load(root.parent, root.name)
    run_lifecycle.record_validator_mode(root, "kickoff")
    inbox = root / "validator/inbox.jsonl"
    # A lane's prompt, as the Orchestrator's dispatcher printed it, under a seat still at work.
    working = ("while :; do clear; printf 'Requesting permission for:\\n   sleep 300\\n"
               "  ctrl+g edit/expand command\\n'; date +%s%N; sleep 0.2; done")
    runner = None
    try:
        run_lifecycle._tmux(doc, "new-session", "-d", "-s", "echoed", "-n", "orchestrator",
                            working).check_returncode()
        runner = threading.Thread(target=run_lifecycle.watch, args=(root,),
                                  kwargs={"interval": 1.0}, daemon=True)
        runner.start()
        time.sleep(5)
        assert runner.is_alive() and not inbox.exists()
    finally:
        run_lifecycle._tmux(doc, "kill-session", "-t", "=echoed")
        if runner:
            runner.join(timeout=3)


def test_pr_body_edit_keeps_explicit_checks(tmp_path):
    run_lifecycle.track(tmp_path, URL, HEAD, ("CI/required", "CI/slow"))
    run_lifecycle.track(tmp_path, URL, "b" * 40, preserve_checks=True)
    assert json.loads((tmp_path / run_lifecycle.TRACK).read_text()) == {
        "url": URL, "head": "b" * 40, "expected_checks": ["CI/required", "CI/slow"],
    }
    run_lifecycle.track(tmp_path, URL, HEAD, ("CI/replacement",), preserve_checks=True)
    assert json.loads((tmp_path / run_lifecycle.TRACK).read_text())["expected_checks"] == [
        "CI/replacement",
    ]


@pytest.mark.parametrize("terminal, kickoff, reopens", [
    ({"reason": "validator-exited", "outcome": "incomplete", "teardown": "stopped"}, False, True),
    ({"reason": "validator-exited", "outcome": "incomplete", "teardown": "stopped"}, True, False),
    ({"reason": "validator-closed", "outcome": "incomplete", "teardown": "stopped"}, True, False),
    ({"reason": "validator-exited", "outcome": "incomplete", "teardown": "pending"}, False, False),
    ({"reason": "required-checks-green", "outcome": "ci-green", "teardown": "stopped"},
     False, False),
])
def test_resume_reopens_only_a_native_validator_exit(tmp_path, monkeypatch, terminal, kickoff,
                                                     reopens):
    from harness import seat_supervisor

    runs = tmp_path / "runs"
    root = runs / "r1"
    root.mkdir(parents=True)
    record = {**terminal, "observed_at": "2026-12-04T20:39:21.880639+00:00",
              "evidence": {}, "owned": []}
    monkeypatch.setattr(seat_supervisor, "kickoff_validator", lambda _root: kickoff)
    started = []
    # reopened= is part of the start call. This stand-in only records that start ran.
    monkeypatch.setattr(
        run_record, "_start_locked",
        lambda runs_dir, run, *_, **_extra: started.append(run))
    for _ in range(2 if reopens else 1):  # a second crash and resume keeps both records
        (root / run_lifecycle.TERMINAL).write_text(json.dumps(record))
        if reopens:
            run_record.start(runs, "r1")
            assert not (root / run_lifecycle.TERMINAL).exists()
        else:
            with pytest.raises(ValueError, match="retiring or stopped"):
                run_record.start(runs, "r1")
            assert json.loads((root / run_lifecycle.TERMINAL).read_text()) == record
    kept = sorted(root.glob("lifecycle-terminal.reopened-*.json"))
    assert started == (["r1", "r1"] if reopens else [])
    assert [json.loads(path.read_text()) for path in kept] == ([record, record] if reopens else [])
