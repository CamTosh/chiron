"""Terminal outcome and process scope through real, disposable tmux sessions."""
from __future__ import annotations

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
    "explicit", "explicit-missing", "explicit-duplicate",
])
def test_green_requires_exact_open_head_and_required_checks(tmp_path, monkeypatch, fixture):
    run_lifecycle.track(tmp_path, URL, HEAD, ("Verify/CI", "Verify/integration")
                        if fixture.startswith("explicit") else ())
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    gh = bin_dir / "gh"
    view = {
        "headRefOid": "b" * 40 if fixture == "stale" else HEAD,
        "state": "OPEN", "isDraft": False,
        "mergeStateStatus": ("BLOCKED" if fixture == "blocked" or fixture.startswith("explicit")
                             else "CLEAN"),
    }
    checks = [] if fixture == "empty" else [
        {"name": "CI", "workflow": "Verify",
         "state": "PENDING" if fixture == "pending" else "SUCCESS"},
    ]
    if fixture in {"explicit", "explicit-duplicate"}:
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
    assert bool(run_lifecycle.green(tmp_path)) == (fixture in {"green", "explicit"})


@pytest.mark.parametrize("trigger", ["exit", "green"])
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
        gh.write_text(
            "#!/bin/sh\n"
            + f"[ -f {shlex.quote(str(green_ready))} ] || exit 1\n"
            + f'if [ "$2" = view ]; then echo \'{{"headRefOid":"{HEAD}",'
            + '"isDraft":false,"mergeStateStatus":"CLEAN","state":"OPEN"}\'; '
            + 'else echo \'[{"name":"verify","state":"SUCCESS"}]\'; fi\n'
        )
        gh.chmod(0o700)
        monkeypatch.setenv("PATH", str(bin_dir) + os.pathsep + os.environ["PATH"])
        run_lifecycle.track(first, URL, HEAD)
        monitor = watcher()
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
        assert report["outcome"] == ("ci-green" if trigger == "green" else "incomplete")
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
