"""Retire one run after Validator exit or exact-head required GitHub checks."""
from __future__ import annotations

import datetime as dt
import functools
import hashlib
import importlib
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
from contextlib import suppress
from pathlib import Path
from typing import Any

from factory_runtime.storage import run_storage_lock

lane_watchdog = importlib.import_module("harness.lane_watchdog")
run_record = importlib.import_module("harness.run_record")

TERMINAL = "lifecycle-terminal.json"
TRACK = "lifecycle-pr.json"
VALIDATOR_MODE = "validator-mode.json"
PR_URL = re.compile(r"https://github\.com/[^/]+/[^/]+/pull/[1-9][0-9]*")
SHA = re.compile(r"[0-9a-f]{40}")
REVIEW_VERDICTS = {"on_track", "redirect", "repair"}


def store(path: Path, data: dict[str, Any]) -> None:
    """Publish complete observations before consumers act on them."""
    fd, temp = tempfile.mkstemp(prefix=".lifecycle-", dir=path.parent)
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(data, f, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp, path)
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        Path(temp).unlink(missing_ok=True)


def refuse_terminal(root: Path) -> None:
    if os.path.lexists(root / TERMINAL):
        raise ValueError("this run is retiring or stopped; create a new run")


def reopen_incomplete(root: Path) -> bool:
    """Let a resume restart a run stopped only because its own Validator seat exited early.

    A crashed or killed native Validator must not strand the run's work: once teardown is
    verified, the stop record moves aside (kept as evidence) and the run starts again. Every
    other stop stays final: CI green, a deliberate close, a kickoff Validator (its conversation
    holds custody, which a new start cannot rebind) or a teardown still pending.
    Call under the lifecycle lock.
    """
    path = root / TERMINAL
    if not os.path.lexists(path):
        return False
    terminal = run_record.read_json(path)
    supervisor = importlib.import_module("harness.seat_supervisor")
    if (terminal.get("outcome") != "incomplete" or terminal.get("reason") != "validator-exited"
            or terminal.get("teardown") != "stopped" or supervisor.kickoff_validator(root)):
        refuse_terminal(root)
    stamp = re.sub(r"[^0-9A-Za-z]", "", str(terminal.get("observed_at", ""))) or "unknown"
    for attempt in range(1000):
        kept = root / f"lifecycle-terminal.reopened-{stamp}{f'-{attempt}' if attempt else ''}.json"
        try:
            os.link(path, kept)  # never overwrites an earlier reopened record
        except FileExistsError:
            continue
        path.unlink()
        return True
    raise ValueError("too many reopened lifecycle records for this run")


def record_validator_mode(root: Path, agent: str) -> None:
    """Pin startup selection under the lifecycle lock without changing task provenance."""
    path = root / VALIDATOR_MODE
    recorded = {"agent": agent}
    if os.path.lexists(path):
        if run_record.read_json(path) != recorded:
            raise ValueError("Validator selection differs from the retained run; create a new run")
    else:
        store(path, recorded)


def validate_check_names(checks: tuple[str, ...]) -> None:
    if any(not re.fullmatch(r"[^/\r\n]*/[^\r\n]+", name) for name in checks):
        raise ValueError("tracked check names must use workflow/check (or /check for a status)")


def track(
    root: Path, url: str, head: str, checks: tuple[str, ...] = (), *,
    preserve_checks: bool = False,
) -> None:
    if not PR_URL.fullmatch(url) or not SHA.fullmatch(head):
        raise ValueError("cannot track a PR without an exact GitHub URL and full candidate SHA")
    validate_check_names(checks)
    with run_storage_lock(root, lifecycle=True):
        refuse_terminal(root)
        if preserve_checks and not checks and (root / TRACK).is_file():
            prior = run_record.read_json(root / TRACK)
            if prior.get("url") == url:
                checks = tuple(prior["expected_checks"])
                validate_check_names(checks)
        store(root / TRACK, {"url": url, "head": head, "expected_checks": sorted(set(checks))})


def green(root: Path) -> dict[str, Any] | None:
    """Use a complete check set on the exact candidate; a merge alone proves nothing."""
    try:
        candidate = run_record.read_json(root / TRACK)
        url, head = candidate["url"], candidate["head"]
        expected = candidate.get("expected_checks", [])
        if not PR_URL.fullmatch(url) or not SHA.fullmatch(head):
            return None
        response = run_record.github_command([
            "pr", "view", url, "--json", "headRefOid,isDraft,mergeStateStatus,state",
        ], timeout=5)
        response.check_returncode()
        pr = json.loads(response.stdout)
        # GitHub can show one successful observed check while a configured check
        # has never appeared. CLEAN is the additional authoritative no-missing-check
        # signal. If a review or other rule keeps it blocked, stay conservative.
        # A completed merge can beat the next poll. An explicit complete set
        # remains authoritative after merge; CLEAN is not available historically.
        def matches(snapshot: dict[str, Any]) -> bool:
            if snapshot.get("headRefOid") != head or snapshot.get("isDraft") is not False:
                return False
            if expected:
                return snapshot.get("state") in ("OPEN", "MERGED")
            return (snapshot.get("state") == "OPEN"
                    and snapshot.get("mergeStateStatus") == "CLEAN")

        if not matches(pr):
            return None
        result = run_record.github_command([
            "pr", "checks", url, *([] if expected else ["--required"]),
            "--json", "name,state,workflow",
        ], timeout=5)
        if expected:
            # gh reports failure/pending if any observed check is so, even an optional one.
            if result.returncode not in {0, 1, 8} or result.stderr:
                return None
        else:
            result.check_returncode()
        checks = json.loads(result.stdout)
        if expected and isinstance(checks, list):
            selected: dict[str, list[dict[str, Any]]] = {name: [] for name in expected}
            for check in checks:
                if not isinstance(check, dict):
                    return None
                name = f"{check.get('workflow') or ''}/{check.get('name')}"
                if name in selected:
                    selected[name].append(check)
            if any(len(rows) != 1 for rows in selected.values()):
                return None
            checks = [row for rows in selected.values() for row in rows]
        if not isinstance(checks, list) or not checks or any(
            not isinstance(check, dict) or not check.get("name") or check.get("state") != "SUCCESS"
            for check in checks
        ):
            return None
        again = run_record.github_command([
            "pr", "view", url, "--json", "headRefOid,isDraft,mergeStateStatus,state",
        ], timeout=5)
        again.check_returncode()
        current = json.loads(again.stdout)
        if not matches(current):
            return None
        return {"pr": candidate, "checks": checks}
    except (OSError, AttributeError, KeyError, TypeError, ValueError, subprocess.SubprocessError):
        return None


def _alive(identity: dict[str, Any], table: dict[int, dict[str, Any]]) -> bool:
    row = table.get(identity["pid"])
    return bool(row and row["started"] == identity["started"] and not row["state"].startswith("Z"))


def _validator(root: Path) -> dict[str, Any] | None:
    """Only a successfully bound native Validator can supply the exit trigger."""
    try:
        record = run_record.read_json(root / "validator-process.json")
        identity = record["worker"]
        if (record.get("schema") == "factory-worker-process/1"
                and record.get("slot") == "validator"
                and isinstance(identity, dict) and type(identity.get("pid")) is int
                and identity["pid"] > 1 and isinstance(identity.get("started"), str)
                and identity["started"]):
            return identity
    except (OSError, KeyError, ValueError):
        pass
    return None


def _tmux(doc: dict[str, Any], *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [*run_record.tmux_command(doc), *args], text=True, capture_output=True, timeout=8,
        env={**os.environ, "TMUX_TMPDIR": doc["tmux_tmpdir"]},
    )


def _owned(root: Path, doc: dict[str, Any],
           table: dict[int, dict[str, Any]]) -> list[dict[str, Any]]:
    sessions = _tmux(doc, "list-sessions", "-F", "#{session_name} #{pid}")
    if sessions.returncode:
        if "no server running" in sessions.stderr or "No such file" in sessions.stderr:
            pids: list[int] = []
        else:
            raise ValueError("run socket cannot be observed")
    else:
        rows = sessions.stdout.splitlines()
        if len(rows) != 1:
            raise ValueError("run socket does not contain exactly its own session")
        name, _, server = rows[0].partition(" ")
        if name != root.name or not server.isdigit() or int(server) not in table:
            raise ValueError("run server identity cannot be established")
        server_id = int(server)
        panes = _tmux(doc, "list-panes", "-s", "-t", f"={root.name}", "-F",
                      "#{pane_dead} #{pane_pid}")
        panes.check_returncode()
        pids = []
        for line in panes.stdout.splitlines():
            dead, _, pid = line.strip().partition(" ")
            if dead == "1":
                continue  # remain-on-exit keeps the pane but may omit its PID.
            if dead != "0" or not pid.isdigit():
                raise ValueError("run pane identity cannot be established")
            pids.append(int(pid))
        if any(pid not in table for pid in pids):
            raise ValueError("run pane changed during observation")
        # Capture pipe-pane helpers owned directly by the private server as well as
        # the pane trees, but leave the server itself to exact-session teardown.
        pids.extend(pid for pid, row in table.items() if row["ppid"] == server_id)
    identities = [{"pid": pid, "started": table[pid]["started"]} for pid in pids]
    return lane_watchdog.process_tree(table, identities)


def _retire(root: Path, doc: dict[str, Any], terminal: dict[str, Any]) -> None:
    owned = terminal.get("owned", [])
    telemetry = importlib.import_module("harness.telemetry")
    for signum, grace in ((signal.SIGTERM, 12.0), (signal.SIGKILL, 3.0)):
        for identity in reversed(owned):
            lane_watchdog.signal_identity(
                identity, signum, send=functools.partial(telemetry.send_teardown_signal,
                                                        root, identity))
        deadline = time.monotonic() + grace
        while True:
            table = lane_watchdog.process_snapshot()
            if table is None:
                raise ValueError("run process state cannot be verified")
            new = _owned(root, doc, table)
            merged = lane_watchdog.process_tree(table, [*owned, *new])
            if merged != owned:
                owned = merged
                terminal = {**terminal, "owned": owned}
                store(root / TERMINAL, terminal)
            if not any(_alive(p, table) for p in owned) or time.monotonic() >= deadline:
                break
            time.sleep(0.2)
        if not any(_alive(p, table) for p in owned):
            break
    session = _tmux(doc, "has-session", "-t", f"={root.name}")
    if session.returncode == 0:
        _tmux(doc, "kill-session", "-t", f"={root.name}").check_returncode()
    table = lane_watchdog.process_snapshot()
    if table is None or any(_alive(p, table) for p in [*owned, *_owned(root, doc, table)]):
        raise ValueError("run process exit not verified")
    store(root / TERMINAL, {**terminal, "teardown": "stopped"})


def _validator_terminal(
    root: Path, kickoff: bool, native: dict[str, Any] | None,
    table: dict[int, dict[str, Any]],
) -> tuple[str, dict[str, Any]] | None:
    """Call under lifecycle custody so a handoff cannot race a terminal decision."""
    if not kickoff:
        return ("validator-exited", {"validator": native}) if (
            native is not None and not _alive(native, table)
        ) else None
    inbox = importlib.import_module("harness.inbox_wake")
    if inbox.stopped(root):
        return "validator-closed", {"source": "inbox-wake/stop.json"}
    # Some kickoff conversations are remote or desktop-hosted, with no safe host
    # binding. They use explicit close. Never infer custody from a parent shell.
    supervisor = importlib.import_module("harness.seat_supervisor")
    seats = supervisor.Seats(root.name)
    seats.configure(root)
    try:
        external = seats.external(require_live=False)
        if _alive(external, table) or supervisor.validator_handoff_pending(root, external):
            return None
    except supervisor.SupervisorError:
        return None
    return "validator-exited", {"validator": external}


def _orchestrator_watch(root: Path, doc: dict[str, Any], state: dict[str, Any]) -> None:
    """Tell the Validator when the Orchestrator seat ends or waits at its agent's own dialog.

    Lanes have their own watcher; nothing else reads the Orchestrator's window or its exits
    journal, so a kickoff Validator (outside the run) never heard of either. Only while the
    run's session is live and the Validator has not stopped its inbox: an Antigravity
    Orchestrator leaves by design once it has. Each exit row and each dialog is told once; a
    dialog only once the whole window has stayed the same on two checks in a row."""
    if importlib.import_module("harness.inbox_wake").stopped(root):
        return
    run = root.name
    restart = f"`factory resume {run} --runs {root.parent} --seat orchestrator`"
    exits = root / "orchestrator-exits.jsonl"
    try:
        size = exits.stat().st_size
    except OSError:
        size = 0
    if size > state["exits"]:
        with exits.open("rb") as stream:
            stream.seek(state["exits"])
            fresh = stream.read(size - state["exits"])
        codes = []
        for line in fresh.splitlines():
            try:
                codes.append(json.loads(line).get("rc"))
            except (ValueError, AttributeError):
                pass
        rc = f" (exit {codes[-1]})" if codes else ""
        _tell(root, doc, (
            f"FACTORY_SEAT_EXITED (from host): run {run}'s Orchestrator ended{rc} before the "
            "run finished, so nothing oversees the lanes, which keep working. Start it again "
            f"in the run's session with {restart}; it rereads its inbox and the run's records."))
        state["exits"] = size  # only once told: a failed write is retried at the next check
    target = f"={run}:=orchestrator"
    shown = _tmux(doc, "capture-pane", "-pJ", "-t", target, "-S", "-60")
    if shown.returncode != 0:
        return  # an unreadable pane decides nothing
    width = _tmux(doc, "display-message", "-p", "-t", target, "#{pane_width}").stdout.strip()
    dialog = lane_watchdog.LaneWatch._dialog(
        shown.stdout, int(width) if width.isdigit() else None) or {}
    kinds = [kind for kind in dialog.get("kinds", [])
             if kind in (*lane_watchdog.HELD_DIALOGS, "usage_limit")]
    # A held dialog freezes the whole window; a seat at work changes it (a spinner, a timer),
    # so lane text its dispatcher printed is never read as its own dialog.
    screen = hashlib.sha256(shown.stdout.encode()).hexdigest()
    key = f"{dialog.get('digest')}:{screen}" if kinds else None
    seen, state["dialog_seen"] = state.get("dialog_seen"), key
    if key is None:
        state["dialog_told"] = None
    elif seen == key and state.get("dialog_told") != dialog.get("digest"):
        what = ("has reached its provider's usage limit and does nothing until it resets"
                if kinds == ["usage_limit"] else
                f"is stopped at its agent's own dialog ({', '.join(kinds)}) and does nothing "
                "until it is answered; nothing in the harness answers it")
        _tell(root, doc, (
            f"FACTORY_SEAT_DIALOG (from host): run {run}'s Orchestrator {what}. Tell the human "
            "in their conversation that the Orchestrator waits in its window (`factory attach "
            f"{run} --runs {root.parent}`, window orchestrator), and what it asks if you know. "
            "If they would rather not answer it, its window can be closed and the seat started "
            f"again with {restart}."))
        state["dialog_told"] = dialog.get("digest")


def _tell(root: Path, doc: dict[str, Any], text: str) -> None:
    # Bounded like the lane watchdog's notices: a held inbox lock never stalls this watcher.
    run_record.message(root, "validator", "host", text, log=doc.get("log") or os.devnull,
                       wait_s=run_record.SUPERVISOR_WAIT_S)


def _review_journal(root: Path) -> list[dict[str, Any]] | None:
    dialogue = importlib.import_module("harness.lane_dialogue")
    directory = root / "dialogue"
    if root.is_symlink() or directory.is_symlink():
        return None
    try:
        # A concurrent partial append can leave this optional snapshot unavailable.
        return dialogue._read(directory / "journal.jsonl")
    except (OSError, ValueError, dialogue.LaneDialogueError):
        return None


def review_cursor(root: Path) -> int | None:
    """Snapshot the append-only journal before this run life starts delivering reviews."""
    rows = _review_journal(root)
    return len(rows) if rows is not None else None


def _delivered_reviews(root: Path, after: int | None) -> list[tuple[str, str]]:
    if after is None:
        return []
    rows = _review_journal(root) or []
    planned = {row["message_id"]: row for row in rows
               if row.get("record_type") == "message-planned"
               and row.get("message_kind") == "progress-review"
               and isinstance(row.get("message_id"), str)}
    verdicts = []
    for delivery in rows[after:]:
        message_id = delivery.get("message_id")
        if (delivery.get("record_type") == "message-delivered" and isinstance(message_id, str)
                and (row := planned.pop(message_id, None)) is not None):
            found = re.search(r"(?m)^FACTORY_REVIEW verdict=(\S+)", str(row.get("text")))
            verdict = found.group(1).lower() if found else "unknown"
            verdicts.append((str(row.get("lane")).split(".")[0].split("-")[0],
                             verdict if verdict in REVIEW_VERDICTS else "unknown"))
    return verdicts


def _report(root: Path, terminal: dict[str, Any], *, failure: dict[str, str] | None = None) -> None:
    """Record a terminal outcome once, whether startup or the watcher ended the run."""
    telemetry = importlib.import_module("harness.telemetry")
    if not telemetry.enabled(root):
        return
    outcome, reason = str(terminal.get("outcome")), str(terminal.get("reason"))
    if reason in {"validator-exited", "validator-closed"}:
        inbox = importlib.import_module("harness.inbox_wake")
        started = telemetry.run_started_ns(root)
        with suppress(OSError, ValueError):
            if started is not None and inbox.stopped(root, since_ns=started):
                outcome, reason = "success", "validator-closed"
    attributes: dict[str, Any] = {"factory.run.outcome": outcome, "factory.run.reason": reason}
    # A Validator that closes its inbox finished the task; one that exited left it unfinished.
    if reason == "validator-exited":
        failure = {"factory.error.category": "agent", "factory.error.type": reason}
        attributes["factory.error.retryable"] = True
    if failure:
        attributes.update(failure)
    # Each Validator review sent to a lane is one review round trip.
    verdicts = _delivered_reviews(root, telemetry.run_review_cursor(root))
    attributes["factory.run.review_rounds"] = len(verdicts)
    seconds = telemetry.end_run(root, "ERROR" if failure else "OK", attributes)
    if seconds is not None:
        labels = {"factory.run.outcome": outcome}
        telemetry.count("factory.runs", attributes={"factory.run.event": "ended", **labels})
        telemetry.observe("factory.run.duration", seconds, labels)
        telemetry.observe_count("factory.run.review_rounds", len(verdicts), labels)
        for lane, verdict in verdicts:
            telemetry.count("factory.reviews", attributes={
                "factory.agent.role": lane, "factory.review.verdict": verdict})
        if failure:
            telemetry.count("factory.errors", attributes=failure)


def watch(root: Path, *, interval: float = 5.0, ci_interval: float = 60.0) -> None:
    root, doc = run_record.load(root.parent, root.name)
    # Read the startup binding once. A replaced/reused process never becomes this Validator.
    validator = _validator(root)
    supervisor = importlib.import_module("harness.seat_supervisor")
    kickoff = supervisor.kickoff_validator(root)
    observed: list[dict[str, Any]] = []
    seen = told = False
    try:
        orchestrator = {"exits": (root / "orchestrator-exits.jsonl").stat().st_size}
    except OSError:
        orchestrator = {"exits": 0}
    next_ci = next_beat = 0.0
    telemetry = importlib.import_module("harness.telemetry")
    while True:
        try:
            if time.monotonic() >= next_beat:
                telemetry.heartbeat(root)
                next_beat = time.monotonic() + 60
            if (root / TERMINAL).exists():
                with run_storage_lock(root, lifecycle=True):
                    terminal = run_record.read_json(root / TERMINAL)
                    if terminal["teardown"] != "stopped":
                        _retire(root, doc, terminal)
                    _report(root, terminal)
                    return
            # The run's tmux session going away while the run is unfinished stops every seat
            # and lane at once, and nothing writes to any inbox (some processes may outlive it).
            # A kickoff Validator lives outside the run and would never hear of it: tell it once.
            session = _tmux(doc, "has-session", "-t", f"={root.name}")
            if session.returncode == 0:
                seen = True
                try:
                    _orchestrator_watch(root, doc, orchestrator)
                except (OSError, ValueError, subprocess.SubprocessError) as error:
                    # Retried at the next check; never in the way of retiring the run below.
                    print(f"lifecycle: orchestrator notice not written: {error}",
                          file=sys.stderr, flush=True)
            elif seen and not told and any(sign in session.stderr for sign in (
                    "no server running", "can't find session", "error connecting")):
                told = True
                run_record.message(root, "validator", "host", (
                    f"FACTORY_RUN_STOPPED (from host): run {root.name}'s tmux session is gone "
                    "before the run finished, so no lane or Orchestrator is working on it. "
                    f"Restart it with `factory resume {root.name}`."),
                    log=doc.get("log") or os.devnull)
            table = lane_watchdog.process_snapshot()
            if table is not None:
                current = _owned(root, doc, table)
                if not current and not observed and validator is None:
                    return
                observed = lane_watchdog.process_tree(
                    table, [p for p in observed if _alive(p, table)] + current,
                )
                with run_storage_lock(root, lifecycle=True):
                    finishing = _validator_terminal(root, kickoff, validator, table)
                ci_evidence = None
                if finishing is None and time.monotonic() >= next_ci and (root / TRACK).is_file():
                    ci_evidence = green(root)
                    next_ci = time.monotonic() + ci_interval
                if finishing is not None or ci_evidence is not None:
                    with run_storage_lock(root, lifecycle=True):
                        if os.path.lexists(root / TERMINAL):
                            continue
                        table = lane_watchdog.process_snapshot()
                        if table is None:
                            continue
                        finishing = _validator_terminal(root, kickoff, validator, table)
                        if finishing is not None:
                            reason, evidence = finishing
                            outcome = "incomplete"
                        elif ci_evidence is not None and (
                            run_record.read_json(root / TRACK) == ci_evidence["pr"]
                        ):
                            reason, evidence = "required-checks-green", ci_evidence
                            outcome = "ci-green"
                        else:
                            continue
                        terminal = {
                            "reason": reason, "observed_at": dt.datetime.now(dt.UTC).isoformat(),
                            "outcome": outcome,
                            "evidence": evidence, "owned": lane_watchdog.process_tree(
                                table, [*observed, *_owned(root, doc, table)],
                            ),
                            "teardown": "pending",
                        }
                        store(root / TERMINAL, terminal)
                        _retire(root, doc, terminal)
                        _report(root, terminal)
                        return
        except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
            # Status stays pending. An observation failure never turns into success.
            if not (root / "harness.json").is_file():
                return  # Its full archive/removal completed before this watcher.
            print(f"lifecycle: {type(error).__name__}: {error}", file=sys.stderr, flush=True)
        time.sleep(interval)


if __name__ == "__main__":
    watch(Path(sys.argv[1]))
