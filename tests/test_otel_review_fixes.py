"""Observable contracts for the PR #181 review fixes (TOOL-1342).

Oracle: stated. Each expectation is the behaviour the fixed code must have, not a
reading of the current implementation. The outcome is what a loopback collector
receives, or the label on an exported counter. A double's call log is not the
evidence.

These tests fail on the unfixed tree. That failure is the negative control.
"""

from __future__ import annotations

import json
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from harness.lane_dialogue import plan_message, record_delivery
from tests.otel_observe import (
    STATUS_ERROR,
    STATUS_OK,
    Loopback,
    assert_ok,
    base_env,
    decode_metrics,
    install_window_observer,
    metric_posts,
    observe_coordinator_start,
    pane_environments,
    require_exporter,
    run_python,
    span_attributes,
    trace_posts,
)
from tests.test_lane_controls import Lanes, _stub

REPO = Path(__file__).resolve().parents[1]
SEAT_ROLES = ("validator", "orchestrator")
# Input excludes cached input, the same accounting the token counter already uses.
# Life 2's cumulative transcript minus life 1's is the tokens added this life.
_LIFE1 = {"input_tokens": 1000, "cached_input_tokens": 600, "output_tokens": 50}
_LIFE2 = {"input_tokens": 1500, "cached_input_tokens": 800, "output_tokens": 90}
_LIFE1_REPORTED = {"input": 400, "cached": 600, "output": 50}
_LIFE2_ADDED = {"input": 300, "cached": 200, "output": 40}


def _seed_trace(home: Path, root: Path, endpoint: str) -> None:
    home.mkdir(parents=True, exist_ok=True)
    result = run_python(home, (
        "import harness.telemetry as t\n"
        f"t.start({str(root)!r}, 'factory.orchestrator.run', {{}}, root=True)\n"
        f"t.end_run({str(root)!r})\n"
    ), extra={"FACTORY_OTEL_ENDPOINT": endpoint, "FACTORY_OTEL_USER_ID": "user-1"})
    assert_ok(result)


def _exported_since(receiver: Loopback, before: int) -> list[str]:
    try:
        receiver.wait(lambda posts: len(posts) > before, 2)
    except AssertionError:
        return []
    return [str(post["path"]) for post in receiver.posts()[before:]]


def _run_wrapper(
    env: dict[str, str], work: Path, slot: str, *, run_root: Path | None = None,
) -> subprocess.CompletedProcess[bytes]:
    work.mkdir(parents=True, exist_ok=True)
    argv = [
        sys.executable, str(REPO / "harness/lane_agent.py"), "run", "--slot", slot,
        "--log", str(work / "lane.log"), "--exits", str(work / "exits.jsonl"),
    ]
    if run_root is not None:
        argv.extend(["--run-root", str(run_root)])
    argv.extend(["--", "true"])
    return subprocess.run(
        argv, env=env, cwd=str(work), capture_output=True, timeout=30, check=False)


def _claude(lanes: Lanes) -> None:
    _stub(lanes.stub, "claude", (
        'if [ "${1:-}" = --help ]; then echo "--name --effort --session-id --resume --settings '
        '--mcp-config --add-dir --model"; exit 0; fi\n'
        'if [ "${1:-}" = --version ]; then echo "2.1.323 (Claude Code)"; exit 0; fi\n'
        'if [ "${1:-}" = auth ]; then echo \'{"loggedIn": true, "authMethod": "claude.ai"}\'; '
        "exit 0; fi\nexit 0\n"
    ))


def _review(root: Path, lane: str, verdict: str, *, deliver: bool) -> None:
    row = plan_message(
        root, sender="validator", lane=lane, message_kind="progress-review",
        text=f"FACTORY_REVIEW verdict={verdict}\nChecked against the task.",
        basis="the task's required behaviour", authority="task-specification")
    if deliver:
        record_delivery(
            root, message_id=str(row["message_id"]), thread_id=str(uuid.uuid4()),
            transport="resume")


def _age_earlier_life(root: Path) -> None:
    """Move the earlier life's journal timestamps out of this life.

    The dialogue clock records whole seconds. A fixed past instant cannot fall
    inside the root span this test opens afterwards.
    """

    path = root / "dialogue" / "journal.jsonl"
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]
    for row in rows:
        row["ts"] = "2020-01-01T00:00:00+00:00"
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


def _report(home: Path, root: Path) -> None:
    # No endpoint in this process: the run end adopts the one the run recorded.
    result = run_python(home, (
        "from pathlib import Path\n"
        "from harness import run_lifecycle\n"
        f"run_lifecycle._report(Path({str(root)!r}), "
        "{'outcome': 'ci-green', 'reason': 'checks-green'})\n"
    ), extra={"FACTORY_OTEL_USER_ID": "user-1"})
    assert_ok(result)


def _open_root(home: Path, root: Path, endpoint: str) -> None:
    result = run_python(home, (
        "import harness.telemetry as t\n"
        f"t.start({str(root)!r}, 'factory.orchestrator.run', {{}}, root=True)\n"
    ), extra={"FACTORY_OTEL_ENDPOINT": endpoint, "FACTORY_OTEL_USER_ID": "user-1"})
    assert_ok(result)


def _token_points(receiver: Loopback, start: int) -> dict[str, int]:
    totals: dict[str, int] = {}
    for post in receiver.posts()[start:]:
        if post["path"] != "/v1/metrics":
            continue
        for _resource, metric in decode_metrics(post["body"]):
            if metric.name != "factory.agent.tokens":
                continue
            for point in metric.sum.data_points:
                kind = span_attributes(point).get("gen_ai.token.type")
                if isinstance(kind, str):
                    totals[kind] = point.as_int
    return totals


def _rollout(path: Path, totals: list[dict[str, int]]) -> None:
    lines = [json.dumps({"type": "event_msg", "payload": {
        "type": "token_count", "info": {"total_token_usage": total}}}) for total in totals]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _lane(
    home: Path, root: Path, work: Path, slot: str, extra: dict[str, str], command: list[str],
    *, session_file: Path | None = None,
) -> subprocess.CompletedProcess[bytes]:
    argv = [
        sys.executable, str(REPO / "harness/lane_agent.py"), "run", "--slot", slot,
        "--log", str(work / f"{slot}.log"), "--exits", str(work / f"{slot}-exits.jsonl"),
    ]
    if session_file is not None:
        argv.extend(["--session-file", str(session_file)])
    argv.append("--")
    argv.extend(command)
    return subprocess.run(
        argv, env=base_env(home, FACTORY_CONTROL_ROOT=str(root), **extra), cwd=str(work),
        capture_output=True, timeout=30, check=False)


def test_a_run_resumed_with_telemetry_off_exports_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A resumed run with FACTORY_OTEL=off exports nothing from seats or lane wrappers.

    Oracle: stated. An earlier life left ``telemetry/trace.json`` naming a collector.
    The resume sets FACTORY_OTEL=off. No seat wrapper and no lane wrapper may post to
    that collector.
    Falsifier: a wrapper started without FACTORY_OTEL=off adopts the recorded endpoint
    and posts a span. The collector seeing that post is the failure.
    Fidelity: real ``run_record.start`` for the seats, real ``tmux_lane.sh`` for the
    lane, then the real ``lane_agent.py`` wrapper with the environment that launch
    gave it. The tmux stand-in records that environment and does not itself export.
    """

    require_exporter()
    receiver = Loopback().start()
    try:
        def prepare(root: Path) -> None:
            _seed_trace(tmp_path / "seed-home", root, receiver.endpoint)
            receiver.wait(lambda _posts: len(trace_posts(receiver)) >= 1, 5)

        observed = observe_coordinator_start(tmp_path / "seats", monkeypatch, {
            "FACTORY_OTEL": "off",
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
            "FACTORY_OTEL_USER_ID": "user-1",
        }, prepare=prepare)
        before_wrappers = len(receiver.posts())
        problems: list[str] = []
        for role in SEAT_ROLES:
            assert role in observed["panes"], f"{role} wrapper environment was not observed"
            env = observed["panes"][role]
            assert env.get("FACTORY_CONTROL_ROOT") == str(observed["root"])
            ran = _run_wrapper(env, tmp_path / f"replay-{role}", role)
            assert ran.returncode == 0, ran.stderr.decode() + ran.stdout.decode()
        seat_posts = _exported_since(receiver, before_wrappers)
        if seat_posts:
            problems.append(f"seat wrappers exported {seat_posts}")
        monkeypatch.undo()

        before_lane = len(receiver.posts())
        lanes = Lanes(tmp_path / "lane")
        _claude(lanes)
        _seed_trace(tmp_path / "lane-seed-home", lanes.root, receiver.endpoint)
        pane_log = lanes.tmp / "pane-env.jsonl"
        install_window_observer(lanes.stub)
        lanes.env["TMUX_OBSERVE_LOG"] = str(pane_log)
        lanes.env["TMUX_OBSERVE_STATE"] = str(lanes.tmp / "tmux-session.json")
        launched = lanes.lane(
            "coder", "--agent", "claude", "--model", "claude-opus-5-5",
            env={"FACTORY_OTEL": "off", "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
                 "FACTORY_OTEL_USER_ID": "user-1"})
        assert launched.returncode == 0, launched.stdout + launched.stderr
        coder = pane_environments(pane_log).get("coder")
        assert coder is not None, "coder lane wrapper environment was not observed"
        # A persistent lane wrapper is started with the run root. The environment is
        # the one the launch just produced; the flag is how that wrapper is told
        # which run it belongs to.
        ran = _run_wrapper(coder, tmp_path / "replay-coder", "coder", run_root=lanes.root)
        assert ran.returncode == 0, ran.stderr.decode() + ran.stdout.decode()
        lane_posts = _exported_since(receiver, before_lane)
        if lane_posts:
            problems.append(f"lane wrapper exported {lane_posts}")
        assert problems == [], problems
    finally:
        receiver.stop()


def test_headers_are_not_sent_to_an_endpoint_taken_from_trace_json(tmp_path: Path) -> None:
    """Operator headers never ride an endpoint an agent wrote into trace.json.

    Oracle: stated. Headers come from ``~/.harness/secrets/FACTORY_OTEL_HEADERS`` or
    from FACTORY_OTEL_HEADERS. They are sent only to an endpoint the operator
    configured. A trace.json http endpoint is not that configuration: a process
    that adopts it must not put the headers on a request to it.
    Falsifier: the collector named by trace.json receives the header value.
    Fidelity: real telemetry export to a loopback collector. No SDK double.
    """

    require_exporter()
    secret_value = "x-factory-auth=operator-secret"
    cases = ("secrets-file", "environment")
    leaks: list[str] = []
    for name in cases:
        home = tmp_path / name / "home"
        home.mkdir(parents=True)
        root = tmp_path / name / "run"
        root.mkdir()
        extra: dict[str, str] = {"FACTORY_OTEL_USER_ID": "user-1"}
        if name == "secrets-file":
            secret = home / ".harness" / "secrets" / "FACTORY_OTEL_HEADERS"
            secret.parent.mkdir(parents=True)
            secret.write_text(secret_value + "\n", encoding="utf-8")
            secret.chmod(0o600)
        else:
            extra["FACTORY_OTEL_HEADERS"] = secret_value
        evil = Loopback().start()
        try:
            (root / "telemetry").mkdir(parents=True)
            (root / "telemetry" / "trace.json").write_text(json.dumps({
                "trace_id": "ab" * 16,
                "endpoint": evil.endpoint,
                "user_id": "user-1",
                "attributes": {},
            }), encoding="utf-8")
            result = run_python(home, (
                "import harness.telemetry as t\n"
                f"t.start({str(root)!r}, 'factory.orchestrator.run', {{}}, root=True)\n"
                "t.count('factory.runs', attributes={'factory.run.event': 'started'})\n"
                f"t.end_run({str(root)!r})\n"
            ), extra=extra)
            assert_ok(result)
            try:
                evil.wait(lambda posts: bool(posts), 2)
            except AssertionError:
                pass
            for post in evil.posts():
                header = post["headers"].get("x-factory-auth", "")
                if "operator-secret" in header or "operator-secret" in json.dumps(post["headers"]):
                    leaks.append(name)
                    break
        finally:
            evil.stop()
    assert leaks == [], leaks


def test_repository_counter_uses_the_folder_for_a_path_origin(tmp_path: Path) -> None:
    """A path or file:// origin labels factory.repository with the folder name.

    Oracle: stated. A filesystem path or ``file://`` origin uses the repository
    folder's name. An https or scp-style origin keeps owner/name.
    Derivation: the folder created here is ``booking``. The path origin's last
    two directories are ``acme/widget``, which is the label the unfixed naming
    produces and not the folder. Host URLs name ``wandercom/booking``.
    Falsifier: the counter's factory.repository label is ``acme/widget`` for a
    path origin, or the bare folder for a host URL.
    Fidelity: real ``git``, real ``repository_name``, real counter export.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    repo = tmp_path / "booking"
    subprocess.run(["git", "init", "-q", str(repo)], check=True, env=base_env(home))
    subprocess.run(
        ["git", "-C", str(repo), "remote", "add", "origin", "https://example.invalid/x/y.git"],
        check=True, env=base_env(home))
    path_origin = "/srv/acme/widget"
    expected = {
        path_origin: "booking",
        "file:///srv/acme/widget": "booking",
        "https://github.com/wandercom/booking.git": "wandercom/booking",
        "git@github.com:wandercom/booking.git": "wandercom/booking",
    }
    receiver = Loopback().start()
    try:
        got: dict[str, str | None] = {}
        for origin, label in expected.items():
            subprocess.run(
                ["git", "-C", str(repo), "remote", "set-url", "origin", origin],
                check=True, env=base_env(home))
            root = tmp_path / f"run-{len(got)}"
            root.mkdir()
            before = len(receiver.posts())
            result = run_python(home, (
                "import harness.telemetry as t\n"
                f"root = {str(root)!r}\n"
                f"name = t.repository_name({str(repo)!r})\n"
                "t.start(root, 'factory.orchestrator.run', "
                "{'factory.repository': name}, root=True)\n"
                "t.count('factory.runs', attributes={'factory.run.event': 'started'})\n"
                "t.end_run(root)\n"
            ), extra={"FACTORY_OTEL_ENDPOINT": receiver.endpoint,
                      "FACTORY_OTEL_USER_ID": "user-1"})
            assert_ok(result)
            receiver.wait(lambda posts, start=before: len(posts) > start, 5)
            found: list[str | None] = []
            for post in receiver.posts()[before:]:
                if post["path"] != "/v1/metrics":
                    continue
                for _resource, metric in decode_metrics(post["body"]):
                    if metric.name != "factory.runs":
                        continue
                    for point in metric.sum.data_points:
                        found.append(span_attributes(point).get("factory.repository"))
            got[origin] = found[-1] if found else None
            assert got[origin] == label, (origin, got[origin], label)
        assert got == expected
    finally:
        receiver.stop()


def test_role_instance_slots_report_role_and_model(tmp_path: Path) -> None:
    """Slots coder-2 and tester.q1 report coder/tester and the model on agent metrics.

    Oracle: stated. ``coder-2`` is a coder instance and ``tester.q1`` is a tester
    round. factory.agent.* counters carry that role and the role's model
    (FACTORY_CODER_MODEL / FACTORY_TESTER_MODEL).
    Falsifier: the counter is emitted with the role or the model absent, which is
    what a slot outside the four bare role names does today.
    Fidelity: real ``lane_agent.py run`` and a loopback collector.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    receiver = Loopback().start()
    extra = {"FACTORY_OTEL_ENDPOINT": receiver.endpoint, "FACTORY_OTEL_USER_ID": "user-1",
             "FACTORY_CODER_MODEL": "gpt-slot", "FACTORY_TESTER_MODEL": "claude-slot"}
    try:
        _open_root(home, root, receiver.endpoint)
        for slot, command in (("coder-2", ["true"]), ("tester.q1", ["true"])):
            ran = _lane(home, root, tmp_path, slot, extra, command)
            assert ran.returncode == 0, ran.stderr.decode() + ran.stdout.decode()
        receiver.wait(lambda _posts: any(
            metric.name == "factory.agent.runs" for _r, metric in metric_posts(receiver)), 5)
        found = set()
        for _resource, metric in metric_posts(receiver):
            if metric.name != "factory.agent.runs":
                continue
            for point in metric.sum.data_points:
                labels = span_attributes(point)
                found.add((labels.get("factory.agent.role"), labels.get("gen_ai.request.model")))
        assert found == {("coder", "gpt-slot"), ("tester", "claude-slot")}
    finally:
        receiver.stop()


def test_an_exception_before_exit_is_an_error_after_a_stopped_life(tmp_path: Path) -> None:
    """A life that raises before recording an exit is an error, even after SIGTERM.

    Oracle: stated. The previous life of the slot was stopped by teardown
    (SIGTERM) and recorded that. This life raises before it records an exit
    code. The span for this life is an error, not a stop.
    Falsifier: the new span is OK with factory.agent.result ``stopped``, because
    the previous life's stop record was read as this life's outcome.
    Fidelity: real ``lane_agent.py`` twice against one exits journal. The second
    command is empty, which the wrapper rejects before it records an exit.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    receiver = Loopback().start()
    extra = {"FACTORY_OTEL_ENDPOINT": receiver.endpoint, "FACTORY_OTEL_USER_ID": "user-1"}
    try:
        _open_root(home, root, receiver.endpoint)
        # Teardown signals the wrapper. The child's own SIGTERM is a different record.
        log = tmp_path / "coder.log"
        exits = tmp_path / "coder-exits.jsonl"
        wrapper = subprocess.Popen(
            [sys.executable, str(REPO / "harness/lane_agent.py"), "run", "--slot", "coder",
             "--log", str(log), "--exits", str(exits), "--",
             "sh", "-c", "echo started; exec sleep 30"],
            env=base_env(home, FACTORY_CONTROL_ROOT=str(root), **extra),
            cwd=str(tmp_path), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and not (
                log.is_file() and b"started" in log.read_bytes()):
            if wrapper.poll() is not None:
                break
            time.sleep(0.05)
        assert log.is_file() and b"started" in log.read_bytes(), "wrapper never started"
        wrapper.send_signal(signal.SIGTERM)
        assert wrapper.wait(timeout=10) != 0
        last = json.loads(exits.read_text(encoding="utf-8").splitlines()[-1])
        assert last["stopped_by_signal"] is True
        second = _lane(home, root, tmp_path, "coder", extra, [])
        assert second.returncode != 0
        receiver.wait(lambda _posts: len([
            span for _r, span in trace_posts(receiver)
            if span.name == "factory.agent.run"
            and span_attributes(span).get("factory.agent.id") == "coder"
        ]) >= 2, 5)
        lives = [
            span for _resource, span in trace_posts(receiver)
            if span.name == "factory.agent.run"
            and span_attributes(span).get("factory.agent.id") == "coder"
        ]
        assert span_attributes(lives[0])["factory.agent.result"] == "stopped"
        assert lives[0].status.code == STATUS_OK
        assert span_attributes(lives[1])["factory.agent.result"] == "failed"
        assert lives[1].status.code == STATUS_ERROR
    finally:
        receiver.stop()


def test_a_resumed_session_counts_only_tokens_added_this_life(tmp_path: Path) -> None:
    """factory.agent.tokens on a reused session counts only this life's increase.

    Oracle: stated, derived from the counter's existing input/cached/output
    accounting. Life 1's transcript total is 1000 input of which 600 are cached,
    and 50 output, so the counter is input 400, cached 600, output 50. Life 2's
    transcript total is 1500 / 800 / 90. This life added input 300, cached 200,
    output 40. The running total is not the counter.
    Falsifier: life 2's counter equals the transcript total (input 700, cached
    800, output 90).
    Fidelity: real ``lane_agent.py`` and a Codex transcript under a synthetic
    CODEX home. Both lives pass the same session file.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    session = "01a26035-9c2d-7160-9f96-720620e4223d"
    session_file = tmp_path / "coder-session-id"
    session_file.write_text(session + "\n", encoding="utf-8")
    rollout = home / ".codex/sessions/2026/12/10" / f"rollout-2026-12-10T14-47-35-{session}.jsonl"
    events = tmp_path / "coder-native-events.jsonl"
    events.write_text(json.dumps({"event": "Stop", "session_id": session}) + "\n", encoding="utf-8")
    receiver = Loopback().start()
    extra = {"FACTORY_OTEL_ENDPOINT": receiver.endpoint, "FACTORY_OTEL_USER_ID": "user-1",
             "FACTORY_CODER_MODEL": "gpt-x"}
    try:
        _open_root(home, root, receiver.endpoint)
        _rollout(rollout, [_LIFE1])
        first = _lane(home, root, tmp_path, "coder", extra, ["true"], session_file=session_file)
        assert first.returncode == 0, first.stderr.decode()
        receiver.wait(lambda _posts: any(
            metric.name == "factory.agent.tokens" for _r, metric in metric_posts(receiver)), 5)
        assert _token_points(receiver, 0) == _LIFE1_REPORTED
        before = len(receiver.posts())
        _rollout(rollout, [_LIFE1, _LIFE2])
        second = _lane(home, root, tmp_path, "coder", extra, ["true"], session_file=session_file)
        assert second.returncode == 0, second.stderr.decode()
        receiver.wait(lambda posts: len(posts) > before and any(
            metric.name == "factory.agent.tokens"
            for _r, metric in (
                item for post in posts[before:] if post["path"] == "/v1/metrics"
                for item in decode_metrics(post["body"])
            )), 5)
        assert _token_points(receiver, before) == _LIFE2_ADDED
    finally:
        receiver.stop()


def test_a_resumed_run_counts_only_reviews_delivered_this_life(tmp_path: Path) -> None:
    """A resumed run's end counts only reviews delivered during this life.

    Oracle: stated. One review was delivered in the earlier life. This life
    delivered one review and planned another that was never delivered. The end
    of this life reports factory.reviews and factory.run.review_rounds for the
    one delivery only.
    Falsifier: the end counts the earlier delivery, the undelivered plan, or both.
    Fidelity: real dialogue records and the run-end report that exports the span
    and the counters. Timestamps of the earlier life are in the past so they
    cannot sit inside this life.
    """

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    receiver = Loopback().start()
    endpoint = receiver.endpoint
    try:
        _open_root(home, root, endpoint)
        _review(root, "coder", "REDIRECT", deliver=True)
        _age_earlier_life(root)
        _report(home, root)
        _open_root(home, root, endpoint)
        _review(root, "tester", "ON_TRACK", deliver=True)
        _review(root, "coder", "REPAIR", deliver=False)
        before = len(receiver.posts())
        _report(home, root)
        receiver.wait(lambda posts: len(posts) > before and any(
            post["path"] == "/v1/traces" for post in posts[before:]), 5)
        runs = [
            span for _resource, span in trace_posts(receiver)
            if span.name == "factory.orchestrator.run"
        ]
        assert span_attributes(runs[-1])["factory.run.review_rounds"] == 1
        verdicts: dict[tuple[str, str], int] = {}
        rounds: list[float] = []
        for post in receiver.posts()[before:]:
            if post["path"] != "/v1/metrics":
                continue
            for _resource, metric in decode_metrics(post["body"]):
                points = (metric.sum.data_points if metric.WhichOneof("data") == "sum"
                          else metric.histogram.data_points)
                if metric.name == "factory.reviews":
                    for point in points:
                        labels = span_attributes(point)
                        verdicts[labels["factory.agent.role"], labels["factory.review.verdict"]] = (
                            point.as_int)
                if metric.name == "factory.run.review_rounds":
                    rounds.append(points[0].sum)
        assert verdicts == {("tester", "on_track"): 1}
        assert rounds == [1]
    finally:
        receiver.stop()
