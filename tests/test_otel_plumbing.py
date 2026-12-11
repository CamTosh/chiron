"""Process plumbing for the OpenTelemetry client: who receives the settings, and what is recorded.

The seat contract is the process environment and the tmux command, not the launch
mechanism. With telemetry on, every seat wrapper and the lifecycle watcher receive
the run's FACTORY_OTEL* settings. FACTORY_OTEL_HEADERS reaches the seat process and
never appears on a tmux command; a launcher file that carries it is not readable by
group or others. With telemetry off, no OTEL plumbing reaches the seats.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from tests.otel_observe import (
    OTEL_KEYS,
    STATUS_ERROR,
    STATUS_OK,
    Loopback,
    assert_resource,
    base_env,
    coordinator_layout,
    install_window_observer,
    metric_posts,
    observe_coordinator_start,
    pane_environments,
    span_attributes,
    stop_watchers,
    trace_posts,
    value_matches,
)
from tests.test_harness_scripts import HARNESS
from tests.test_lane_controls import Lanes, _stub

# A value that must survive only on the OTLP request, never in a run artifact.
SENTINEL = "otel-header-sentinel-9f3c2a7b"
PLUMBING_USER = "plumbing-user-7a"
REPO = Path(__file__).resolve().parents[1]


def _assert_received(env: dict[str, str], expected: dict[str, str]) -> None:
    for key, value in expected.items():
        assert env.get(key) == value, (key, env.get(key))


def _assert_tmux_received(env: dict[str, str], expected: dict[str, str]) -> None:
    """A tmux window gets every setting but the header value, which tmux would retain."""
    _assert_received(env, {key: value for key, value in expected.items()
                           if key != "FACTORY_OTEL_HEADERS"})
    assert "FACTORY_OTEL_HEADERS" not in env


def _assert_header_not_on_tmux(argv_log: Path, header: str, root: Path) -> None:
    """The header value is absent from every tmux argv. A launcher that carries it is private."""

    text = argv_log.read_text(encoding="utf-8") if argv_log.is_file() else ""
    assert header not in text
    for path in root.glob("*/launch-*.sh"):
        if header.encode() not in path.read_bytes():
            continue
        mode = path.stat().st_mode & 0o777
        assert mode & 0o077 == 0, (path, oct(mode))


def test_otel_settings_reach_seat_wrappers_and_the_lifecycle_watcher(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Seat wrappers and the lifecycle watcher receive the run's FACTORY_OTEL* settings.

    Oracle: stated. Each seat wrapper's process environment contains every setting,
    including FACTORY_OTEL_HEADERS byte for byte. The lifecycle watcher's environment
    contains them too. The header value is not on any tmux command. When a launcher
    file carries that value, the file is not readable by group or others.
    Falsifier: a seat wrapper is started with FACTORY_OTEL unset, the header differs,
    the header appears in a tmux argv, or a launcher holding it is group-readable.
    Fidelity: real ``run_record.start``. The tmux stand-in executes the window and
    records the wrapper environment; it is not the assertion. The watcher's command
    line is read while that process is still alive.
    """

    expected = {
        "FACTORY_OTEL": "auto",
        "FACTORY_OTEL_ENDPOINT": "http://127.0.0.1:9",
        "FACTORY_OTEL_HEADERS": "X-Seat=seat-secret",
        "FACTORY_OTEL_USER_ID": PLUMBING_USER,
    }
    observed = observe_coordinator_start(tmp_path, monkeypatch, expected)
    root = observed["root"]
    assert isinstance(root, Path)
    panes = observed["panes"]
    for role in ("validator", "orchestrator"):
        assert role in panes, f"{role} wrapper environment was not observed"
        _assert_received(panes[role], expected)
    _assert_header_not_on_tmux(observed["argv_log"], expected["FACTORY_OTEL_HEADERS"], root)
    watchers = observed["watchers"]
    assert watchers, "lifecycle watcher was not started"
    for _pid, command in watchers:
        for key, value in expected.items():
            assert f"{key}={value}" in command


def test_agent_process_does_not_receive_otel_settings(tmp_path: Path) -> None:
    """A7. The agent CLI's own environment does not receive the four settings.

    Oracle: stated. The wrapper is given the settings; the program after ``--`` is not.
    Falsifier: the agent process environment contains any ``FACTORY_OTEL*`` value,
    including a header secret.
    Fidelity: real ``lane_agent.py run --terminal`` and a stub executable that records
    the environment it actually received.
    """

    home = tmp_path / "home"
    home.mkdir()
    dump = tmp_path / "agent-env.json"
    stub = tmp_path / "claude"
    stub.write_text(
        "#!" + sys.executable + "\n"
        "import json, os\n"
        "from pathlib import Path\n"
        f"Path({str(dump)!r}).write_text(json.dumps(dict(os.environ), sort_keys=True))\n"
        "raise SystemExit(0)\n",
        encoding="utf-8",
    )
    stub.chmod(0o755)
    env = base_env(home)
    env.update({
        "FACTORY_OTEL": "auto",
        "FACTORY_OTEL_ENDPOINT": "http://127.0.0.1:9",
        "FACTORY_OTEL_HEADERS": f"X-Agent={SENTINEL}",
        "FACTORY_OTEL_USER_ID": PLUMBING_USER,
    })
    result = subprocess.run(
        [sys.executable, str(HARNESS / "lane_agent.py"), "run",
         "--slot", "coder", "--log", str(tmp_path / "lane.log"),
         "--exits", str(tmp_path / "exits.jsonl"), "--terminal", "--", str(stub)],
        env=env, cwd=str(tmp_path), capture_output=True, text=True, timeout=20, check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    recorded = dump.read_text(encoding="utf-8")
    seen = set(json.loads(recorded))
    leaked = [key for key in OTEL_KEYS if key in seen]
    assert leaked == [], leaked
    assert SENTINEL not in recorded
    assert PLUMBING_USER not in recorded


def test_lane_wrapper_and_watcher_receive_otel_settings_only_when_set(tmp_path: Path) -> None:
    """A7. Lane wrappers and watchers receive three settings; the header value never rides tmux.

    An unset launch does not invent them.

    Oracle: stated. The process environment of the lane wrapper and of its watcher
    contains the four values when they are set, and does not gain
    ``FACTORY_OTEL_ENDPOINT`` when they are not. The value is read from the process
    environment tmux would give that window, not from the tmux command text.
    Falsifier: a set value missing from either process, or an unset launch whose
    process environment still carries ``FACTORY_OTEL_ENDPOINT``.
    Fidelity: real ``tmux_lane.sh`` through the existing lane launcher, a stub Claude,
    and a tmux stand-in that executes the window command.
    """

    def claude(lanes: Lanes) -> None:
        _stub(lanes.stub, "claude", (
            'if [ "${1:-}" = --help ]; then echo "--name --effort --session-id --resume --settings '
            '--mcp-config --add-dir --model"; exit 0; fi\n'
            'if [ "${1:-}" = --version ]; then echo "2.1.323 (Claude Code)"; exit 0; fi\n'
            'if [ "${1:-}" = auth ]; then echo \'{"loggedIn": true, "authMethod": "claude.ai"}\'; '
            "exit 0; fi\nexit 0\n"
        ))

    def observe(lanes: Lanes) -> Path:
        # Ignition used the launcher's tmux. Later launches must execute the window.
        log = lanes.tmp / "pane-env.jsonl"
        install_window_observer(lanes.stub)
        lanes.env["TMUX_OBSERVE_LOG"] = str(log)
        lanes.env["TMUX_OBSERVE_STATE"] = str(lanes.tmp / "tmux-session.json")
        return log

    # A slot can be launched once per run, so the unset and set observations are two runs.
    plain_lanes = Lanes(tmp_path / "plain")
    claude(plain_lanes)
    plain_log = observe(plain_lanes)
    plain = plain_lanes.lane("coder", "--agent", "claude", "--model", "claude-opus-5-5")
    assert plain.returncode == 0, plain.stdout + plain.stderr
    plain_panes = pane_environments(plain_log)
    for window in ("coder", "watch-coder"):
        assert window in plain_panes, f"{window} environment was not observed"
        assert "FACTORY_OTEL_ENDPOINT" not in plain_panes[window]
    expected = {
        "FACTORY_OTEL": "auto",
        "FACTORY_OTEL_ENDPOINT": "http://127.0.0.1:9",
        "FACTORY_OTEL_HEADERS": "X-Lane=lane-secret",
        "FACTORY_OTEL_USER_ID": PLUMBING_USER,
    }
    set_lanes = Lanes(tmp_path / "set")
    claude(set_lanes)
    set_log = observe(set_lanes)
    launched = set_lanes.lane(
        "coder", "--agent", "claude", "--model", "claude-opus-5-5", env=expected)
    assert launched.returncode == 0, launched.stdout + launched.stderr
    set_panes = pane_environments(set_log)
    for window in ("coder", "watch-coder"):
        assert window in set_panes, f"{window} environment was not observed"
        _assert_tmux_received(set_panes[window], expected)


def _factory(
    home: Path, repo: Path, runs: Path, run: str, task: str, extra: dict[str, str], *,
    audit: bool,
) -> subprocess.CompletedProcess[bytes]:
    script = (
        "import sys\n"
        "found = []\n"
        "def hook(event, args):\n"
        "    if event == 'socket.connect':\n"
        "        found.append('connect')\n"
        "    elif event == 'import':\n"
        "        name = args[0]\n"
        "        if name == 'opentelemetry' or name.startswith('opentelemetry.'):\n"
        "            found.append(name)\n"
        "sys.addaudithook(hook)\n"
        "from factory_runtime.cli import main\n"
        "code = main(sys.argv[1:])\n"
        "print('AUDIT ' + ','.join(found))\n"
        "raise SystemExit(code)\n"
    ) if audit else (
        "import sys\n"
        "from factory_runtime.cli import main\n"
        "raise SystemExit(main(sys.argv[1:]))\n"
    )
    env = base_env(home, **extra)
    if audit:
        env["PYTHONVERBOSE"] = "1"
    return subprocess.run(
        [sys.executable, "-c", script, "run", run, task, "--repo", str(repo),
         "--runs", str(runs), "--log", str(home / "factory.log")],
        env=env, cwd=str(REPO), capture_output=True, timeout=60, check=False,
    )


def test_factory_run_without_telemetry_keeps_its_exit_and_imports_nothing(tmp_path: Path) -> None:
    """A1 and A2 at the CLI. ``factory run`` keeps its exit code and does not import or connect.

    Oracle: stated. The same failing invocation (a repository path that does not exist)
    exits the same way with the endpoint unset and with ``FACTORY_OTEL=off``. The CLI
    process and, via ``PYTHONVERBOSE``, the factory.sh interpreters it starts do not
    import ``opentelemetry`` or connect a socket. The parent audit hook sees the CLI
    process; verbose import traces cover the child interpreters.
    Falsifier: the two exit codes differ, an otel import is traced, or a socket connects.
    """

    home = tmp_path / "home"
    home.mkdir()
    runs = tmp_path / "runs"
    missing = tmp_path / "missing-repo"
    unset = _factory(home, missing, runs, "plain", "task text", {}, audit=True)
    off = _factory(home, missing, runs, "off", "task text", {
        "FACTORY_OTEL": "off",
        "FACTORY_OTEL_ENDPOINT": "http://127.0.0.1:9",
        "FACTORY_OTEL_HEADERS": f"X-Off={SENTINEL}",
    }, audit=True)
    assert unset.returncode == off.returncode
    assert unset.returncode != 0
    for result in (unset, off):
        text = result.stderr.decode() + result.stdout.decode()
        assert "opentelemetry" not in text
        assert "AUDIT" in result.stdout.decode()
        audit = result.stdout.decode().split("AUDIT ", 1)[1].splitlines()[0]
        assert "opentelemetry" not in audit
        assert "connect" not in audit


def test_factory_run_emits_one_cli_span_and_counter(tmp_path: Path) -> None:
    """Smoke: ``factory run`` exports ``factory.cli`` and ``factory.cli.invocations``.

    Oracle: stated span and counter names. ``factory.exit_code`` is the process exit
    code. Status is ERROR when that code is non-zero and OK when it is zero.
    ``factory.command`` is present and stable across two identical failing runs; its
    exact literal is not stated, so it is not pinned.
    Falsifier: no span, the wrong exit code, OK on a failing run, or a missing counter.
    Fidelity: real ``factory_runtime.cli.main`` and a loopback OTLP receiver.
    A missing repository is the failing run. A stubbed start is the zero-exit run.
    """

    from tests.otel_observe import require_exporter

    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    runs = tmp_path / "runs"
    receiver = Loopback().start()
    try:
        failing = _factory(home, tmp_path / "missing-repo", runs, "bad", "task text", {
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
            "FACTORY_OTEL_USER_ID": PLUMBING_USER,
            "FACTORY_OTEL_HEADERS": f"X-Run={SENTINEL}",
        }, audit=False)
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 10)
        _assert_cli_export(receiver, failing.returncode)
        assert failing.returncode != 0
        layout = coordinator_layout(tmp_path / "ok")
        before = len(receiver.posts())
        ok = _factory(
            layout["home"], layout["repo"], layout["runs"], "otel", "Ship the telemetry.", {
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
            "FACTORY_OTEL_USER_ID": PLUMBING_USER,
            "PATH": layout["env"]["PATH"],
            "TMUX_STUB_LOG": layout["env"]["TMUX_STUB_LOG"],
            **{key: layout["env"][key] for key in layout["env"] if key.startswith("FACTORY_")},
        }, audit=False)
        receiver.wait(lambda posts: len(posts) > before and any(
            post["path"] == "/v1/traces" for post in posts[before:]), 15)
        _assert_cli_export_after(receiver, before, ok.returncode)
        commands = [
            span_attributes(span).get("factory.command")
            for _resource, span in trace_posts(receiver) if span.name == "factory.cli"
        ]
        assert len(commands) >= 2
        assert all(isinstance(command, str) and command for command in commands)
        assert commands[0] == commands[-1]
    finally:
        receiver.stop()
        stop_watchers(tmp_path / "ok" / "runs" / "otel")


def _assert_cli_export(receiver: Loopback, code: int) -> None:
    spans = [span for _resource, span in trace_posts(receiver) if span.name == "factory.cli"]
    assert len(spans) == 1
    _assert_one_cli(spans[0], code)
    metrics = [metric for _resource, metric in metric_posts(receiver)
               if metric.name == "factory.cli.invocations"]
    assert len(metrics) == 1
    point = metrics[0].sum.data_points[0]
    got = point.as_int if point.WhichOneof("value") == "as_int" else point.as_double
    assert got == 1
    assert_resource(trace_posts(receiver)[0][0], user_id=PLUMBING_USER)


def _assert_cli_export_after(receiver: Loopback, before: int, code: int) -> None:
    spans = [span for _resource, span in trace_posts(receiver) if span.name == "factory.cli"]
    assert len(spans) >= 2
    _assert_one_cli(spans[-1], code)


def _assert_one_cli(span: object, code: int) -> None:
    status = span.status.code  # type: ignore[attr-defined]
    assert status == (STATUS_ERROR if code else STATUS_OK)
    attributes = span_attributes(span)
    assert isinstance(attributes.get("factory.command"), str) and attributes["factory.command"]
    assert value_matches(attributes["factory.exit_code"], code)


def test_header_and_install_id_do_not_appear_in_run_artifacts(tmp_path: Path) -> None:
    """A8. A header value and the install-id path stay out of run records and logs.

    Oracle: stated. After a ``factory run`` with telemetry on, the sentinel header
    value is absent from every run file except a launcher ``<run>/<role>/launch-*.sh``
    that is not readable by group or others, and absent from the log and the CLI
    output (the FACTORY_LOG stream included). The install-id path is absent from
    every run file, including those launchers, and from the log and the streams.
    The receiver saw the header, so telemetry was actually on; a run that never
    exported cannot pass.
    Falsifier: the sentinel is in a non-launcher file, a stream, or a launcher others
    can read; or the install-id path is in any file or stream.
    Fidelity: real files written by ``factory run``. The scan is exact bytes, not a phrase list.
    """

    from tests.otel_observe import require_exporter

    require_exporter()
    layout = coordinator_layout(tmp_path)
    home = layout["home"]
    log = home / "factory.log"
    receiver = Loopback().start()
    root = layout["runs"] / "otel"
    try:
        result = _factory(home, layout["repo"], layout["runs"], "otel", "Record nothing secret.", {
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
            "FACTORY_OTEL_HEADERS": f"X-Secret={SENTINEL}",
            "PATH": layout["env"]["PATH"],
            "TMUX_STUB_LOG": layout["env"]["TMUX_STUB_LOG"],
            **{key: layout["env"][key] for key in layout["env"] if key.startswith("FACTORY_")},
        }, audit=False)
        receiver.wait(lambda posts: any(post["path"] == "/v1/traces" for post in posts), 15)
        assert any(SENTINEL in post["headers"].get("x-secret", "") for post in receiver.posts())
        install = str(home / ".config" / "factory" / "install-id")
        blobs = [result.stdout, result.stderr]
        if log.is_file():
            blobs.append(log.read_bytes())
        hits = []
        for path in _files(root):
            data = path.read_bytes()
            relative = path.relative_to(root)
            # A launcher may carry the header only when group and other cannot read it.
            # The install id stays out of that file too.
            if SENTINEL.encode() in data and relative.match("*/launch-*.sh"):
                mode = path.stat().st_mode & 0o777
                assert mode & 0o077 == 0, (path, oct(mode))
            elif SENTINEL.encode() in data:
                hits.append(str(path))
            if install.encode() in data:
                hits.append(str(path))
        for blob in blobs:
            if SENTINEL.encode() in blob or install.encode() in blob:
                hits.append("stream")
        assert hits == [], hits
    finally:
        receiver.stop()
        stop_watchers(root)


def _files(root: Path) -> list[Path]:
    if not root.exists():
        return []
    return [path for path in root.rglob("*") if path.is_file() and not path.is_symlink()]



@pytest.mark.parametrize(
    ("mode", "endpoint"),
    [("off", "http://127.0.0.1:9"), ("auto", None)],
    ids=["off-with-endpoint", "auto-without-endpoint"],
)
def test_telemetry_off_reaches_seats_with_no_otel_plumbing(
    mode: str, endpoint: str | None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With telemetry off, no FACTORY_OTEL* value reaches a seat or a tmux command.

    Oracle: stated. ``FACTORY_OTEL=off`` with an endpoint, and ``FACTORY_OTEL=auto``
    with no endpoint, each leave every seat wrapper without those variables even
    when a header and a user id are set beside them. They are also absent from the
    tmux argv and from the seat launcher files.
    Falsifier: a seat process environment, a tmux argument, or a launcher file
    contains FACTORY_OTEL.
    Fidelity: real ``run_record.start`` and the tmux stand-in that runs the window.
    """

    header = f"X-Off={SENTINEL}"
    settings = {
        "FACTORY_OTEL": mode,
        "FACTORY_OTEL_HEADERS": header,
        "FACTORY_OTEL_USER_ID": "user-off",
    }
    if endpoint is not None:
        settings["FACTORY_OTEL_ENDPOINT"] = endpoint
    observed = observe_coordinator_start(tmp_path, monkeypatch, settings)
    root = observed["root"]
    assert isinstance(root, Path)
    for role in ("validator", "orchestrator"):
        assert role in observed["panes"], f"{role} wrapper environment was not observed"
        leaked = [key for key in observed["panes"][role] if key.startswith("FACTORY_OTEL")]
        assert leaked == [], (role, leaked)
    text = observed["argv_log"].read_text(encoding="utf-8")
    assert "FACTORY_OTEL" not in text
    assert header not in text
    for path in root.glob("*/launch-*.sh"):
        assert b"FACTORY_OTEL" not in path.read_bytes()
