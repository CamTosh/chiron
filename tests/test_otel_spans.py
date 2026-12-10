"""Run and agent spans across Factory's processes (TOOL-1342).

Each test drives the public telemetry calls, or a real ``lane_agent.py run``, in separate
processes and checks what reaches a loopback OTLP receiver.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from tests.otel_observe import (
    STATUS_ERROR,
    STATUS_OK,
    Loopback,
    assert_ok,
    base_env,
    metric_posts,
    open_records,
    require_exporter,
    run_python,
    span_attributes,
    trace_posts,
)

REPO = Path(__file__).resolve().parents[1]
IDENTIFIERS = {"factory.run.id": "run-7", "factory.task.id": "sha256:abc"}


def _setup(tmp_path: Path) -> tuple[Path, Path, Loopback, dict[str, str]]:
    require_exporter()
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    receiver = Loopback().start()
    return home, root, receiver, {"FACTORY_OTEL_ENDPOINT": receiver.endpoint,
                                  "FACTORY_OTEL_USER_ID": "user-1"}


def _call(home: Path, extra: dict[str, str], body: str) -> str:
    result = run_python(home, "import harness.telemetry as t\n" + body, extra=extra)
    return assert_ok(result).strip()


def _spans(receiver: Loopback, count: int) -> dict[str, object]:
    receiver.wait(lambda _posts: len(trace_posts(receiver)) >= count, 5)
    return {span.name: span for _resource, span in trace_posts(receiver)}


def test_spans_from_three_processes_form_one_trace(tmp_path: Path) -> None:
    home, root, receiver, extra = _setup(tmp_path)
    try:
        _call(home, extra, f"t.start({str(root)!r}, 'factory.orchestrator.run', "
                           f"{IDENTIFIERS!r}, root=True)")
        _call(home, extra, f"""
s = t.start({str(root)!r}, 'factory.agent.run', t.agent_attributes('coder', 'coder', 'codex', 'm'))
assert t.end({str(root)!r}, s, 'OK', {{'factory.agent.exit_code': 0}}) is not None
assert t.end({str(root)!r}, s) is None  # a second end exports nothing
""")
        _call(home, extra, f"t.end_run({str(root)!r}, 'OK', {{'factory.run.outcome': 'ci-green'}})")
        spans = _spans(receiver, 2)
        run, agent = spans["factory.orchestrator.run"], spans["factory.agent.run"]
        assert len(trace_posts(receiver)) == 2
        assert agent.trace_id == run.trace_id
        assert agent.parent_span_id == run.span_id
        assert not run.parent_span_id
        attributes = span_attributes(agent)
        assert attributes["factory.run.id"] == "run-7"
        assert attributes["factory.agent.provider"] == "openai"
        assert attributes["gen_ai.request.model"] == "m"
        assert span_attributes(run)["factory.run.outcome"] == "ci-green"
        assert run.status.code == agent.status.code == STATUS_OK
        assert open_records(root) == []
    finally:
        receiver.stop()


def test_a_resumed_run_keeps_its_trace(tmp_path: Path) -> None:
    home, root, receiver, extra = _setup(tmp_path)
    try:
        for _ in range(2):
            _call(home, extra, f"t.start({str(root)!r}, 'factory.orchestrator.run', {{}}, "
                               f"root=True)\nt.end_run({str(root)!r})")
        receiver.wait(lambda _posts: len(trace_posts(receiver)) >= 2, 5)
        runs = [span for _resource, span in trace_posts(receiver)]
        assert len({span.trace_id for span in runs}) == 1
        assert len({span.span_id for span in runs}) == 2
    finally:
        receiver.stop()


def test_killed_run_and_agent_close_abandoned_at_the_heartbeat(tmp_path: Path) -> None:
    home, root, receiver, extra = _setup(tmp_path)
    try:
        # The process exits without ending either span, as a killed run would.
        _call(home, extra, f"""
t.start({str(root)!r}, 'factory.orchestrator.run', {IDENTIFIERS!r}, root=True)
agent = t.agent_attributes('validator', 'validator', 'claude', None)
t.start({str(root)!r}, 'factory.agent.run', agent)
t.heartbeat({str(root)!r})
""")
        beat = json.loads((root / "telemetry" / "last-seen.json").read_text())["ns"]
        assert len(open_records(root)) == 2
        _call(home, extra, f"t.close_abandoned({str(root)!r})")
        spans = _spans(receiver, 2)
        for span in spans.values():
            assert span.status.code == STATUS_ERROR
            assert span_attributes(span)["factory.error.type"] == "abandoned"
            assert span.end_time_unix_nano == beat
        assert span_attributes(spans["factory.agent.run"])["factory.error.category"] == "agent"
        assert open_records(root) == []
        receiver.wait(lambda _posts: any(
            metric.name == "factory.agent.abandoned" for _r, metric in metric_posts(receiver)), 5)
    finally:
        receiver.stop()


def test_with_telemetry_off_nothing_is_written(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    root = tmp_path / "run"
    root.mkdir()
    out = _call(home, {}, f"""
print(t.start({str(root)!r}, 'factory.orchestrator.run', {{}}, root=True),
      t.end_run({str(root)!r}))
t.heartbeat({str(root)!r})
""")
    assert out == "None None"
    assert list(root.iterdir()) == []


def test_lane_agent_reports_its_agent_run(tmp_path: Path) -> None:
    home, root, receiver, extra = _setup(tmp_path)
    try:
        _call(home, extra, f"t.start({str(root)!r}, 'factory.orchestrator.run', {{}}, root=True)")
        import subprocess

        for slot, program in (("coder", ["true"]), ("tester", ["false"]),
                              ("orchestrator", ["sh", "-c", "kill -TERM $$"]),
                              ("validator", ["sh", "-c", "kill -SEGV $$"])):
            subprocess.run(
                [sys.executable, str(REPO / "harness/lane_agent.py"), "run", "--slot", slot,
                 "--log", str(tmp_path / f"{slot}.log"), "--exits",
                 str(tmp_path / f"{slot}-exits.jsonl"), "--", *program],
                env=base_env(home, FACTORY_CONTROL_ROOT=str(root),
                             FACTORY_CODER_MODEL="gpt-x", **extra),
                cwd=tmp_path, capture_output=True, timeout=30, check=False,
            )
        receiver.wait(lambda _posts: len(trace_posts(receiver)) >= 4, 5)
        agents = {span_attributes(span)["factory.agent.id"]: span
                  for _resource, span in trace_posts(receiver)}
        coder, tester = agents["coder"], agents["tester"]
        # An agent ended by its run's teardown (SIGTERM) stopped; one that crashed failed.
        stopped, crashed = agents["orchestrator"], agents["validator"]
        assert stopped.status.code == STATUS_OK
        assert span_attributes(stopped)["factory.agent.result"] == "stopped"
        assert crashed.status.code == STATUS_ERROR
        assert span_attributes(crashed)["factory.agent.exit_code"] == -11
        assert coder.status.code == STATUS_OK
        assert span_attributes(coder)["gen_ai.request.model"] == "gpt-x"
        assert span_attributes(coder)["factory.agent.runtime"] == "true"
        assert tester.status.code == STATUS_ERROR
        assert span_attributes(tester)["factory.error.type"] == "exit_nonzero"
        assert span_attributes(tester)["factory.agent.exit_code"] == 1
    finally:
        receiver.stop()


def test_a_lane_without_telemetry_settings_joins_its_run(tmp_path: Path) -> None:
    """Lanes start from an agent's cleared shell: no FACTORY_OTEL_* reaches them.

    Falsifier: if a lane read only its own environment, the coder below would export nothing;
    if FACTORY_OTEL=off were ignored, the tester would export a span.
    """
    home, root, receiver, extra = _setup(tmp_path)
    try:
        _call(home, extra, f"t.start({str(root)!r}, 'factory.orchestrator.run', {{}}, root=True)")
        import subprocess

        for slot, off in (("coder", {}), ("tester", {"FACTORY_OTEL": "off"})):
            subprocess.run(
                [sys.executable, str(REPO / "harness/lane_agent.py"), "run", "--slot", slot,
                 "--run-root", str(root), "--log", str(tmp_path / f"{slot}.log"), "--exits",
                 str(tmp_path / f"{slot}-exits.jsonl"), "--", "true"],
                env=base_env(home, **off), cwd=tmp_path, capture_output=True, timeout=30,
                check=False,
            )
        receiver.wait(lambda _posts: len(trace_posts(receiver)) >= 1, 5)
        spans = [(resource, span) for resource, span in trace_posts(receiver)]
        assert [span_attributes(span)["factory.agent.id"] for _r, span in spans] == ["coder"]
        resource, coder = spans[0]
        assert coder.trace_id.hex() == json.loads(
            (root / "telemetry/trace.json").read_text())["trace_id"]
        assert resource["factory.user.id"] == "user-1"
    finally:
        receiver.stop()


def test_every_provider_cli_adapter_names_its_provider() -> None:
    """A lane runs codex as ``codex-interactive``; its span once carried no provider.

    Falsifier: drop an adapter from telemetry's provider table and this names it.
    """
    from harness import agents, telemetry

    known = {"claude": "anthropic", "codex": "openai", "agy": "google"}
    for name, adapter in agents.HARNESSES.items():
        if adapter.executable in known:
            provider = telemetry.agent_attributes("coder", "coder", name, None).get(
                "factory.agent.provider")
            assert provider == ("ollama" if "ollama" in name else known[adapter.executable]), name
