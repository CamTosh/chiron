"""Seat wrappers receive telemetry settings, and headers only from the secrets file.

Oracle: stated. With telemetry on, each seat wrapper and the lifecycle watcher
receive FACTORY_OTEL, FACTORY_OTEL_ENDPOINT and FACTORY_OTEL_USER_ID. A tricky user
id arrives byte for byte. FACTORY_OTEL_HEADERS set only on the starter does not
reach a seat, a tmux command, or any file under the run root. The seat sends the
headers from ``~/.harness/secrets/FACTORY_OTEL_HEADERS`` on its synthetic HOME, and
the collector receives those bytes. The file uses the documented ``k=v`` list with
URL-encoded values.

On this tree the seat wrapper does not receive FACTORY_OTEL, so the settings check
fails: that is the negative control.
Falsifier: a seat or the watcher is missing a user-id byte, the starter's header
value is in a seat environment, a tmux command or a run file, or the collector
does not receive the decoded secrets-file value.
Fidelity: real ``run_record.start`` and real ``lane_agent.py`` against a loopback
collector. The tmux stand-in records the seat environment; it does not export.
"""

from __future__ import annotations

import json
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from urllib.parse import quote

import pytest

from tests.otel_observe import Loopback, base_env, observe_coordinator_start

ENDPOINT = "http://127.0.0.1:9"
MODE = "auto"
SEAT_ROLES = ("validator", "orchestrator")
# Present only in the starter environment. Seats must not see it, and it must not
# be written under the run root.
_STARTER_HEADER = "X-Starter=starter-only-9f3c"
REPO = Path(__file__).resolve().parents[1]

# Header values, and the same bytes as FACTORY_OTEL_USER_ID. A shell would split,
# quote, expand or comment these if they were inlined unquoted.
_TRICKY = (
    ("spaces", "has spaces"),
    ("commas", "one,two,three"),
    ("equals", "left=right"),
    ("single-quote", "o'brien"),
    ("double-quote", 'say"hi"'),
    ("backslash", "back\\slash"),
    ("dollar-home", "$HOME ${HOME}"),
    ("hash", "mid#hash  #lead"),
    (
        "combined",
        "sp ace, a=b 'q' \"dq\" back\\slash $HOME ${HOME} #h  #lead",
    ),
)
_TRICKY_VALUES = [value for _name, value in _TRICKY]
_TRICKY_IDS = [name for name, _value in _TRICKY]


def _encoded_header(value: str) -> str:
    """``k=v`` with the value URL-encoded, the documented secrets-file format."""

    return "X-Trace=" + quote(value, safe="")


def _run_files(root: Path) -> list[Path]:
    return [path for path in root.rglob("*") if path.is_file() and not path.is_symlink()]


@pytest.mark.parametrize("value", _TRICKY_VALUES, ids=_TRICKY_IDS)
def test_seat_user_id_bytes_and_file_headers(
    value: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Seats get the user id byte-exact and send the secrets-file header.

    The starter's FACTORY_OTEL_HEADERS value stays out of both seat environments,
    the tmux command, and every file under the run root, launchers included.
    """

    home = tmp_path / "home"
    encoded = _encoded_header(value)
    secret = home / ".harness" / "secrets" / "FACTORY_OTEL_HEADERS"
    secret.parent.mkdir(parents=True)
    secret.write_text(encoded + "\n", encoding="utf-8")
    secret.chmod(0o600)
    receiver = Loopback().start()
    try:
        observed = observe_coordinator_start(tmp_path, monkeypatch, {
            "HOME": str(home),
            "FACTORY_OTEL": MODE,
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
            "FACTORY_OTEL_HEADERS": _STARTER_HEADER,
            "FACTORY_OTEL_USER_ID": value,
        })
        root = observed["root"]
        assert isinstance(root, Path)
        problems: list[str] = []
        # The seat joins the endpoint the run recorded. Replacing that value would
        # hide a run that persisted a different collector than the one it was given.
        trace_path = root / "telemetry" / "trace.json"
        if not trace_path.is_file():
            problems.append("run recorded no trace.json for the seat to join")
        else:
            recorded = json.loads(trace_path.read_text(encoding="utf-8"))
            original = recorded.get("endpoint")
            if original != receiver.endpoint:
                problems.append(
                    f"recorded endpoint {original!r} != the endpoint this run was given "
                    f"{receiver.endpoint!r}")
        delivered = {
            "FACTORY_OTEL": MODE,
            "FACTORY_OTEL_ENDPOINT": receiver.endpoint,
            "FACTORY_OTEL_USER_ID": value,
        }
        for role in SEAT_ROLES:
            assert role in observed["panes"], f"{role} wrapper environment was not observed"
            env = observed["panes"][role]
            assert env.get("HOME") == str(home)
            if "FACTORY_OTEL_HEADERS" in env:
                problems.append(f"{role} received the starter header")
            for key, expected in delivered.items():
                got = env.get(key)
                if got != expected:
                    problems.append(f"{role} {key}: {got!r} != {expected!r}")
            work = tmp_path / f"replay-{role}"
            work.mkdir()
            ran = subprocess.run(
                [sys.executable, str(REPO / "harness/lane_agent.py"), "run",
                 "--slot", role, "--log", str(work / "lane.log"),
                 "--exits", str(work / "exits.jsonl"), "--", "true"],
                env=env, cwd=str(work), capture_output=True, timeout=30, check=False,
            )
            if ran.returncode != 0:
                detail = ran.stderr.decode() + ran.stdout.decode()
                problems.append(f"{role} wrapper exit {ran.returncode}: {detail}")
        watchers = observed["watchers"]
        if not watchers:
            problems.append("lifecycle watcher was not started")
        for _pid, command in watchers:
            for key, expected in delivered.items():
                if f"{key}={expected}" not in command:
                    problems.append(f"watcher missing {key}={expected!r}")
        argv = observed["argv_log"].read_text(encoding="utf-8")
        # The user id is this same string and may travel with the seat. The header
        # needles are the starter value and the X-Trace pair, raw and URL-encoded.
        needles = (_STARTER_HEADER, f"X-Trace={value}", encoded)
        for needle in needles:
            if needle in argv:
                problems.append(f"tmux command contains {needle!r}")
            for path in _run_files(root):
                if needle.encode() in path.read_bytes():
                    problems.append(f"{path} contains {needle!r}")
        try:
            receiver.wait(lambda posts: any(
                post["headers"].get("x-trace") == value for post in posts), 5)
        except AssertionError:
            problems.append(f"collector did not receive {value!r}")
        assert not problems, "\n".join(problems)
    finally:
        receiver.stop()


# Tricky FACTORY_OTEL_USER_ID values. The lane prefix must deliver each one unchanged.
# FACTORY_OTEL_HEADERS is set beside them and must not reach the child: lanes read it
# from the secrets file, not from this prefix.
_USER_ID_CASES = (
    ("spaces", "X-Trace=has spaces"),
    ("commas", "X-Trace=one,two,three"),
    ("equals", "X-Trace=left=right"),
    ("single-quote", "X-Trace=o'brien"),
    ("double-quote", 'X-Trace=say"hi"'),
    ("backslash", "X-Trace=back\\slash"),
    ("dollar-home", "X-Trace=$HOME ${HOME}"),
    ("hash", "X-Trace=mid#hash  #lead"),
    (
        "combined",
        "X-Trace=sp ace, a=b 'q' \"dq\" back\\slash $HOME ${HOME} #h  #lead",
    ),
)
_USER_IDS = [value for _name, value in _USER_ID_CASES]
_USER_ID_IDS = [name for name, _value in _USER_ID_CASES]
_SYSTEM_ENV = "/usr/bin/env"
_SYSTEM_PATH = "/usr/bin:/bin"
_AMBIENT = "FACTORY_ENV_PREFIX_SENTINEL"
_AMBIENT_VALUE = "ambient-sentinel-must-stay-out"
_HEADER_SECRET = "X-Secret=header-must-not-ride-tmux"
_HARNESS = Path(__file__).resolve().parents[1] / "harness"


def _lane_settings(user_id: str) -> dict[str, str]:
    return {
        "FACTORY_OTEL": MODE,
        "FACTORY_OTEL_ENDPOINT": ENDPOINT,
        "FACTORY_OTEL_HEADERS": _HEADER_SECRET,
        "FACTORY_OTEL_USER_ID": user_id,
    }


def _system_env() -> None:
    resolved = shutil.which("env", path=_SYSTEM_PATH)
    if resolved != _SYSTEM_ENV:
        raise AssertionError(f"system env is {resolved}, not {_SYSTEM_ENV}")


def _write_probe(path: Path) -> None:
    """A child that records raw environ bytes for the settings and the sentinel."""

    path.write_text(
        "#!" + sys.executable + "\n"
        "import os, sys\n"
        "from pathlib import Path\n"
        "out = Path(sys.argv[1])\n"
        "out.mkdir(parents=True, exist_ok=True)\n"
        "for key, value in os.environb.items():\n"
        "    if key == b'FACTORY_ENV_PREFIX_SENTINEL' or key.startswith(b'FACTORY_OTEL'):\n"
        "        (out / key.decode('ascii')).write_bytes(value)\n",
        encoding="utf-8",
    )
    path.chmod(0o755)


def _load_lane_prefix(home: Path, tmp: Path, user_id: str) -> tuple[str, list[tuple[str, str]]]:
    """Source ``factory_otel_env``, the prefix coder and tester lane wrappers receive."""

    tmp.mkdir(parents=True, exist_ok=True)
    prefix_path = tmp / "prefix.txt"
    array_path = tmp / "tmux-env.bin"
    script = """
set -euo pipefail
source "$HARNESS/run_context.sh"
factory_otel_env
printf '%s' "$FACTORY_OTEL_ENV_PREFIX" > "$PREFIX_OUT"
: > "$ARRAY_OUT"
for item in "${FACTORY_OTEL_TMUX_ENV[@]}"; do
  printf '%s\\0' "$item" >> "$ARRAY_OUT"
done
"""
    env = base_env(home, TMPDIR=str(tmp), HARNESS=str(_HARNESS))
    env.update(_lane_settings(user_id))
    env["PREFIX_OUT"] = str(prefix_path)
    env["ARRAY_OUT"] = str(array_path)
    result = subprocess.run(
        ["/bin/bash", "-c", script],
        env=env, cwd=str(Path(__file__).resolve().parents[1]),
        capture_output=True, timeout=10, check=False,
    )
    if result.returncode != 0:
        detail = result.stderr.decode(errors="replace") + result.stdout.decode(errors="replace")
        raise AssertionError(f"factory_otel_env failed\n{detail}")
    prefix = prefix_path.read_text(encoding="utf-8")
    items = [item for item in array_path.read_bytes().split(b"\0") if item]
    if len(items) % 2:
        raise AssertionError(f"FACTORY_OTEL_TMUX_ENV is not -e/value pairs: {items!r}")
    pairs: list[tuple[str, str]] = []
    for flag, assignment in zip(items[0::2], items[1::2], strict=True):
        if flag != b"-e":
            raise AssertionError(f"tmux env element is not -e: {flag!r}")
        name, sep, value = assignment.partition(b"=")
        if not sep or not name:
            raise AssertionError(f"tmux -e is not NAME=value: {assignment!r}")
        pairs.append((name.decode("utf-8"), value.decode("utf-8")))
    return prefix, pairs


@pytest.mark.parametrize("user_id", _USER_IDS, ids=_USER_ID_IDS)
def test_lane_prefix_delivers_header_bytes(user_id: str, tmp_path: Path) -> None:
    """Coder and tester lanes receive settings through ``factory_otel_env``.

    Oracle: stated. The prefix delivers FACTORY_OTEL, the endpoint and the user id
    byte for byte, including a user id a shell would split, quote, expand or comment.
    ``-i`` keeps an ambient sentinel out of the child. FACTORY_OTEL_HEADERS is not
    among the values the prefix gives the child.
    Falsifier: the child is missing a byte of the user id, the sentinel is present,
    or the header value is present.
    Fidelity: real bash and the real ``/usr/bin/env`` the prefix names. The probe is
    the child process; it records ``os.environb``.
    """

    _system_env()
    home = tmp_path / "home"
    home.mkdir()
    probe = tmp_path / "probe"
    _write_probe(probe)
    out = tmp_path / "child"
    out.mkdir()
    prefix, overlays = _load_lane_prefix(home, tmp_path / "lane", user_id)
    pane = {
        "PATH": _SYSTEM_PATH,
        "HOME": str(home),
        "TMPDIR": str(tmp_path),
        "LANG": "C.UTF-8",
        "LC_ALL": "C.UTF-8",
        _AMBIENT: _AMBIENT_VALUE,
    }
    for key, value in overlays:
        assert key != "FACTORY_OTEL_HEADERS" and _HEADER_SECRET not in value, (key, value)
        pane[key] = value
    resolved = shutil.which("env", path=pane["PATH"])
    if resolved != _SYSTEM_ENV:
        raise AssertionError(f"pane env is {resolved}, not {_SYSTEM_ENV}")
    script = f"{prefix} {shlex.quote(str(probe))} {shlex.quote(str(out))}"
    result = subprocess.run(
        ["/bin/bash", "-c", script], env=pane, capture_output=True, timeout=10, check=False,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"probe exit {result.returncode}\n"
            f"{result.stdout.decode(errors='replace')}\n{result.stderr.decode(errors='replace')}"
        )
    got = {path.name: path.read_bytes() for path in out.iterdir() if path.is_file()}
    expected = {key: value.encode() for key, value in _lane_settings(user_id).items()
                if key != "FACTORY_OTEL_HEADERS"}
    for key, value in expected.items():
        assert got.get(key) == value, (key, got.get(key), value)
    assert "FACTORY_OTEL_HEADERS" not in got, "a header value rode the lane prefix"
    assert _AMBIENT not in got, got.get(_AMBIENT)
