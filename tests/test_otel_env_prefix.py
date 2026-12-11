"""FACTORY_OTEL_HEADERS reaches the seat process byte for byte, and never via tmux.

Oracle: stated. The seat wrapper's process environment holds the header value
exactly, for each value that a shell would split, quote, expand or treat as a
comment. The same bytes are absent from every tmux command. If a launcher file
carries them, that file is not readable by group or others.

Nothing is read off an implementation. On this tree the seat wrapper does not
receive the header, so these tests fail: that is the negative control.
Falsifier: the seat process is missing the value, a character of it was expanded
or dropped, or the value appears on a tmux command.
Fidelity: real ``run_record.start``. The tmux stand-in executes the window and
records the environment the wrapper receives. No OpenTelemetry package is imported.
"""

from __future__ import annotations

import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from tests.otel_observe import base_env, observe_coordinator_start

ENDPOINT = "http://127.0.0.1:9"
MODE = "auto"
USER_ID = "prefix-user-4c"
SEAT_ROLES = ("validator", "orchestrator")

# Each value is the whole FACTORY_OTEL_HEADERS string. The hazards are the ones
# a shell splits, quotes, comments or expands when a value is inlined unquoted.
HEADER_CASES = (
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
_HEADER_VALUES = [value for _name, value in HEADER_CASES]
_HEADER_IDS = [name for name, _value in HEADER_CASES]


def _settings(header: str) -> dict[str, str]:
    return {
        "FACTORY_OTEL": MODE,
        "FACTORY_OTEL_ENDPOINT": ENDPOINT,
        "FACTORY_OTEL_HEADERS": header,
        "FACTORY_OTEL_USER_ID": USER_ID,
    }


@pytest.mark.parametrize("header", _HEADER_VALUES, ids=_HEADER_IDS)
def test_seat_process_receives_header_bytes(
    header: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The seat wrapper's environment is the header string, byte for byte.

    Both coordinator seats are checked. The tmux argv log must not contain the
    value. A launcher file that does contain it must be owner-readable only.
    """

    observed = observe_coordinator_start(tmp_path, monkeypatch, _settings(header))
    root = observed["root"]
    assert isinstance(root, Path)
    argv = observed["argv_log"].read_text(encoding="utf-8")
    assert header not in argv
    for role in SEAT_ROLES:
        assert role in observed["panes"], f"{role} wrapper environment was not observed"
        got = observed["panes"][role].get("FACTORY_OTEL_HEADERS")
        assert got == header, (role, got, header)
        assert observed["panes"][role].get("FACTORY_OTEL") == MODE
        assert observed["panes"][role].get("FACTORY_OTEL_ENDPOINT") == ENDPOINT
        assert observed["panes"][role].get("FACTORY_OTEL_USER_ID") == USER_ID
    for path in root.glob("*/launch-*.sh"):
        if header.encode() not in path.read_bytes():
            continue
        mode = path.stat().st_mode & 0o777
        assert mode & 0o077 == 0, (path, oct(mode))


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
