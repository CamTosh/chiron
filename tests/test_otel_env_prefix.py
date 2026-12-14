"""FACTORY_OTEL_USER_ID survives both public env -S launch prefixes byte for byte.

A7, R6. Factory's own processes receive the telemetry settings unchanged through the lane
prefix (``factory_otel_env`` in ``harness/run_context.sh``) and the coordinator seat
prefix (``run_record.start``). Both are executed by ``/usr/bin/env``. An ambient
sentinel set beside those values must be absent afterwards, which is ``-i``.
FACTORY_OTEL_HEADERS never rides tmux at all: a tmux server keeps its first client's argv,
``-e`` values included, readable by any local process. Seats and lanes read the headers
from ``~/.harness/secrets/FACTORY_OTEL_HEADERS``.

Oracle: stated. The child ``os.environb`` bytes are the bytes supplied to the launch.
Nothing is read off an implementation. On this baseline the prefixes are absent, so
these tests fail: that is the negative control.
Falsifier: a prefix that word-splits or expands the value (inlined instead of a
``${NAME}`` reference, or left unquoted), or a prefix that drops ``-i``.
Fidelity: real bash, real ``/usr/bin/env``, and real ``run_record.start``. tmux is a
recorder only; it does not execute the window and it is not on the env PATH.
No OpenTelemetry package is imported.
"""

from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from harness import run_record
from tests.otel_observe import apply_env, base_env, git_repo, stop_watchers, write_executable

REPO = Path(__file__).resolve().parents[1]
HARNESS = REPO / "harness"
SYSTEM_ENV = "/usr/bin/env"
SYSTEM_PATH = "/usr/bin:/bin"
SENTINEL = "FACTORY_ENV_PREFIX_SENTINEL"
SENTINEL_VALUE = "ambient-sentinel-must-stay-out"
USER_ID = "prefix-user-4c"
ENDPOINT = "http://127.0.0.1:9"
MODE = "auto"
SEAT_ROLES = ("validator", "orchestrator")

HEADER_SECRET = "X-Secret=header-must-not-ride-tmux"
# Each value is the whole FACTORY_OTEL_USER_ID string. The hazards are the ones
# env -S splits, quotes, comments, or expands when a value is inlined unquoted.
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

_WINDOW_WITH_ARG = {"-c", "-e", "-F", "-n", "-t", "-s", "-l", "-x", "-y"}
_ENV_FLAGS = {"-0", "-i", "-v", "-"}
_ENV_WITH_ARG = {"-C", "-P", "-S", "-u"}
_ENV_LONG_FLAGS = {"--ignore-environment", "--null", "--debug"}
_ENV_LONG_WITH_ARG = ("--unset", "--chdir", "--split-string", "--argv0")
# name, -e pairs, shell words, command text
_Window = tuple[str, tuple[tuple[str, str], ...], tuple[str, ...], str]


def _settings(user_id: str) -> dict[str, str]:
    return {
        "FACTORY_OTEL": MODE,
        "FACTORY_OTEL_ENDPOINT": ENDPOINT,
        "FACTORY_OTEL_HEADERS": HEADER_SECRET,
        "FACTORY_OTEL_USER_ID": user_id,
    }


def _system_env() -> None:
    resolved = shutil.which("env", path=SYSTEM_PATH)
    if resolved != SYSTEM_ENV:
        raise AssertionError(f"system env is {resolved}, not {SYSTEM_ENV}")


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


def _read_child(out: Path) -> dict[str, bytes]:
    if not out.is_dir():
        return {}
    return {path.name: path.read_bytes() for path in out.iterdir() if path.is_file()}


def _assert_child(got: dict[str, bytes], user_id: str) -> None:
    expected = {key: value.encode() for key, value in _settings(user_id).items()
                if key != "FACTORY_OTEL_HEADERS"}
    for key, value in expected.items():
        assert got.get(key) == value, (key, got.get(key), value)
    assert "FACTORY_OTEL_HEADERS" not in got, "a header value rode tmux"
    assert SENTINEL not in got, got.get(SENTINEL)


def _run(argv: list[str], env: dict[str, str], out: Path) -> dict[str, bytes]:
    out.mkdir(parents=True, exist_ok=True)
    result = subprocess.run(
        argv,
        env=env,
        capture_output=True,
        timeout=10,
        check=False,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"probe exit {result.returncode}\n"
            f"stdout:\n{result.stdout.decode(errors='replace')}\n"
            f"stderr:\n{result.stderr.decode(errors='replace')}"
        )
    return _read_child(out)


def _pane(home: Path, tmp: Path, overlays: list[tuple[str, str]]) -> dict[str, str]:
    """The environment tmux -e would give the pane, plus one ambient sentinel.

    The settings come only from the recorded ``-e`` pairs. Copying the launcher's
    own values would hide a pair that dropped or altered them. ``-i`` must remove
    the sentinel; inheriting the pane would keep it.
    """

    env = {
        "PATH": SYSTEM_PATH,
        "HOME": str(home),
        "TMPDIR": str(tmp),
        "LANG": "C.UTF-8",
        "LC_ALL": "C.UTF-8",
        SENTINEL: SENTINEL_VALUE,
    }
    for key, value in overlays:
        assert key != "FACTORY_OTEL_HEADERS" and HEADER_SECRET not in value, (key, value)
        env[key] = value
    resolved = shutil.which("env", path=env["PATH"])
    if resolved != SYSTEM_ENV:
        raise AssertionError(f"pane env is {resolved}, not {SYSTEM_ENV}")
    return env


def _tmux_pairs(items: list[bytes]) -> list[tuple[str, str]]:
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
    return pairs


def _load_lane_prefix(
    home: Path,
    tmp: Path,
    headers: str,
) -> tuple[str, list[tuple[str, str]]]:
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
    env = base_env(home, TMPDIR=str(tmp), HARNESS=str(HARNESS))
    env.update(_settings(headers))
    env["PREFIX_OUT"] = str(prefix_path)
    env["ARRAY_OUT"] = str(array_path)
    result = subprocess.run(
        ["/bin/bash", "-c", script],
        env=env,
        cwd=str(REPO),
        capture_output=True,
        timeout=10,
        check=False,
    )
    if result.returncode != 0:
        detail = result.stderr.decode(errors="replace") + result.stdout.decode(errors="replace")
        raise AssertionError(f"factory_otel_env failed\n{detail}")
    prefix = prefix_path.read_bytes().decode("utf-8")
    raw = array_path.read_bytes()
    items = [item for item in raw.split(b"\0") if item]
    return prefix, _tmux_pairs(items)


def _invoke_lane(
    prefix: str,
    overlays: list[tuple[str, str]],
    *,
    home: Path,
    tmp: Path,
    probe: Path,
    out: Path,
) -> dict[str, bytes]:
    # The pane shell receives the prefix text as the body of bash -c, which is
    # what `bash -c "$FACTORY_OTEL_ENV_PREFIX <probe>"` does. The inner shell
    # parses the prefix's quotes; this process does not expand ${NAME}.
    script = f"{prefix} {shlex.quote(str(probe))} {shlex.quote(str(out))}"
    return _run(["/bin/bash", "-c", script], _pane(home, tmp, overlays), out)


@pytest.mark.parametrize("headers", _HEADER_VALUES, ids=_HEADER_IDS)
def test_lane_prefix_delivers_header_bytes(headers: str, tmp_path: Path) -> None:
    """A7. The lane prefix delivers every FACTORY_OTEL_* value byte for byte.

    ``factory_otel_env`` is sourced from the harness shell library. The pane
    receives the ``-e`` values that array carries, then runs the prefix with the
    probe appended. ``-i`` keeps the ambient sentinel out of the child.
    """

    _system_env()
    home = tmp_path / "home"
    home.mkdir()
    probe = tmp_path / "probe"
    _write_probe(probe)
    prefix, overlays = _load_lane_prefix(home, tmp_path / "lane", headers)
    got = _invoke_lane(
        prefix,
        overlays,
        home=home,
        tmp=tmp_path / "pane",
        probe=probe,
        out=tmp_path / "child",
    )
    _assert_child(got, headers)


def _assignment(arg: str) -> bool:
    name, sep, _value = arg.partition("=")
    if not sep or not name or name.startswith("-"):
        return False
    return all(character.isalnum() or character == "_" for character in name)


def _env_options(words: list[str], shown: str) -> list[str]:
    """Arguments of a leading ``env -S`` invocation, excluding the utility."""

    body = words[1:] if words[:1] == ["exec"] else words
    if not body or Path(body[0]).name != "env":
        raise AssertionError("seat window command does not lead with the env prefix: " + shown)
    args = body[1:]
    index = 0
    while index < len(args):
        arg = args[index]
        if arg == "--":
            index += 1
            break
        if arg in _ENV_FLAGS or arg in _ENV_LONG_FLAGS:
            index += 1
            continue
        if arg in _ENV_WITH_ARG or arg in _ENV_LONG_WITH_ARG:
            if index + 1 >= len(args):
                break
            index += 2
            continue
        if any(arg.startswith(name + "=") for name in _ENV_LONG_WITH_ARG):
            index += 1
            continue
        if len(arg) > 2 and arg.startswith("-") and not arg.startswith("--") and arg[1] in "CPSu":
            index += 1
            continue
        if _assignment(arg):
            index += 1
            continue
        break
    options = args[:index]
    uses_split = any(
        option == "-S"
        or option.startswith("-S")
        or option == "--split-string"
        or option.startswith("--split-string=")
        for option in options
    )
    if not uses_split:
        raise AssertionError("seat env prefix does not use -S: " + shown)
    return options


def _exec_env_segment(words: list[str], shown: str) -> list[str]:
    """The one top-level ``exec env`` segment, after a shlex split.

    ``&&`` inside quotes is already one word, so splitting the words on ``&&``
    is the top-level `` && `` split. The socket ``env`` before the pane pipe is
    not this segment.
    """

    segments: list[list[str]] = []
    current: list[str] = []
    for word in words:
        if word == "&&":
            segments.append(current)
            current = []
            continue
        current.append(word)
    segments.append(current)
    found = [
        segment
        for segment in segments
        if len(segment) >= 2 and segment[0] == "exec" and Path(segment[1]).name == "env"
    ]
    if len(found) != 1:
        raise AssertionError("seat command does not contain exactly one exec env segment: " + shown)
    return found[0]


def _command_words(remainder: list[str]) -> tuple[tuple[str, ...], str]:
    if not remainder:
        return (), ""
    if len(remainder) == 1:
        command = remainder[0]
        try:
            return tuple(shlex.split(command)), command
        except ValueError as error:
            raise AssertionError(
                f"seat window command is not a shell command: {error}; {command[:300]!r}"
            ) from error
    return tuple(remainder), " ".join(remainder)


def _windows(argv: list[str]) -> list[_Window]:
    args = argv[1:]
    index = 0
    while index < len(args):
        token = args[index]
        if token in {"-L", "-S", "-f"} and index + 1 < len(args):
            index += 2
            continue
        if token == "--":
            index += 1
            break
        break
    groups: list[list[str]] = []
    current: list[str] = []
    for arg in args[index:]:
        if arg == ";":
            if current:
                groups.append(current)
                current = []
            continue
        current.append(arg)
    if current:
        groups.append(current)
    found = []
    for group in groups:
        if not group or group[0] not in {"new-session", "new-window"}:
            continue
        name, pairs, words, shown = _window_command(group[1:])
        found.append((name, pairs, words, shown))
    return found


def _window_command(
    args: list[str],
) -> tuple[str, tuple[tuple[str, str], ...], tuple[str, ...], str]:
    name = ""
    pairs: list[tuple[str, str]] = []
    index = 0
    while index < len(args):
        arg = args[index]
        if arg == "--":
            index += 1
            break
        if arg.startswith("-") and arg != "-":
            if arg in _WINDOW_WITH_ARG and index + 1 < len(args):
                value = args[index + 1]
                index += 2
                if arg == "-n":
                    name = value
                elif arg == "-e":
                    key, sep, item = value.partition("=")
                    if not sep or not key:
                        raise AssertionError(f"tmux -e is not NAME=value: {value!r}")
                    pairs.append((key, item))
                continue
            index += 1
            continue
        break
    words, shown = _command_words(args[index:])
    return name, tuple(pairs), words, shown


def _recorded_windows(log: Path) -> list[_Window]:
    if not log.is_file():
        raise AssertionError("tmux recorder wrote no window commands")
    found = []
    for line in log.read_text(encoding="utf-8").splitlines():
        if line.strip():
            found.extend(_windows(json.loads(line)))
    return found


def _install_recorder(binary: Path, log: Path) -> None:
    write_executable(
        binary / "tmux",
        "#!" + sys.executable + "\n"
        "import json, sys\n"
        "from pathlib import Path\n"
        f"log = Path({str(log)!r})\n"
        "log.parent.mkdir(parents=True, exist_ok=True)\n"
        "with log.open('a', encoding='utf-8') as handle:\n"
        "    handle.write(json.dumps(sys.argv) + '\\n')\n"
        "args = sys.argv[1:]\n"
        "index = 0\n"
        "while index < len(args):\n"
        "    if args[index] in {'-L', '-S', '-f'} and index + 1 < len(args):\n"
        "        index += 2\n"
        "        continue\n"
        "    if args[index] == '--':\n"
        "        index += 1\n"
        "        break\n"
        "    break\n"
        "command = args[index] if index < len(args) else ''\n"
        "raise SystemExit(1 if command == 'has-session' else 0)\n",
    )


def _seat_layout(tmp: Path) -> dict[str, Path | dict[str, str]]:
    home = tmp / "home"
    home.mkdir(parents=True)
    work = tmp / "work"
    work.mkdir()
    socket = tmp / "tmux"
    socket.mkdir()
    repo = git_repo(tmp / "source")
    binary = tmp / "bin"
    binary.mkdir()
    log = tmp / "tmux-argv.jsonl"
    _install_recorder(binary, log)
    write_executable(
        binary / "agy",
        "#!" + sys.executable + "\n"
        "import sys\n"
        "if '--help' in sys.argv:\n"
        "    print('--settings --mode')\n"
        "raise SystemExit(0)\n",
    )
    write_executable(
        binary / "codex",
        "#!" + sys.executable + "\nraise SystemExit(0)\n",
    )
    env = base_env(home, TMPDIR=str(work))
    env["PATH"] = f"{binary}{os.pathsep}{SYSTEM_PATH}"
    env["FACTORY_TMUX"] = str(binary / "tmux")
    env["TMUX_TMPDIR"] = str(socket)
    env["FACTORY_SEAT_BILLING"] = "plan"
    for role in ("VALIDATOR", "ORCHESTRATOR", "CODER", "TESTER"):
        env[f"FACTORY_{role}_AGENT"] = "agy" if role == "ORCHESTRATOR" else "codex"
        env[f"FACTORY_{role}_MODEL"] = ""
        env[f"FACTORY_{role}_EFFORT"] = ""
    return {"home": home, "repo": repo, "runs": tmp / "runs", "log": log, "env": env}


@pytest.mark.parametrize("headers", _HEADER_VALUES, ids=_HEADER_IDS)
def test_seat_prefix_delivers_header_bytes(
    headers: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A7. Each coordinator seat prefix delivers the header bytes through real env.

    ``run_record.start`` is the public launcher. A tmux recorder keeps the window
    command and its ``-e`` pairs and does not run them. The prefix is the single
    ``exec env`` segment after ``&&``. ``/usr/bin/env`` runs that segment with the
    probe in place of the seat utility. The pane environment is the recorded
    ``-e`` values plus the ambient sentinel. A lifecycle watcher is stopped
    before the test returns.
    """

    _system_env()
    layout = _seat_layout(tmp_path)
    home = layout["home"]
    assert isinstance(home, Path)
    apply_env(
        monkeypatch,
        {
            **layout["env"],
            **_settings(headers),
            SENTINEL: SENTINEL_VALUE,
        },
    )
    runs = layout["runs"]
    assert isinstance(runs, Path)
    repo = layout["repo"]
    assert isinstance(repo, Path)
    root: Path | None = None
    try:
        root = run_record.create(runs, "prefix", repo, b"Deliver the telemetry header unchanged.\n")
        run_record.start(runs, "prefix")
        log = layout["log"]
        assert isinstance(log, Path)
        recorded = _recorded_windows(log)
        by_role: dict[str, list[tuple[tuple[tuple[str, str], ...], tuple[str, ...], str]]] = {}
        for name, pairs, words, shown in recorded:
            if name in SEAT_ROLES:
                by_role.setdefault(name, []).append((pairs, words, shown))
        assert set(by_role) == set(SEAT_ROLES), sorted(by_role)
        probe = tmp_path / "probe"
        _write_probe(probe)
        for role, commands in by_role.items():
            for pairs, words, shown in commands:
                segment = _exec_env_segment(list(words), shown)
                options = _env_options(segment, shown)
                got = _run(
                    [SYSTEM_ENV, *options, str(probe), str(tmp_path / "child" / role)],
                    _pane(home, tmp_path / "pane", list(pairs)),
                    tmp_path / "child" / role,
                )
                _assert_child(got, headers)
    finally:
        if root is not None:
            stop_watchers(root)
