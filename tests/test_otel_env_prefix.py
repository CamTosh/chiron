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

from pathlib import Path

import pytest

from tests.otel_observe import observe_coordinator_start, stop_watchers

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
    try:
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
    finally:
        stop_watchers(root)
