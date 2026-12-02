"""lane_reads — what a Cursor lane may read outside its own clone.

Input separation means the Tester never sees the implementation and the Coder never sees the
tests. Separate clones do not give that by themselves: Cursor's sandbox ordinarily confines
writes but lets every command and every file read reach the whole disk. On 2026-12-02 a Tester
read a file from the user's own checkout of the target. Cursor's per-workspace
``.cursor/sandbox.json`` can confine reads too (``readBoundary: "workspace"``; measured on
cursor-agent 2026.11.30, file tool and shell both refused). Under that boundary Cursor itself
keeps the system and the usual toolchain folders readable (``~/.local/bin``, ``~/.cargo``,
``~/.nvm``, ``~/.local/share/pnpm``, ``~/.cache/node`` and the like), but nothing else in HOME.

So a lane is given its own clone plus what its tools need: every PATH directory under HOME with
its install prefix's ``lib``, a few package-manager files Cursor does not list, and any paths
the operator names in ``FACTORY_LANE_READ_PATHS``. None of them may hold, or sit inside, the
target checkout, the run records or another agent's state; a derived path that would is left
out, and an operator path that would is refused.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from pathlib import Path

#: Package-manager files and caches Cursor's own read list leaves out.
HOME_EXTRAS = (".npmrc", ".npm", ".yarnrc.yml", ".bun", ".gitconfig", ".cache/uv",
               ".local/share/uv")
#: Other agents' state under HOME: sessions there hold the other seats' work.
AGENT_STATE = (".claude", ".codex", ".gemini", ".cursor", ".factory")


def _overlaps(path: Path, protected: Path) -> bool:
    return path == protected or path in protected.parents or protected in path.parents


def read_paths(environ: Mapping[str, str]) -> list[str]:
    """The paths outside its clone a Cursor lane may read; ValueError for an operator path
    that would expose a protected one."""
    home = Path(environ.get("HOME") or Path.home()).resolve()
    protected = [home / name for name in AGENT_STATE]
    protected += [Path(environ[name]).resolve() for name in
                  ("FACTORY_WORKDIR", "FACTORY_RUNS_ROOT", "FACTORY_CONTROL_ROOT")
                  if environ.get(name)]
    derived: list[Path] = []
    for entry in environ.get("PATH", "").split(os.pathsep):
        directory = Path(entry)
        if directory.is_absolute() and home in directory.resolve().parents:
            derived.append(directory.resolve())
            if directory.name == "bin":
                derived.append(directory.resolve().parent / "lib")
    derived += [home / name for name in HOME_EXTRAS]
    chosen: list[str] = []
    for path in derived:
        if path.exists() and not any(_overlaps(path, p) for p in protected):
            chosen.append(str(path))
    for entry in filter(None, environ.get("FACTORY_LANE_READ_PATHS", "").split(os.pathsep)):
        path = Path(entry)
        if not path.is_absolute():
            raise ValueError(f"FACTORY_LANE_READ_PATHS entry is not absolute: {entry}")
        hit = next((p for p in protected if _overlaps(path.resolve(), p)), None)
        if hit is not None:
            raise ValueError(f"FACTORY_LANE_READ_PATHS entry {entry} would let the lane read "
                             f"{hit}; name a narrower path")
        chosen.append(str(path.resolve()))
    return list(dict.fromkeys(chosen))


def cursor_sandbox(environ: Mapping[str, str]) -> str:
    """The lane's ``.cursor/sandbox.json``: writes and reads confined to its clone, plus
    ``read_paths``."""
    return json.dumps({"type": "workspace_readwrite", "readBoundary": "workspace",
                       "additionalReadPaths": read_paths(environ)}, indent=1)
