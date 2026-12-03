"""The Codex lane's sandbox profile: the workspace, the lane's .git, and the operator's Kinbase.

Kinbase (`kb`) opens its SQLite stores and its sign-in lock for writing on every call, so in
Codex's workspace sandbox it failed ("Operation not permitted", d07-kit 2026-12-02). Only the
paths Kinbase's own config names are added, and only those that exist: its company cache and
personal data folders, and the sign-in lock file (not the folder holding the token). A path is
refused unless it is a Kinbase-named folder strictly below HOME, so a config naming HOME or
~/.config cannot open more. Without a Kinbase config the profile is exactly the old one.
"""

from __future__ import annotations

import json
import os
import sys
import tomllib
from collections.abc import Mapping
from pathlib import Path

BASE = '":workspace_roots"={".git"="write"}'


def kinbase_paths(environ: Mapping[str, str]) -> list[Path]:
    home = Path(environ.get("HOME") or Path.home()).resolve()
    # The lane runs `env -i HOME=...`, so the kb inside it reads HOME/.config, never
    # XDG_CONFIG_HOME: derive the config folder the same way.
    config_dir = (home / ".config/kinbase").resolve()
    try:
        config = tomllib.loads((config_dir / "config.toml").read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError):
        return []
    tables = [config.get("company"), config.get("personal")]
    named = [table.get(key) if isinstance(table, dict) else None
             for table, key in zip(tables, ("cache_root", "data_root"), strict=True)]
    found = []
    for value in named:
        if not isinstance(value, str) or not value:
            continue
        path = Path(value).expanduser().resolve()
        below = path.relative_to(home).parts if path.is_relative_to(home) else ()
        # Never the folder holding the sign-in token, nor anything containing it.
        if config_dir.is_relative_to(path):
            continue
        if path.is_dir() and below and any("kinbase" in part for part in below):
            found.append(path)
    lock = (config_dir / "oidc.lock").resolve()
    if lock.is_file() and lock.is_relative_to(home) and "kinbase" in lock.parent.name:
        found.append(lock)
    return found


def profile(environ: Mapping[str, str]) -> str:
    # A JSON string literal is a valid TOML basic string; ensure_ascii=False keeps characters
    # outside the BMP whole (TOML refuses the surrogate pairs JSON would escape them to).
    extra = "".join(f",{json.dumps(str(path), ensure_ascii=False)}=\"write\""
                    for path in kinbase_paths(environ))
    return f'permissions.factory-lane={{extends=":workspace",filesystem={{{BASE}{extra}}}}}'


if __name__ == "__main__":
    sys.stdout.write(profile(os.environ))
