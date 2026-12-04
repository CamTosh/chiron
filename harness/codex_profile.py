"""The Codex lane's sandbox profile: the workspace, the lane's .git, and the operator's Kinbase.

Kinbase (`kb`) opens its SQLite stores and its sign-in lock for writing on every call, so in
Codex's workspace sandbox it failed ("Operation not permitted", d07-kit 2026-12-02). Only the
paths Kinbase's own config names are added, and only those that exist: its company cache and
personal data folders, and the sign-in lock. A token refresh writes a temp file in the config
folder and renames it over oidc.json, so that folder is writable too, with every other entry
in it (keys, secrets, config.toml) and the names kb trusts there pinned read-only. A path is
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


# Files kb trusts by fixed name in its config folder (kinbase config.rs/oidc.rs): pinned
# read-only even before they exist, so a lane cannot plant one.
KINBASE_TRUSTED = ("config.toml", "client.key", "maintainer.key", "steward-client.key",
                   "steward-cache")
# What a token refresh rewrites: a .tmp-* file renamed over oidc.json, under oidc.lock.
KINBASE_SESSION = ("oidc.json", "oidc.lock")


def kinbase_grants(environ: Mapping[str, str]) -> list[tuple[Path, str]]:
    found = kinbase_paths(environ)
    lock = next((path for path in found if path.name == "oidc.lock"), None)
    if lock is None:
        return [(path, "write") for path in found]
    # A refresh creates and renames files in the config folder, so the folder is writable and
    # every other entry in it (keys, secrets, config) is pinned read-only.
    config_dir = lock.parent
    stores = [path for path in found if path != lock]
    names = {entry.name for entry in config_dir.iterdir()} | set(KINBASE_TRUSTED)
    pinned = sorted(config_dir / name for name in names
                    if name not in KINBASE_SESSION and not name.startswith(".tmp-")
                    and config_dir / name not in stores)
    return ([(path, "write") for path in stores] + [(config_dir, "write")]
            + [(path, "read") for path in pinned])


def profile(environ: Mapping[str, str]) -> str:
    # A JSON string literal is a valid TOML basic string; ensure_ascii=False keeps characters
    # outside the BMP whole (TOML refuses the surrogate pairs JSON would escape them to).
    extra = "".join(f",{json.dumps(str(path), ensure_ascii=False)}=\"{mode}\""
                    for path, mode in kinbase_grants(environ))
    return f'permissions.factory-lane={{extends=":workspace",filesystem={{{BASE}{extra}}}}}'


if __name__ == "__main__":
    sys.stdout.write(profile(os.environ))
