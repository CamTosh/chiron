"""Reclaim only validation workspaces declared disposable before execution."""
from __future__ import annotations

import os
import re
import shutil
import stat
import sys
from pathlib import Path
from typing import Any

from factory_runtime.storage import _active, _json_record, _name, run_storage_lock


def _directory(path: Path) -> os.stat_result:
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or os.path.ismount(path):
        raise ValueError("workspace is not an ordinary directory")
    return info


def _check_mounts(root: Path) -> None:
    if sys.platform == "linux":
        # A same-device bind mount is not detected by os.path.ismount.
        def decode(field: str) -> str:
            return re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), field)

        with Path("/proc/self/mountinfo").open(encoding="utf-8", errors="surrogateescape") as rows:
            for row in rows:
                mount = Path(decode(row.split(" ")[4]))
                if mount.is_relative_to(root):
                    raise ValueError("workspace contains a mount")


def _measure(root: Path, device: int) -> int:
    """Reject mounts and unexpected durable state; links are unlinked, not read."""
    total = 0
    with os.scandir(root) as children:
        for entry in children:
            info = entry.stat(follow_symlinks=False)
            path = Path(entry.path)
            if (entry.name in {".git", ".kin", ".factory", ".kindex", "preserved-kindex"}
                    or info.st_dev != device):
                raise ValueError("workspace contains protected state or crosses a filesystem")
            if stat.S_ISDIR(info.st_mode):
                if os.path.ismount(path):
                    raise ValueError("workspace contains a mount")
                total += _measure(path, device)
            elif stat.S_ISREG(info.st_mode):
                total += info.st_size
            elif not stat.S_ISLNK(info.st_mode):
                raise ValueError("workspace contains a special file")
    return total


def _validation(root: Path, result_dir: Path, *, apply: bool) -> dict[str, Any]:
    item: dict[str, Any] = {"validation": result_dir.name, "bytes": 0}
    try:
        _directory(result_dir)
        result = _json_record(result_dir / "result.json")
        ownership = result.get("disposable_candidate")
        if (result.get("run") != root.name or not result.get("finished_at")
                or not isinstance(ownership, dict) or ownership.get("schema") != 1):
            raise ValueError("no completed, explicitly disposable validation receipt")
        if not stat.S_ISREG((result_dir / "output.log").lstat().st_mode):
            raise ValueError("validation output evidence is not a regular file")
        candidate, staged = result_dir / "candidate", result_dir / ".candidate-compacting"
        expected = (ownership.get("device"), ownership.get("inode"))
        if str(candidate) != result.get("candidate_path"):
            raise ValueError("external or mismatched validation workspace")
        paths = [path for path in (candidate, staged) if os.path.lexists(path)]
        if not paths:
            return {**item, "status": "already_absent"}
        if len(paths) != 1:
            raise ValueError("candidate and interrupted compaction both exist")
        selected, = paths
        info = _directory(selected)
        if (info.st_dev, info.st_ino) != expected or info.st_dev != result_dir.stat().st_dev:
            raise ValueError("workspace identity changed")
        _check_mounts(selected)
        item["bytes"] = _measure(selected, info.st_dev)
        if not apply:
            return {**item, "status": "eligible"}
        if not shutil.rmtree.avoids_symlink_attacks:
            raise ValueError("safe directory removal is unavailable")
        # Retain the same identity across interruption. A later invocation will only
        # resume an interrupted removal of this inode, never a replacement candidate.
        if selected == candidate:
            candidate.rename(staged)
        info = _directory(staged)
        if (info.st_dev, info.st_ino) != expected:
            raise ValueError("staged workspace identity changed")
        _check_mounts(staged)
        shutil.rmtree(staged)
        return {**item, "status": "removed"}
    except (ValueError, OSError) as exc:
        return {**item, "status": "retained", "reason": str(exc)}


def compact_run(runs: Path, run: str, *, completed: bool, apply: bool) -> dict[str, Any]:
    """Do not inspect agent repositories or infer disposability from old path names."""
    root = runs.expanduser().resolve(strict=True) / _name(run)
    _directory(root)
    if not completed:
        raise ValueError("--completed is required: confirm all run work is finished and stopped")
    with run_storage_lock(root):
        _active(root)
        terminal = root / "lifecycle-terminal.json"
        if os.path.lexists(terminal) and _json_record(terminal).get("teardown") != "stopped":
            raise ValueError("run teardown is not yet verified")
        validation = root / "validation"
        rows = []
        if os.path.lexists(validation):
            _directory(validation)
            for trial in sorted(validation.iterdir()):
                if re.fullmatch(r"[a-f0-9]{32}", trial.name):
                    rows.append(_validation(root, trial, apply=apply))
        return {
            "run": run,
            "applied": apply,
            "validation_workspaces": rows,
            "apparent_bytes": sum(row["bytes"] for row in rows
                                  if row["status"] in {"eligible", "removed"}),
        }
