"""Factory-internal commits never ask for a signing passphrase, whatever the host's git config.

Regression (2026-12): a host commit.gpgsign made the projection commit open pinentry, which
froze lanes and took over the operator's terminal."""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

HARNESS = Path(__file__).resolve().parent.parent / "harness"


def test_projection_commits_on_a_host_that_signs_every_commit(tmp_path: Path) -> None:
    signing = tmp_path / "gitconfig"
    # gpg.program=false: any signing attempt fails the commit, as a pinentry nobody answers would.
    signing.write_text("[commit]\n\tgpgsign = true\n[tag]\n\tgpgsign = true\n"
                       "[gpg]\n\tprogram = false\n")
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(tmp_path),
           "GIT_CONFIG_GLOBAL": str(signing), "GIT_CONFIG_NOSYSTEM": "1",
           "FACTORY_PYTHON": sys.executable}
    src = tmp_path / "src"
    src.mkdir()
    (src / "impl.py").write_text("x = 1\n")
    (src / ".factory").mkdir()
    (src / ".factory/projection.conf").write_text("coder-exclude: tests\n")
    for argv in (["init", "-q", "-b", "main"], ["add", "."],
                 ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false",
                  "commit", "-qm", "base"]):
        subprocess.run(["git", *argv], cwd=src, env=env, check=True)
    sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=src, env=env, check=True,
                         capture_output=True, text=True).stdout.strip()
    env["HARNESS_PROJECTION_CONF"] = str(src / ".factory/projection.conf")
    result = subprocess.run(["bash", str(HARNESS / "projection.sh"), "coder", str(src), sha,
                             str(tmp_path / "ws")], cwd=tmp_path, env=env,
                            capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_lane_repositories_turn_signing_off() -> None:
    launcher = (HARNESS / "tmux_lane.sh").read_text()
    assert 'config commit.gpgsign false' in launcher and 'config tag.gpgsign false' in launcher
