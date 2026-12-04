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


def _signing_host(tmp_path: Path) -> Path:
    signing = tmp_path / "signing.gitconfig"
    # gpg.program=/bin/false: any signing attempt fails, as a pinentry nobody answers would.
    signing.write_text("[commit]\n\tgpgsign = true\n[tag]\n\tgpgsign = true\n"
                       "[gpg]\n\tprogram = /bin/false\n")
    return signing


def test_a_launched_lane_repository_commits_and_tags_on_a_signing_host(tmp_path: Path) -> None:
    """The real launcher (Lanes fixture, stub tmux) launches a coder lane on a host whose
    global config signs every commit and tag. The lane's own commit and annotated tag, made
    with that host config and nothing else, must succeed.

    Falsifier: the launcher leaves the lane repository to inherit the host's signing, so the
    lane's commit runs gpg (here /bin/false; on a real host, a passphrase prompt)."""
    from tests.test_lane_controls import Lanes

    lanes = Lanes(tmp_path / "factory")
    signing = _signing_host(tmp_path)
    host = {"GIT_CONFIG_GLOBAL": str(signing), "GIT_CONFIG_NOSYSTEM": "1"}
    launched = lanes.lane("coder", env=host)
    assert launched.returncode == 0, launched.stdout + launched.stderr
    lane = lanes.clone("coder")
    # The lane's own git: the host config only. No GIT_CONFIG_* overrides (the test session
    # sets gpgsign=false through them), no -c signing flags.
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(tmp_path), **host}
    identity = ["-c", "user.name=Lane", "-c", "user.email=lane@example.invalid"]

    def git(repo: Path, *argv: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(["git", "-C", str(repo), *identity, *argv], env=env,
                              capture_output=True, text=True)

    # Control: the simulated host refuses an ordinary repository's unsignable commit.
    control = tmp_path / "ordinary"
    assert git(tmp_path, "init", "-q", str(control)).returncode == 0
    assert git(control, "commit", "--allow-empty", "-qm", "x").returncode != 0

    (lane / "lane-work.txt").write_text("work\n")
    assert git(lane, "add", "lane-work.txt").returncode == 0
    committed = git(lane, "commit", "-qm", "lane work")
    assert committed.returncode == 0, committed.stderr
    tagged = git(lane, "tag", "-a", "lane-checkpoint", "-m", "checkpoint")
    assert tagged.returncode == 0, tagged.stderr
    kind = git(lane, "cat-file", "-t", "lane-checkpoint")
    assert kind.stdout.strip() == "tag"  # annotated, so tag.gpgsign applied to it
