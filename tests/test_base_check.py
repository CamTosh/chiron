"""A run is not started from a checkout whose branch is behind its upstream.

Real Git throughout: an upstream repository, a checkout cloned from it over file://, and
run_record.create pinning the checkout's HEAD exactly as harness/factory.sh does.
"""

import json
import subprocess
from pathlib import Path

import pytest

from harness import run_record


def git(directory: Path, *arguments: str) -> str:
    return subprocess.run(["git", "-C", str(directory), "-c", "user.name=t",
                           "-c", "user.email=t@t", *arguments],
                          check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def checkout(tmp_path: Path) -> tuple[Path, Path]:
    upstream = tmp_path / "upstream"
    upstream.mkdir()
    git(upstream, "init", "-q", "-b", "dev")
    git(upstream, "commit", "-q", "--allow-empty", "-m", "one")
    clone = tmp_path / "checkout"
    subprocess.run(["git", "clone", "-q", f"file://{upstream}", str(clone)], check=True)
    return upstream, clone


def start(tmp_path: Path, clone: Path, **options: bool) -> dict:
    root = run_record.create(tmp_path / "runs", "run", clone, b"task", **options)
    return json.loads((root / "harness.json").read_text())["base_check"]


@pytest.mark.parametrize("change, state", [
    ("none", "current"), ("local commit", "ahead"), ("own branch", "no-upstream")])
def test_a_base_at_or_past_its_upstream_starts(tmp_path, checkout, change, state):
    _, clone = checkout
    if change == "local commit":
        git(clone, "commit", "-q", "--allow-empty", "-m", "local")
    if change == "own branch":
        git(clone, "switch", "-q", "-c", "chosen-base")
    assert start(tmp_path, clone)["state"] == state


def test_a_base_behind_its_upstream_is_refused_until_updated_or_allowed(tmp_path, checkout):
    upstream, clone = checkout
    git(upstream, "commit", "-q", "--allow-empty", "-m", "two")  # the checkout never fetched it
    with pytest.raises(ValueError, match=r"dev is at .* \(behind\).*pull --ff-only.*"
                                         r"--allow-stale-base"):
        start(tmp_path, clone)
    assert not (tmp_path / "runs" / "run").exists()
    allowed = start(tmp_path, clone, allow_stale_base=True)
    assert (allowed["state"], allowed["allowed_stale"]) == ("behind", True)
    assert allowed["upstream_commit"] == git(upstream, "rev-parse", "HEAD")


def test_an_unreachable_remote_falls_back_to_the_tracking_ref(tmp_path, checkout, capsys):
    upstream, clone = checkout
    git(clone, "remote", "set-url", "origin", f"file://{tmp_path}/gone")
    report = start(tmp_path, clone)
    assert (report["state"], report["compared"]) == ("current", "refs/remotes/origin/dev")
    assert "could not read origin/dev" in capsys.readouterr().err
