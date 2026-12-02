"""Whether a run's start commit is the tip of the branch its checkout follows.

A run pins the target checkout's HEAD (``harness/run_record.py create``). When that checkout's
branch is behind its upstream, the run is built on a base the team has already replaced, and
nobody notices until work has been done on it: on 2026-12-02 a run started from a stale local
``dev`` had to be stopped and restarted from ``origin/dev``.

This reads the upstream's tip without fetching or changing anything in the checkout, and says
how the pinned commit relates to it:

- ``current``: the same commit; ``ahead``: the tip is an ancestor (local commits on top);
- ``behind`` / ``diverged``: the run would start from an old base (``STALE``);
- ``detached`` / ``no-upstream``: a base chosen explicitly, with nothing to compare against;
- ``unchecked``: neither the remote nor a remote-tracking ref could be read.

When the remote cannot be reached, the local remote-tracking ref stands in for it and the
report says so (``compared``); that ref is only as fresh as the checkout's last fetch.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from typing import Any

from factory_runtime.host_git import HostGitError, run_host_git

STALE = ("behind", "diverged")
#: The transports an upstream may use; ``ext::`` and other helpers never run.
PROTOCOLS = "https:ssh:git:file"


def _git(repository: Path, *arguments: str) -> str | None:
    """Stdout of one closed-environment Git read, or None when it fails."""
    try:
        return run_host_git(repository, list(arguments), timeout=30).decode().strip()
    except HostGitError:
        return None


def _remote_tip(url: str, ref: str, timeout: float) -> tuple[str | None, str]:
    """The remote's commit for ``ref``, read outside the checkout with the operator's own
    credentials (a private remote needs them), or None and why not."""
    if url.startswith("-"):
        return None, f"remote URL {url!r} is not a URL"
    environment = {**os.environ, "GIT_TERMINAL_PROMPT": "0", "GIT_ALLOW_PROTOCOL": PROTOCOLS}
    try:
        done = subprocess.run(["git", "ls-remote", "--exit-code", url, ref], cwd="/",
                              env=environment, capture_output=True, text=True,
                              timeout=timeout, check=False)
    except (OSError, subprocess.TimeoutExpired) as error:
        return None, str(error)[:300]
    words = done.stdout.split()
    if done.returncode or not words:
        return None, (done.stderr.strip() or f"git ls-remote exited {done.returncode}")[:300]
    return words[0], ""


def check(repository: Path, commit: str, *, timeout: float = 20) -> dict[str, Any]:
    """How ``commit`` (the checkout's HEAD) relates to its branch's upstream tip."""
    branch = _git(repository, "symbolic-ref", "-q", "--short", "HEAD")
    if not branch:
        return {"state": "detached"}
    remote = _git(repository, "config", "--get", f"branch.{branch}.remote")
    merge = _git(repository, "config", "--get", f"branch.{branch}.merge")
    if not remote or not merge or remote == ".":
        return {"state": "no-upstream", "branch": branch}
    upstream = f"{remote}/{merge.removeprefix('refs/heads/')}"
    report: dict[str, Any] = {"branch": branch, "upstream": upstream}
    url = _git(repository, "config", "--get", f"remote.{remote}.url")
    tip, error = _remote_tip(url, merge, timeout) if url else (None, f"{remote} has no URL")
    if tip is None:
        report.update(remote_error=error, compared=f"refs/remotes/{upstream}")
        tip = _git(repository, "rev-parse", "--verify", "-q", f"refs/remotes/{upstream}^{{commit}}")
        if not tip:
            return {**report, "state": "unchecked"}
    report["upstream_commit"] = tip
    if tip == commit:
        state = "current"
    elif _git(repository, "cat-file", "-e", f"{tip}^{{commit}}") is None:
        state = "behind"  # the checkout has never fetched the upstream's tip
    elif _git(repository, "merge-base", "--is-ancestor", tip, commit) is not None:
        state = "ahead"
    elif _git(repository, "merge-base", "--is-ancestor", commit, tip) is not None:
        state = "behind"
    else:
        state = "diverged"
    return {**report, "state": state}


def refusal(report: dict[str, Any], repository: Path, commit: str) -> str:
    """Why a stale base is refused, and the two ways forward."""
    return (f"{repository} is on {report['branch']} at {commit[:12]}, but {report['upstream']} "
            f"is at {report['upstream_commit'][:12]} ({report['state']}), so the run would "
            f"start from an old base. Update the checkout (git -C {repository} pull --ff-only, "
            "or check out the commit the run should start from) and launch again, or pass "
            f"--allow-stale-base to start from {commit[:12]} anyway")
