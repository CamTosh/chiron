"""What a Cursor lane may read outside its clone: toolchains, never the target or run state."""

import os
from pathlib import Path

import pytest

from harness import lane_reads


@pytest.fixture
def home(tmp_path: Path) -> Path:
    for name in (".local/bin", ".local/lib", ".codex/bin", "Code/target/node_modules/.bin",
                 "Code/target/.factory/runs"):
        (tmp_path / name).mkdir(parents=True)
    (tmp_path / ".npmrc").write_text("registry")
    return tmp_path


def environ(home: Path, **extra: str) -> dict[str, str]:
    path = [home / ".local/bin", home / "Code/target/node_modules/.bin", home / ".codex/bin",
            Path("/usr/bin")]
    return {"HOME": str(home), "PATH": os.pathsep.join(map(str, path)),
            "FACTORY_WORKDIR": str(home / "Code/target"),
            "FACTORY_RUNS_ROOT": str(home / "Code/target/.factory/runs"), **extra}


def test_toolchains_are_readable_and_the_target_and_agent_state_are_not(home):
    assert lane_reads.read_paths(environ(home)) == [
        str(home / ".local/bin"), str(home / ".local/lib"), str(home / ".npmrc")]


@pytest.mark.parametrize("named, refused", [("Code", True), (".codex", True),
                                            ("relative/path", True), (".local/lib", False)])
def test_operator_read_paths_may_not_expose_protected_ones(home, named, refused):
    entry = named if named.startswith("relative") else str(home / named)
    extra = environ(home, FACTORY_LANE_READ_PATHS=entry)
    if refused:
        with pytest.raises(ValueError, match="FACTORY_LANE_READ_PATHS"):
            lane_reads.read_paths(extra)
    else:
        assert str(home / named) in lane_reads.read_paths(extra)
