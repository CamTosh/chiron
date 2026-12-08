"""Behavioral replacements for retired endgame/promotion shell-structure assertions.

Exercise actual failure paths and a valid path, rather than requiring particular
shell branches, signatures, refusal-event names or a promotion state machine.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from harness import run_record, validate_candidate

REPO = Path(__file__).resolve().parents[1]


@pytest.fixture
def task(tmp_path):
    repository = tmp_path / "source"
    repository.mkdir()
    subprocess.run(["git", "init", "-q", str(repository)], check=True)
    (repository / "value.txt").write_text("actual content\n")
    subprocess.run(["git", "-C", str(repository), "add", "."], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(repository),
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "-qm",
            "fixture",
        ],
        check=True,
    )
    runs = tmp_path / "runs"
    root = run_record.create(runs, "task", repository, b"Check exact content")
    _, record = run_record.load(runs, "task")
    return runs, root, repository, record["resolved_commit"]


def cli_args(task, command):
    runs, _, repository, commit = task
    return [
        "validate_candidate.py",
        "task",
        commit,
        "--runs",
        str(runs),
        "--repo",
        str(repository),
        "--",
        *command,
    ]


def test_validation_requires_real_checks(task):
    runs, root, repository, commit = task
    before = (root / "harness.json").read_bytes()
    with pytest.raises(ValueError, match="actual project test command"):
        validate_candidate.validate(runs, "task", repository, commit, [])
    assert not (root / "validation").exists()
    assert (root / "harness.json").read_bytes() == before


def test_unknown_run_cannot_be_created_or_accepted_by_validation(task):
    runs, _, repository, commit = task
    with pytest.raises(FileNotFoundError):
        validate_candidate.validate(runs, "missing", repository, commit, ["true"])
    assert not (runs / "missing").exists()


def test_factorys_own_timeout_is_a_timeout_not_a_test_failure(task):
    """Falsifier: a check killed by Factory's --timeout is recorded as tests-failed, or with
    the killed child's signal status instead of 124."""
    runs, _, repository, commit = task
    code, attempt = validate_candidate.validate(
        runs, "task", repository, commit, [sys.executable, "-c", "import time; time.sleep(30)"],
        timeout=0.5)
    result = json.loads((attempt / "result.json").read_text())
    assert result["status"] == "tests-timed-out"
    assert code == 124 and result["exit_code"] == 124


def test_a_file_without_execute_permission_is_not_executable_not_failed(task, tmp_path):
    """Falsifier: a check command that cannot be started is recorded as tests-failed."""
    runs, _, repository, commit = task
    script = tmp_path / "not-executable"
    script.write_text("#!/bin/sh\nexit 0\n")
    code, attempt = validate_candidate.validate(runs, "task", repository, commit, [str(script)])
    result = json.loads((attempt / "result.json").read_text())
    assert code == 126 and result["status"] == "command-not-executable"


def test_an_executable_file_of_unrunnable_format_is_not_executable_not_failed(task, tmp_path):
    """An execute bit on bytes no loader accepts: exec fails with ENOEXEC before any test runs.

    The NUL bytes keep a shell fallback from reading it as a script, so whichever way the
    command is started, no check ran. Falsifier: the exec-format error escapes as a crash or
    is recorded as tests-failed / command-not-found."""
    runs, _, repository, commit = task
    binary = tmp_path / "wrong-format"
    binary.write_bytes(b"\x00\x01\x02\x03not a loadable image\x00\xff\xfe")
    binary.chmod(0o755)
    code, attempt = validate_candidate.validate(runs, "task", repository, commit, [str(binary)])
    result = json.loads((attempt / "result.json").read_text())
    assert result["status"] == "command-not-executable"
    assert code == 126 and result["exit_code"] == 126


def test_check_finds_operator_tools_after_factorys_own(task, tmp_path, monkeypatch):
    """The Nix launcher hands endgame Factory's PATH and keeps the operator's as
    FACTORY_OPERATOR_PATH (cargo from rustup or Homebrew lives only there).

    Falsifier: a tool only on the operator's PATH is command-not-found, or the operator's
    copy of a tool shadows the one Factory's PATH already resolves."""
    runs, _, repository, commit = task
    factory_bin, operator_bin = tmp_path / "factory-bin", tmp_path / "operator-bin"
    for directory, tools in ((factory_bin, {"fx-shared": 0}),
                             (operator_bin, {"fx-operator-only": 0, "fx-shared": 9})):
        directory.mkdir()
        for name, status in tools.items():
            (directory / name).write_text(f"#!/bin/sh\nexit {status}\n")
            (directory / name).chmod(0o755)
    monkeypatch.setenv("PATH", os.pathsep.join((str(factory_bin), os.environ["PATH"])))
    monkeypatch.setenv("FACTORY_OPERATOR_PATH", str(operator_bin))
    code, attempt = validate_candidate.validate(
        runs, "task", repository, commit, ["sh", "-c", "fx-operator-only && fx-shared"])
    result = json.loads((attempt / "result.json").read_text())
    assert code == 0 and result["exit_code"] == 0, result


def test_a_shell_reported_missing_tool_is_command_not_found_with_an_explanation(task):
    """`sh -c` exits 127 when the tool it was asked to run does not exist.

    The human's intent: a missing command must not be recorded as a test failure. The result
    carries an explanation; it must not assert a test outcome either way, since no test ran.
    Falsifier: 127 from a shell is recorded as tests-failed, or the result has no error."""
    runs, _, repository, commit = task
    command = ["sh", "-c", "factory-fixture-no-such-tool-9f3c --run-tests"]
    code, attempt = validate_candidate.validate(runs, "task", repository, commit, command)
    result = json.loads((attempt / "result.json").read_text())
    assert code == 127 and result["exit_code"] == 127
    assert result["status"] == "command-not-found"
    error = result.get("error")
    assert isinstance(error, str) and error.strip()
    for claim in ("tests failed", "tests passed", "did not fail"):
        assert claim not in error.lower()


@pytest.mark.skipif(shutil.which("make") is None, reason="make is not installed")
@pytest.mark.parametrize(("recipe", "status"), [
    # prop-431: make reports `make: deno: No such file or directory` and exits 2.
    ("\tfactory-fixture-no-such-tool-9f3c check src", "command-not-found"),
    ("\t$(MAKE) -f $(firstword $(MAKEFILE_LIST)) inner\ninner:\n"
     "\tfactory-fixture-no-such-tool-9f3c check src", "command-not-found"),
    # A check that failed first, then a missing program: a failed check.
    ("\tfalse\n\tfactory-fixture-no-such-tool-9f3c", "tests-failed"),
    # A failure the Makefile itself ignores (`-`) is not why make stopped.
    ("\t-false\n\tfactory-fixture-no-such-tool-9f3c\n\ttrue", "command-not-found"),
    # A path is the candidate's own file: a failed check like any other.
    ("\t./scripts/factory-fixture-missing.sh", "tests-failed"),
    ("\tfalse", "tests-failed"),
    # Through the shell (`cd x && deno test`): the shell's not found, with make's Error 127.
    ("\tcd . && factory-fixture-no-such-tool-9f3c test", "command-not-found"),
    ("\tcd . && exit 3", "tests-failed"),
])
def test_a_tool_make_cannot_find_is_command_not_found_not_a_failed_check(
        task, tmp_path, recipe, status):
    """Falsifier: make's missing-program stop reads as tests-failed (a FAIL against a
    candidate nothing checked), or a check that really failed is excused as a missing tool."""
    runs, _, repository, commit = task
    makefile = tmp_path / "Makefile"
    makefile.write_text("check:\n" + recipe + "\n")
    code, attempt = validate_candidate.validate(
        runs, "task", repository, commit, ["make", "-f", str(makefile), "check"])
    result = json.loads((attempt / "result.json").read_text())
    assert result["status"] == status, (result, (attempt / "output.log").read_text())
    if status == "command-not-found":
        assert code == 127 and result["make_exit_code"] == 2
        assert "factory-fixture-no-such-tool-9f3c" in result["error"]


def _endgame(task, command, env_extra=None):
    runs, _, repository, commit = task
    scratch = runs.parent / "endgame-home"
    scratch.mkdir(exist_ok=True)
    git_config = scratch / "gitconfig"
    git_config.touch()
    env = {
        "PATH": os.environ["PATH"],
        "FACTORY_PYTHON": sys.executable,
        "HOME": str(scratch),
        "PYTHONDONTWRITEBYTECODE": "1",
        "GIT_CONFIG_GLOBAL": str(git_config),
        "GIT_CONFIG_NOSYSTEM": "1",
        **(env_extra or {}),
    }
    return subprocess.run(
        ["bash", str(REPO / "harness/endgame.sh"), "task", commit, "--runs", str(runs),
         "--repo", str(repository), "--", *command],
        env=env, capture_output=True, text=True, timeout=300,
    )


def _summary(stdout):
    return [line for line in stdout.splitlines() if line.startswith(("PASS:", "FAIL:"))]


def test_the_cli_summary_names_command_not_found_for_a_missing_command(task, tmp_path):
    """The operator reads stdout, not result.json. Falsifier: the summary says FAIL without
    the status, or names tests-failed, for a command that does not exist."""
    result = _endgame(task, [str(tmp_path / "nonexistent-command")])
    assert result.returncode != 0, result.stdout + result.stderr
    [line] = _summary(result.stdout)
    assert line.startswith("FAIL: command-not-found"), line
    assert "(exit 127)" in line


def test_a_factory_setup_failure_is_validation_unavailable_not_a_command_status(task, tmp_path):
    """HOME, TMPDIR and PNPM_HOME inside a pnpm workspace: Factory's own preparation fails
    before the check command can run (brief, pr166 item 4), with check command `true`.

    Falsifier: the setup failure is reported as a command status (tests-failed,
    command-not-found ...), or as PASS because `true` would have succeeded."""
    runs, root, _, _ = task
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "pnpm-workspace.yaml").write_text("packages:\n  - '*'\n")
    env = {}
    for name, folder in (("HOME", "home"), ("TMPDIR", "tmp"), ("PNPM_HOME", "pnpm")):
        (workspace / folder).mkdir()
        env[name] = str(workspace / folder)
    git_config = workspace / "home" / ".gitconfig"
    git_config.touch()
    env["GIT_CONFIG_GLOBAL"] = str(git_config)
    result = _endgame(task, ["true"], env)
    assert result.returncode != 0, result.stdout + result.stderr
    [line] = _summary(result.stdout)
    assert line.startswith("FAIL: validation-unavailable"), line
    assert "(exit 70)" in line
    [record] = list((root / "validation").glob("*/result.json"))
    evidence = json.loads(record.read_text())
    assert evidence["status"] == "validation-unavailable" and evidence["exit_code"] == 70


@pytest.mark.parametrize("exit_code", [0, 7, 124, 126, 127])
def test_checks_report_actual_outcome_without_acceptance_or_promotion(task, exit_code):
    runs, root, repository, commit = task
    before = (root / "harness.json").read_bytes()
    code, attempt = validate_candidate.validate(
        runs, "task", repository, commit, [sys.executable, "-c", f"raise SystemExit({exit_code})"]
    )
    result = json.loads((attempt / "result.json").read_text())
    assert code == exit_code and result["exit_code"] == exit_code
    # booking#199: exit 127 (command not found) was recorded as tests-failed.
    # A check that itself exits 124 failed; only Factory's own --timeout is tests-timed-out.
    expected = {0: "tests-passed", 126: "command-not-executable", 127: "command-not-found"}
    assert result["status"] == expected.get(exit_code, "tests-failed")
    assert result["candidate"]["commit"] == commit
    assert (root / "harness.json").read_bytes() == before
    assert not (root / "promotion_verdict.json").exists()
    assert not (root / "run.json").exists()


def test_endgame_failure_retains_evidence_and_never_runs_checks(task, tmp_path):
    runs, root, repository, _ = task
    marker = tmp_path / "executed"
    env = {
        "PATH": os.environ["PATH"],
        "FACTORY_PYTHON": sys.executable,
        "HOME": str(tmp_path),
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    result = subprocess.run(
        [
            "bash",
            str(REPO / "harness/endgame.sh"),
            "task",
            "f" * 40,
            "--runs",
            str(runs),
            "--repo",
            str(repository),
            "--",
            sys.executable,
            "-c",
            f"open({str(marker)!r}, 'w').close()",
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 1 and result.stdout.startswith("FAIL:")
    assert not marker.exists()
    records = list((root / "validation").glob("*/result.json"))
    assert len(records) == 1
    evidence = json.loads(records[0].read_text())
    assert evidence["status"] == "validation-failed" and evidence["error"]
    assert "candidate" not in evidence


def test_validation_usage_failure_has_no_success_verdict(task, monkeypatch, capsys):
    args = cli_args(task, [])[:-1]  # No command separator: no validation attempt is specified.
    monkeypatch.setattr(sys, "argv", args)
    with pytest.raises(SystemExit) as failure:
        validate_candidate.main()
    assert failure.value.code == 2
    output = capsys.readouterr()
    assert "supply a project test command" in output.err and "PASS" not in output.out
    assert not (task[1] / "validation").exists()


def test_result_storage_failure_prevents_success_verdict(task, monkeypatch, capsys):
    original = (task[1] / "harness.json").read_bytes()

    def no_storage(*args):
        raise OSError("fixture result storage unavailable")

    monkeypatch.setattr(validate_candidate, "write_new", no_storage)
    monkeypatch.setattr(sys, "argv", cli_args(task, [sys.executable, "-c", "raise SystemExit(0)"]))
    assert validate_candidate.main() == 70
    output = capsys.readouterr()
    assert "storage unavailable" in output.err and "PASS" not in output.out
    assert (task[1] / "harness.json").read_bytes() == original


@pytest.mark.parametrize(
    "fault",
    ["changed-task", "noncommit", "missing-repository", "escaping-symlink", "missing-command"],
)
def test_failure_paths_cannot_look_like_success(task, tmp_path, monkeypatch, capsys, fault):
    runs, root, repository, commit = task
    marker = tmp_path / "executed"
    command = [sys.executable, "-c", f"open({str(marker)!r}, 'w').close()"]
    if fault == "changed-task":
        (root / "TASK.md").write_text("substituted intent")
    elif fault == "noncommit":
        commit = subprocess.check_output(
            ["git", "-C", str(repository), "rev-parse", "HEAD^{tree}"], text=True
        ).strip()
    elif fault == "missing-repository":
        repository = tmp_path / "missing"
    elif fault == "escaping-symlink":
        (repository / "escape").symlink_to(tmp_path / "outside")
        subprocess.run(["git", "-C", str(repository), "add", "escape"], check=True)
        subprocess.run(
            [
                "git",
                "-C",
                str(repository),
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "-qm",
                "unsafe link",
            ],
            check=True,
        )
        commit = subprocess.check_output(
            ["git", "-C", str(repository), "rev-parse", "HEAD"], text=True
        ).strip()
    else:
        command = [str(tmp_path / "nonexistent-command")]
    monkeypatch.setattr(sys, "argv", cli_args((runs, root, repository, commit), command))
    assert validate_candidate.main() != 0
    output = capsys.readouterr()
    assert "PASS" not in output.out and ("FAIL" in output.out or "validation:" in output.err)
    assert not marker.exists()
    records = list((root / "validation").glob("*/result.json"))
    if fault == "changed-task":
        assert not records  # An untrusted task record cannot authorize a validation attempt.
    else:
        assert len(records) == 1
        evidence = json.loads(records[0].read_text())
        assert evidence["exit_code"] != 0
        assert evidence["status"] == ("command-not-found" if fault == "missing-command"
                                      else "validation-failed")
        if fault != "missing-command":
            assert "candidate" not in evidence


def test_project_contract_checks_judge_the_candidate_not_dirty_checkout(task):
    runs, root, repository, _ = task
    producer = repository / "producer.json"
    consumer = repository / "consumer.json"
    producer.write_text(json.dumps({"field": "level"}))
    consumer.write_text(json.dumps({"field": "severity"}))
    git = ["git", "-C", str(repository), "-c", "user.name=Fixture",
           "-c", "user.email=fixture@example.invalid"]
    subprocess.run([*git, "add", "producer.json", "consumer.json"], check=True)
    subprocess.run([*git, "commit", "-qm", "mismatched boundary"], check=True)
    failing = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()
    producer.write_text(json.dumps({"field": "severity"}))  # only the user's dirty tree is fixed
    command = [sys.executable, "-c", "import json; "
               "assert json.load(open('producer.json')) == json.load(open('consumer.json'))"]
    code, attempt = validate_candidate.validate(runs, "task", repository, failing, command)
    assert code != 0
    first = json.loads((attempt / "result.json").read_text())
    assert first["status"] == "tests-failed" and first["candidate"]["commit"] == failing
    assert "AssertionError" in (attempt / "output.log").read_text()
    assert json.loads(producer.read_text())["field"] == "severity"
    subprocess.run([*git, "add", "producer.json"], check=True)
    subprocess.run([*git, "commit", "-qm", "fix boundary"], check=True)
    fixed = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()
    code, success = validate_candidate.validate(runs, "task", repository, fixed, command)
    assert code == 0
    assert json.loads((success / "result.json").read_text())["candidate"]["commit"] == fixed
    assert json.loads((attempt / "result.json").read_text()) == first
    assert not (root / "promotion_verdict.json").exists()


@pytest.mark.skipif(shutil.which("make") is None, reason="make is not installed")
@pytest.mark.parametrize("keep_going", [False, True])
def test_a_parallel_make_whose_other_job_failed_is_a_failed_check(task, tmp_path, keep_going):
    """make -j: one job fails, another then cannot find its program. Falsifier: the real
    failure is excused as a missing tool."""
    runs, _, repository, commit = task
    makefile = tmp_path / "Makefile"
    # b waits on c, then make runs its program directly (no shell): make's own report.
    makefile.write_text("check: a b\na:\n\tsleep 0.2; false\nb: c\n"
                        "\tfactory-fixture-no-such-tool-9f3c\nc:\n\tsleep 1\n")
    command = ["make", "-j2", *(["-k"] if keep_going else []), "-f", str(makefile), "check"]
    _, attempt = validate_candidate.validate(runs, "task", repository, commit, command)
    result = json.loads((attempt / "result.json").read_text())
    assert result["status"] == "tests-failed", (result, (attempt / "output.log").read_text())


@pytest.mark.skipif(shutil.which("make") is None, reason="make is not installed")
def test_an_earlier_make_failure_long_before_the_end_still_counts(task, tmp_path):
    """Alex's review: a real failure followed by more than 64 KiB of output, then a missing
    program. Falsifier: only the log's tail is checked, and the run reads command-not-found."""
    runs, _, repository, commit = task
    makefile = tmp_path / "Makefile"
    makefile.write_text("check: a b\na:\n\tsleep 0.2; false\nb:\n\tsleep 1; "
                        "head -c 100000 /dev/zero | tr '\\0' x; echo; "
                        "factory-fixture-no-such-tool-9f3c\n")
    _, attempt = validate_candidate.validate(
        runs, "task", repository, commit, ["make", "-j2", "-f", str(makefile), "check"])
    log = (attempt / "output.log").read_text()
    assert log.index("Error 1") < len(log) - 64 * 1024  # the failure is out of the tail
    result = json.loads((attempt / "result.json").read_text())
    assert result["status"] == "tests-failed", (result, log[:300], log[-300:])
