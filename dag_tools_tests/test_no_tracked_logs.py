"""No log file is tracked, and git ignores them.

A log from a local ``dagster dev`` run sat in an example folder for months. A
log describes the machine that wrote it, and this repository is public, so the
file is gone and ``*.log`` is ignored. This module keeps it that way.
"""
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _git(*args: str) -> subprocess.CompletedProcess:
    if shutil.which("git") is None or not (ROOT / ".git").exists():
        pytest.skip("this copy of the source is outside a git checkout")
    return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True)


def _logs(paths: list[str]) -> list[str]:
    return [p for p in paths if p.lower().endswith(".log")]


def test_no_log_file_is_tracked() -> None:
    tracked = _git("ls-files", "-z").stdout.split("\0")
    assert len(tracked) > 500
    assert _logs(tracked) == []


@pytest.mark.parametrize("path", ["dagster_dev.log", "examples/sql_to_sap/dagster_dev.log", "dag_tools/run.log"])
def test_git_ignores_a_log_file(path: str) -> None:
    assert _git("check-ignore", "-q", path).returncode == 0, path


def test_control_a_source_file_is_not_ignored() -> None:
    assert _git("check-ignore", "-q", "dag_tools/__init__.py").returncode == 1


def test_control_a_tracked_log_is_seen() -> None:
    assert _logs(["README.md", "examples/x/Run.LOG"]) == ["examples/x/Run.LOG"]
