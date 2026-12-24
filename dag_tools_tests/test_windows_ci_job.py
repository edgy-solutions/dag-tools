"""CI runs the whole suite on Windows, and the run gates.

The merge gate is the full suite green on Linux and on Windows. The Windows
half was a run on a developer machine until 2026-12-12; when that machine
stopped, nothing ran it. The ``test-windows`` job in ``test.yml`` is the
replacement, and this module pins what makes it a gate: it exists, it is
blocking, it runs the whole suite and nothing less, and it applies the same
dependency-skip guard as the Linux matrix.

It is one job on one Python on purpose. ``test_python_floor_in_ci.py`` expects
exactly one blocking job that varies Python, so this one must not carry a
python matrix.
"""
import re
from pathlib import Path

import pytest

yaml = pytest.importorskip("yaml")

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "test.yml"
JOB = "test-windows"
LINUX_JOB = "test"
GUARD = re.compile(r'grep -E "(SKIPPED[^"]*)" pytest-output\.txt')


def _jobs() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]


def _job() -> dict:
    jobs = _jobs()
    assert JOB in jobs, "no job runs the suite on Windows"
    return jobs[JOB]


def _step(job: dict, name: str) -> dict:
    found = [s for s in job["steps"] if s.get("name") == name]
    assert len(found) == 1, f"expected one step named {name!r}, found {len(found)}"
    return found[0]


def _guard(job: dict) -> str:
    step = _step(job, "Fail on dependency-driven skips")
    match = GUARD.search(step["run"])
    assert match, "the dependency-skip guard's grep was not found"
    return match.group(1)


def _narrows_the_suite(command: str) -> bool:
    """True when a pytest command line runs less than ``dag_tools_tests``."""
    if not re.search(r"-m pytest dag_tools_tests(\s|$)", command):
        return True
    return bool(re.search(r"--ignore|--deselect|(^|\s)-k(\s|=)|(^|\s)-m\s+(?!pytest)", command))


def test_a_job_runs_on_windows() -> None:
    assert str(_job()["runs-on"]).startswith("windows-")


def test_the_job_gates_rather_than_reporting() -> None:
    job = _job()
    assert not job.get("continue-on-error")
    for step in job["steps"]:
        assert not step.get("continue-on-error"), step.get("name")


def test_it_is_one_python_not_a_second_matrix() -> None:
    job = _job()
    assert "python" not in (job.get("strategy") or {}).get("matrix", {})
    assert "--python 3.12" in _step(job, "Install package with all extras from the lock")["run"]


def test_it_installs_every_extra() -> None:
    run = _step(_job(), "Install package with all extras from the lock")["run"]
    assert "uv sync --locked" in run
    assert "--extra all" in run


def test_it_runs_the_whole_suite_with_the_venv_interpreter() -> None:
    run = _step(_job(), "Run tests")["run"]
    assert ".venv/Scripts/python.exe -m pytest dag_tools_tests" in run
    assert "-rs" in run, "skip reasons must be printed for the guard to read"
    assert "set -o pipefail" in run, "without pipefail, tee hides a failed run"
    assert not _narrows_the_suite(run), run


def test_the_skip_guard_is_the_linux_jobs_guard() -> None:
    assert _guard(_job()) == _guard(_jobs()[LINUX_JOB])


def test_the_skip_guard_runs_even_when_tests_fail() -> None:
    assert _step(_job(), "Fail on dependency-driven skips")["if"] == "always()"


def test_the_job_does_not_set_line_endings_itself() -> None:
    """The job proves a default Windows clone passes; .gitattributes does the work."""
    for step in _job()["steps"]:
        assert "autocrlf" not in str(step.get("run", "")), step.get("name")
        assert "autocrlf" not in str(step.get("with", "")), step.get("name")


def test_helm_is_installed_so_chart_tests_do_not_skip() -> None:
    assert any("setup-helm" in str(s.get("uses", "")) for s in _job()["steps"])


@pytest.mark.parametrize(
    "command",
    [
        ".venv/Scripts/python.exe -m pytest dag_tools_tests/test_cli.py -q",
        ".venv/Scripts/python.exe -m pytest dag_tools_tests -q --ignore=dag_tools_tests/test_s3_sensor.py",
        ".venv/Scripts/python.exe -m pytest dag_tools_tests -q -k duckdb",
        ".venv/Scripts/python.exe -m pytest dag_tools_tests -q --deselect dag_tools_tests/test_cli.py::test_x",
        ".venv/Scripts/python.exe -m pytest dag_tools_tests -q -m slow",
    ],
)
def test_control_a_narrowed_run_is_seen(command: str) -> None:
    assert _narrows_the_suite(command)


def test_control_the_full_run_is_not_called_narrowed() -> None:
    assert not _narrows_the_suite(".venv/Scripts/python.exe -m pytest dag_tools_tests -q --no-header -rs")
