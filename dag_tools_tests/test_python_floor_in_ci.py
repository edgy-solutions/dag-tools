"""pyproject's declared floors and the blocking CI matrix must agree.

An untested floor is how Python 3.10 broke unseen: pyproject declared
``>=3.10`` while CI's blocking matrix started at 3.11, so three tests that
import ``tomllib`` failed on 3.10 and nobody saw it. The same holds for the
``lance`` extra's pylance floor. The oldest matrix entry installs both
floors; these tests keep pyproject and ``.github/workflows/test.yml`` in step.
"""

from __future__ import annotations

import re
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10
    import tomli as tomllib

import yaml

ROOT = Path(__file__).resolve().parent.parent


def _ver(text: str) -> tuple[int, ...]:
    return tuple(int(p) for p in text.split("."))


def _pyproject() -> dict:
    return tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))


def _workflow() -> dict:
    return yaml.safe_load(
        (ROOT / ".github" / "workflows" / "test.yml").read_text(encoding="utf-8")
    )


def _blocking_matrix(workflow: dict) -> dict:
    """The matrix of the one job that is blocking and varies python."""
    found = [
        job["strategy"]["matrix"]
        for job in workflow["jobs"].values()
        if "python" in (job.get("strategy") or {}).get("matrix", {})
        and not job.get("continue-on-error")
    ]
    assert len(found) == 1, f"expected one blocking python matrix, found {len(found)}"
    return found[0]


def _python_floor(requires_python: str) -> str:
    m = re.search(r">=\s*(\d+\.\d+)", requires_python)
    assert m, requires_python
    return m.group(1)


def _min_python(matrix: dict) -> str:
    return min((str(p) for p in matrix["python"]), key=_ver)


def _matrix_pylance(matrix: dict, python: str) -> str | None:
    for entry in matrix.get("include", []):
        if str(entry.get("python")) == python:
            return entry.get("pylance")
    return None


def _pylance_floor(extras: dict) -> str:
    for req in extras["lance"]:
        m = re.match(r"pylance\s*>=\s*([\d.]+)", req)
        if m:
            return m.group(1)
    raise AssertionError("lance extra has no pylance lower bound")


def test_requires_python_floor_is_the_oldest_blocking_python():
    floor = _python_floor(_pyproject()["project"]["requires-python"])
    assert floor == _min_python(_blocking_matrix(_workflow()))


def test_pylance_floor_is_pinned_on_the_oldest_matrix_entry():
    matrix = _blocking_matrix(_workflow())
    pinned = _matrix_pylance(matrix, _min_python(matrix))
    floor = _pylance_floor(_pyproject()["project"]["optional-dependencies"])
    assert pinned == floor


def test_every_blocking_python_has_a_classifier():
    classifiers = set(_pyproject()["project"]["classifiers"])
    for python in _blocking_matrix(_workflow())["python"]:
        assert f"Programming Language :: Python :: {python}" in classifiers


def _claimed_pythons(classifiers: list[str]) -> set[str]:
    prefix = "Programming Language :: Python :: "
    return {
        c[len(prefix):]
        for c in classifiers
        if c.startswith(prefix) and re.fullmatch(r"\d+\.\d+", c[len(prefix):])
    }


def test_every_claimed_python_is_in_the_blocking_matrix():
    """A classifier is a claim; CI must run it. 3.13 was claimed for months with no job."""
    claimed = _claimed_pythons(_pyproject()["project"]["classifiers"])
    tested = {str(p) for p in _blocking_matrix(_workflow())["python"]}
    assert claimed, "no Python version classifiers found"
    assert claimed <= tested, f"claimed but not tested: {sorted(claimed - tested)}"


def test_control_a_claim_without_a_job_is_seen():
    claimed = _claimed_pythons([
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.12",
        "Programming Language :: Python :: 3.13",
    ])
    assert claimed == {"3.12", "3.13"}
    assert not claimed <= {"3.12"}


def test_control_mismatched_example_reads_as_unequal():
    matrix = {
        "python": ["3.11", "3.10"],
        "include": [{"python": "3.10", "pylance": "14.0.2"}],
    }
    extras = {"lance": ["pylance>=14.0.3,<16"]}
    assert _python_floor(">=3.9,<3.15") != _min_python(matrix)
    assert _matrix_pylance(matrix, _min_python(matrix)) != _pylance_floor(extras)


def test_documents_takes_pylance_only_through_the_lance_extra():
    """One pin: `documents` names the `lance` extra and no pylance of its own."""
    extras = _pyproject()["project"]["optional-dependencies"]
    assert "edgy-dag-tools[lance]" in extras["documents"]
    assert not [r for r in extras["documents"] if r.startswith("pylance")]


def _dependency_skip_guard() -> str:
    """The pattern CI's "Fail on dependency-driven skips" step greps pytest's output for."""
    text = (ROOT / ".github" / "workflows" / "test.yml").read_text(encoding="utf-8")
    match = re.search(r'grep -E "(SKIPPED[^"]*)" pytest-output\.txt', text)
    assert match, "the dependency-skip guard's grep was not found in test.yml"
    return match.group(1)


def test_the_pgserver_skip_on_313_passes_the_dependency_skip_guard(monkeypatch) -> None:
    """3.13 has no pgserver wheel; its skip must not read as an under-installed CI."""
    import pytest

    from dag_tools_tests import pg_fixture

    monkeypatch.setattr(pg_fixture, "PGSERVER_NO_WHEEL_FROM", (3, 0))
    with pytest.raises(pytest.skip.Exception) as skipped:
        pg_fixture.skip_where_pgserver_has_no_wheel()
    line = f"SKIPPED [1] dag_tools_tests/test_dlt_upstream.py:1: {skipped.value.msg}"
    assert not re.search(_dependency_skip_guard(), line), line


def test_control_a_missing_module_skip_still_trips_the_guard() -> None:
    line = "SKIPPED [1] dag_tools_tests/test_dlt_upstream.py:1: could not import 'pgserver': No module named 'pgserver'"
    assert re.search(_dependency_skip_guard(), line)


def test_pgserver_is_marked_off_where_it_has_no_wheel() -> None:
    from dag_tools_tests import pg_fixture

    dev = _pyproject()["project"]["optional-dependencies"]["dev"]
    pg = [r for r in dev if r.split(";")[0].strip() == "pgserver"]
    major, minor = pg_fixture.PGSERVER_NO_WHEEL_FROM
    assert pg == [f"pgserver; python_version < '{major}.{minor}'"], pg
