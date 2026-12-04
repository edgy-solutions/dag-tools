"""`dag_tools.project_defs`: one entry point for a project of YAML alone, and names checked across stages."""
from __future__ import annotations

import json
import sys
import uuid
from pathlib import Path
from typing import Any, Dict, Iterator, Optional

import dagster as dg
import pytest

pytest.importorskip("dlt")
pytest.importorskip("dagster_dlt")

from dag_tools import project_defs  # noqa: E402
from dag_tools_tests._dlt_component_helpers import make_source_db  # noqa: E402

HAS_ENTRY = hasattr(dg, "load_from_defs_folder") and hasattr(dg, "ComponentTree")
needs_1_11 = pytest.mark.skipif(not HAS_ENTRY, reason="needs Dagster 1.11 or newer")

DLT = "dag_tools.components.dlt_pipeline.DltPipelineComponent"
CONNECTIONS = "dag_tools.components.connections.component.ConnectionsComponent"
ROOT = project_defs.ROOT_VARIABLE


class Project:
    """A project with no Python file: `dg.toml`, and YAML under `<module>/defs/<folder>/defs.yaml`.

    This is the smallest layout that loads. `<module>` and `<module>/defs` have no `__init__.py`:
    they are namespace packages.
    """

    def __init__(self, root: Path) -> None:
        self.root = root
        self.module = "proj_" + uuid.uuid4().hex[:8]
        root.mkdir(parents=True, exist_ok=True)
        (root / "dg.toml").write_text(f'[project]\nroot_module = "{self.module}"\n')
        self.database = make_source_db(root, ("widgets", "gadgets"))

    def add(self, folder: str, type_: str, attributes: Dict[str, Any]) -> None:
        path = self.root / self.module / "defs" / folder
        path.mkdir(parents=True, exist_ok=True)
        # JSON is valid YAML
        (path / "defs.yaml").write_text(json.dumps({"type": type_, "attributes": attributes}))

    def dlt(self, folder: str, pipelines: Dict[str, Any], schema: str = "raw") -> None:
        self.add(folder, DLT, {
            "source_config": {
                "type": "sql_database", "drivername": "sqlite",
                "credentials": f"sqlite:///{self.database.as_posix()}", "database": "main", "schema": "main",
            },
            "dest_config": {
                "type": "duckdb", "drivername": "duckdb",
                "credentials": (self.root / "w.duckdb").as_posix(), "database": "warehouse", "schema": schema,
            },
            "pipelines": pipelines,
        })


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Project]:
    path_before = list(sys.path)
    modules_before = set(sys.modules)
    made = Project(tmp_path / "project")
    monkeypatch.setenv(ROOT, str(made.root))
    yield made
    sys.path[:] = path_before
    for name in set(sys.modules) - modules_before:
        if name.startswith("proj_"):
            del sys.modules[name]


# B. the entry point ----------------------------------------------------------------------

@needs_1_11
def test_a_project_with_no_python_file_loads(project: Project) -> None:
    project.add("catalog", CONNECTIONS, {
        "connections": {"pg": {"protocol": "postgresql", "host": "h", "database": "d", "username": "u", "password": "p"}},
        "resources": {"io": {"class": "sql", "connection": "pg", "schema": "landing"}},
    })
    project.dlt("ingest", {"p": {"sources": ["widgets"]}})
    assert not list(project.root.rglob("*.py"))
    defs = project_defs.defs()
    assert isinstance(defs, dg.Definitions)
    assert "io" in (defs.resources or {})
    assert defs.assets


@needs_1_11
def test_the_root_and_its_src_are_put_first_on_the_path_once(project: Project) -> None:
    (project.root / "src").mkdir()
    project.add("catalog", CONNECTIONS, {"connections": {"pg": {"host": "h"}}})
    project_defs.defs()
    project_defs.defs()
    paths = [p for p in sys.path if p in (str(project.root), str(project.root / "src"))]
    assert paths == [str(project.root), str(project.root / "src")]


@needs_1_11
def test_an_unset_root_is_refused_naming_the_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(ROOT, raising=False)
    with pytest.raises(ValueError, match=ROOT):
        project_defs.defs()


@needs_1_11
def test_a_root_that_is_not_a_directory_is_refused_naming_variable_and_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(ROOT, str(tmp_path / "missing"))
    with pytest.raises(ValueError, match=rf"{ROOT} is .*missing.*not a directory"):
        project_defs.defs()


@needs_1_11
def test_a_root_with_no_config_file_is_refused_naming_variable_and_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    empty = tmp_path / "empty"
    empty.mkdir()
    monkeypatch.setenv(ROOT, str(empty))
    with pytest.raises(ValueError, match=rf"{ROOT} is .*empty.*no dg\.toml or pyproject\.toml"):
        project_defs.defs()


def test_without_load_from_defs_folder_the_refusal_names_the_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(ROOT, str(tmp_path))
    if HAS_ENTRY:  # Dagster 1.10 is the real case; here, hide what 1.10 lacks
        monkeypatch.delattr(dg, "load_from_defs_folder")
    with pytest.raises(ValueError, match=rf"needs Dagster 1\.11 or newer; Dagster {dg.__version__} is installed"):
        project_defs.defs() if not HAS_ENTRY else project_defs._load()


# C. names across stages ------------------------------------------------------------------

@needs_1_11
def test_two_components_with_one_pipeline_name_are_refused_naming_both(project: Project) -> None:
    project.dlt("ingest", {"first": {"name": "shared", "sources": ["widgets"]}})
    project.dlt("curate", {"second": {"name": "shared", "sources": ["gadgets"]}}, schema="curated")
    with pytest.raises(ValueError) as caught:
        project_defs.defs()
    text = str(caught.value)
    # components are visited in the order Dagster builds them: folder name order
    assert "curate" in text and "ingest" in text
    assert "pipeline 'second'" in text and "pipeline 'first'" in text
    assert "'shared'" in text and "different `name:`" in text


@needs_1_11
def test_a_name_that_is_another_components_key_is_refused(project: Project) -> None:
    project.dlt("ingest", {"orders": {"sources": ["widgets"]}})
    project.dlt("curate", {"x": {"name": "orders", "sources": ["gadgets"]}}, schema="curated")
    with pytest.raises(ValueError, match="'orders'"):
        project_defs.defs()


@needs_1_11
def test_distinct_names_load(project: Project) -> None:
    project.dlt("ingest", {"first": {"sources": ["widgets"]}})
    project.dlt("curate", {"second": {"sources": ["gadgets"]}}, schema="curated")
    assert project_defs.defs().assets


@needs_1_11
def test_one_components_own_repeat_still_gets_the_claim_names_message(project: Project) -> None:
    project.dlt("ingest", {
        "fast": {"name": "shared", "sources": ["widgets"]},
        "slow": {"name": "shared", "sources": ["gadgets"]},
    })
    with pytest.raises(Exception) as caught:
        project_defs.defs()
    chain: Optional[BaseException] = caught.value
    text = ""
    while chain is not None:
        text += str(chain)
        chain = chain.__cause__ or chain.__context__
    assert "pipelines 'fast' and 'slow' both build the op" in text


@needs_1_11
def test_an_asset_key_built_by_two_components_is_refused_naming_both_paths(project: Project) -> None:
    project.dlt("ingest", {"first": {"sources": ["widgets"]}})
    project.dlt("curate", {"second": {"sources": ["widgets"]}})
    with pytest.raises(ValueError) as caught:
        project_defs.defs()
    text = str(caught.value)
    assert "curate" in text and "ingest" in text and "both build the asset" in text


# D. job and schedule names across files ---------------------------------------------------

SCHEDULE = "dag_tools.components.schedule.ScheduleComponent"


def _schedule_file(project: Project, folder: str, name: str, key: str) -> None:
    project.add(folder, SCHEDULE, {
        "timezone": "UTC",
        "schedules": [{"name": name, "cron": "0 2 * * *", "select": {"keys": [key]}}],
    })


@needs_1_11
def test_a_job_name_in_two_schedule_files_is_refused_naming_both(project: Project) -> None:
    _schedule_file(project, "early", "daily_refresh", "src/orders/lines")
    _schedule_file(project, "late", "daily_refresh", "src/orders/headers")
    with pytest.raises(ValueError) as caught:
        project_defs.defs()
    text = str(caught.value)
    assert "early" in text and "late" in text and "both define the job 'daily_refresh'" in text


@needs_1_11
def test_a_schedule_job_named_like_a_dlt_pipelines_job_is_refused(project: Project) -> None:
    project.dlt("ingest", {"first": {"name": "alpha", "sources": ["widgets"], "schedule": {"cron": "*/15 * * * *"}}})
    _schedule_file(project, "sched", "alpha_job", "raw/widgets")
    with pytest.raises(ValueError) as caught:
        project_defs.defs()
    text = str(caught.value)
    assert "ingest" in text and "sched" in text and "'alpha_job'" in text
