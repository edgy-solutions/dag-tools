"""`dagtools dlt` reads a connection, an IO manager and an upstream from the files they name.

The defs folder is built on disk and read through ``DevContext``. What the dev loader hands
the factory is compared with what ``DltPipelineComponent.build_defs`` hands it for the same
files (Dagster 1.12.3+, whose context loads them) and with the shared resolution function on
any version.
"""
from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any, Dict, List

import pytest

pytest.importorskip("yaml")
pytest.importorskip("dlt")
pytest.importorskip("typer")

import dagster as dg  # noqa: E402
import yaml  # noqa: E402
from typer.testing import CliRunner  # noqa: E402

from dag_tools.components.connections import ConnectionsComponent  # noqa: E402
from dag_tools.components.dlt_pipeline import DltPipelineComponent  # noqa: E402
from dag_tools.components.dlt_pipeline.upstream import resolve_references  # noqa: E402
from dag_tools.dev_defs import DevContext  # noqa: E402
from dag_tools.dlt_dev import DefsError, all_env_vars, build_runnables_from_defs  # noqa: E402
from dag_tools.qual.cli import app  # noqa: E402

HAS_LOAD_COMPONENT = hasattr(dg.ComponentLoadContext, "load_component")
LOGIN = ("DEV_PG_HOST", "DEV_PG_USER", "DEV_PG_PASSWORD")

CONNECTIONS = {
    "type": "dag_tools.ConnectionsComponent",
    "attributes": {
        "connections": {"pg": {
            "protocol": "postgresql", "host": '{{ env("DEV_PG_HOST") }}', "port": 5432,
            "database": "warehouse", "username": {"env": "DEV_PG_USER"},
            "password": {"env": "DEV_PG_PASSWORD"},
        }},
        "resources": {
            "landing_io_manager": {"class": "sql", "connection": "pg", "schema": "landing", "get_source_fn": "dlt"},
            "curated_io_manager": {"class": "sql", "connection": "pg", "schema": "curated", "get_source_fn": "dlt"},
        },
    },
}
INGEST = {
    "type": "dag_tools.DltPipelineComponent",
    "attributes": {
        "source_config": {"connection": {"component": "connections", "name": "pg"}, "schema": "src"},
        "dest_config": {"io_manager": {"component": "connections", "name": "landing_io_manager"}},
        "pipelines": {"orders_p": {"sources": ["orders"]}},
    },
}
CURATE = {
    "type": "dag_tools.DltPipelineComponent",
    "attributes": {
        "source_config": {"upstream": {"component": "ingest", "pipeline": "orders_p"}},
        "dest_config": {"io_manager": {"component": "connections", "name": "curated_io_manager"}},
        "pipelines": {"curated_p": {"sources": ["orders"]}},
    },
}
FILES = (
    ("connections", CONNECTIONS, ConnectionsComponent),
    ("ingest", INGEST, DltPipelineComponent),
    ("curate", CURATE, DltPipelineComponent),
)


@pytest.fixture
def defs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    for name in LOGIN:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DEV_PG_HOST", "db.local")
    root = tmp_path / "defs"
    for name, doc, _cls in FILES:
        (root / name).mkdir(parents=True)
        (root / name / "defs.yaml").write_text(yaml.safe_dump(doc))
    return root


@pytest.fixture
def seen(monkeypatch: pytest.MonkeyPatch) -> List[Dict[str, Any]]:
    """Stand in for the runnable builder, which would need a database."""
    import dag_tools.asset_wrappers.dlt_assets_parsing as parsing

    calls: List[Dict[str, Any]] = []

    def record(sources: Any, source_config: Any, dest_config: Any, config: Any, **kw: Any) -> List[Any]:
        calls.append({"source_config": source_config, "dest_config": dest_config, "config": config})
        return []

    monkeypatch.setattr(parsing, "build_dlt_runnables", record)
    return calls


def _file(defs: Path, name: str) -> str:
    return str(defs / name / "defs.yaml")


@pytest.mark.parametrize("name,pipeline", [("ingest", "orders_p"), ("curate", "curated_p")])
def test_the_runnables_carry_what_the_shared_resolution_gives(
    defs: Path, seen: List[Dict[str, Any]], name: str, pipeline: str
) -> None:
    build_runnables_from_defs(_file(defs, name))
    attributes = yaml.safe_load(Path(_file(defs, name)).read_text())["attributes"]
    source, dest, pipelines, _keys = resolve_references(
        attributes["source_config"], attributes["dest_config"], attributes["pipelines"], DevContext(defs)
    )
    (call,) = seen
    assert call["source_config"] == source
    assert call["dest_config"] == dest
    assert call["config"].dest_schema == pipelines[pipeline]["dest_schema"]
    assert call["config"].io_manager_key == pipelines[pipeline]["io_manager_key"]


def test_the_connection_and_the_io_manager_are_resolved(defs: Path, seen: List[Dict[str, Any]]) -> None:
    build_runnables_from_defs(_file(defs, "ingest"))
    (call,) = seen
    assert call["source_config"]["drivername"] == "postgresql"
    assert call["source_config"]["schema"] == "src"
    assert call["source_config"]["username"] == {"env": "DEV_PG_USER"}
    assert "connection" not in call["source_config"] and "io_manager" not in call["dest_config"]
    assert call["config"].dest_schema == "landing"


def test_the_upstream_decides_the_login_and_the_schema(defs: Path, seen: List[Dict[str, Any]]) -> None:
    build_runnables_from_defs(_file(defs, "curate"))
    (call,) = seen
    assert (call["source_config"]["schema"], call["config"].dest_schema) == ("landing", "curated")
    assert call["source_config"]["drivername"] == "postgresql"


@pytest.mark.skipif(not HAS_LOAD_COMPONENT, reason="needs Dagster 1.12.3 or newer")
@pytest.mark.parametrize("name", ["ingest", "curate"])
def test_it_matches_what_the_component_hands_the_factory(
    defs: Path, name: str, monkeypatch: pytest.MonkeyPatch, seen: List[Dict[str, Any]]
) -> None:
    import dag_tools.components.dlt_pipeline.component as module
    from dagster.components.testing import create_defs_folder_sandbox

    build_runnables_from_defs(_file(defs, name))
    (dev,) = seen

    built: List[Dict[str, Any]] = []
    factory = module.create_dlt_assets  # the upstream is built for real: its keys are read
    monkeypatch.setattr(module, "create_dlt_assets", lambda **kw: built.append(kw) or factory(**kw))
    monkeypatch.setenv("DAGSTER_IS_DEV_CLI", "1")
    with create_defs_folder_sandbox() as sandbox:
        for folder, doc, cls in FILES:
            sandbox.scaffold_component(cls, defs_path=folder, defs_yaml_contents=doc)
        with sandbox.load_component_and_build_defs(defs_path=sandbox.defs_folder_path / name):
            pass
    real = built[-1]  # the stage itself; a curate file builds its upstream first
    assert real["source_config"] == dev["source_config"]
    assert real["dest_config"] == dev["dest_config"]
    assert real["config"].dest_schema == dev["config"].dest_schema


def test_a_missing_component_is_refused_naming_it(defs: Path) -> None:
    shutil.rmtree(defs / "connections")
    with pytest.raises(DefsError, match=r"component 'connections'"):
        build_runnables_from_defs(_file(defs, "ingest"))


def test_a_refusal_from_the_resolution_names_the_file(defs: Path) -> None:
    doc = yaml.safe_load(Path(_file(defs, "ingest")).read_text())
    doc["attributes"]["dest_config"]["io_manager"]["name"] = "nope"
    Path(_file(defs, "ingest")).write_text(yaml.safe_dump(doc))
    with pytest.raises(DefsError, match=r"ingest.defs\.yaml.*nope"):
        build_runnables_from_defs(_file(defs, "ingest"))


def test_a_file_outside_a_defs_folder_needs_the_option(
    defs: Path, tmp_path: Path, seen: List[Dict[str, Any]]
) -> None:
    loose = tmp_path / "loose.yaml"
    loose.write_text(Path(_file(defs, "ingest")).read_text())
    with pytest.raises(DefsError, match="--defs-root"):
        build_runnables_from_defs(str(loose))
    build_runnables_from_defs(str(loose), defs_root=str(defs))
    assert seen


def test_a_file_without_references_needs_no_defs_folder(tmp_path: Path, seen: List[Dict[str, Any]]) -> None:
    path = tmp_path / "defs.yaml"
    path.write_text(yaml.safe_dump({"type": "dag_tools.DltPipelineComponent", "attributes": {
        "source_config": {"drivername": "sqlite", "credentials": "sqlite:///x.db"},
        "dest_config": {"type": "duckdb", "credentials": "x.duckdb"},
        "pipelines": {"p": {"sources": ["orders"]}},
    }}))
    build_runnables_from_defs(str(path))
    assert seen


# the CLI ---------------------------------------------------------------------------------------

def test_every_variable_is_listed_once(defs: Path) -> None:
    assert sorted(all_env_vars(_file(defs, "ingest"))) == sorted(LOGIN)
    assert sorted(all_env_vars(_file(defs, "curate"))) == sorted(LOGIN)


def test_env_lists_a_connections_variables(defs: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DEV_PG_PASSWORD", "x")
    result = CliRunner().invoke(app, ["dlt", "env", "--defs", _file(defs, "curate")])
    assert result.exit_code == 1, result.output
    lines = sorted(ln.split() for ln in result.output.splitlines() if ln.startswith("  "))
    assert lines == sorted([
        ["set", "DEV_PG_HOST"], ["MISSING", "DEV_PG_USER"], ["set", "DEV_PG_PASSWORD"],
    ])


def test_env_uses_the_env_file_and_the_defs_root(
    defs: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("dotenv")
    loose = tmp_path / "loose.yaml"
    loose.write_text(Path(_file(defs, "ingest")).read_text())
    env_file = tmp_path / "dev.env"
    env_file.write_text("DEV_PG_USER=u\nDEV_PG_PASSWORD=p\nDEV_PG_HOST=h\n")
    for name in LOGIN:
        monkeypatch.delenv(name, raising=False)
    try:
        result = CliRunner().invoke(
            app, ["dlt", "env", "--defs", str(loose), "--defs-root", str(defs), "--env-file", str(env_file)]
        )
    finally:
        for name in LOGIN:
            monkeypatch.delenv(name, raising=False)
    assert result.exit_code == 0, result.output
    assert "MISSING" not in result.output


def test_env_reports_a_missing_defs_folder_without_a_traceback(tmp_path: Path) -> None:
    path = tmp_path / "defs.yaml"
    path.write_text(yaml.safe_dump(INGEST))
    result = CliRunner().invoke(app, ["dlt", "env", "--defs", str(path)])
    assert result.exit_code == 2
    assert "--defs-root" in result.output
