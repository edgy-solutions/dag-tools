"""A dlt component reads its source login and its destination from ConnectionsComponent."""
from __future__ import annotations

import types
from pathlib import Path
from typing import Any, Dict, List, Optional

import dagster as dg
import pytest
from dagster.components import ComponentLoadContext

pytest.importorskip("dlt")
pytest.importorskip("yaml")

from dag_tools.components.connections import ConnectionsComponent  # noqa: E402
from dag_tools.components.dlt_pipeline import DltPipelineComponent  # noqa: E402
from dag_tools.dlt_dev import DefsError, build_runnables_from_defs  # noqa: E402
from dag_tools.io_managers.sql import _source_fns, get_source_fn_default  # noqa: E402

HAS_LOAD_COMPONENT = hasattr(ComponentLoadContext, "load_component")
DLT_KEY = ["dlt", "warehouse", "landing", "orders"]

CONNECTIONS = """
connections:
  pg:
    protocol: postgresql
    host: {env: T_PG_HOST}
    port: 5432
    database: warehouse
    username: {env: T_PG_USER}
    password: {env: T_PG_PASSWORD}
resources:
  landing_io_manager: {class: sql, connection: pg, schema: landing, get_source_fn: dlt}
  no_resolver_io_manager: {class: sql, connection: pg, schema: landing}
  other_resolver_io_manager: {class: sql, connection: pg, schema: landing, get_source_fn: elsewhere}
  no_schema_io_manager: {class: sql, connection: pg, get_source_fn: dlt}
  arrow_io_manager: {class: arrow, connection: pg, uri_base: "s3://lake/arrow"}
"""


class _Context:
    """A load context that can load one ConnectionsComponent, or cannot load at all."""

    def __init__(self, path: Path, loaded: Any = None, can_load: bool = True) -> None:
        self.path = path
        self._loaded = loaded
        if can_load:
            self.load_component = self._load

    def _load(self, path: str) -> Any:
        return self._loaded


def _connections() -> ConnectionsComponent:
    return ConnectionsComponent.resolve_from_yaml(CONNECTIONS)


IO = {"component": "connections", "name": "landing_io_manager"}
PG = {"component": "connections", "name": "pg"}


def _component(
    source: Optional[Dict[str, Any]] = None,
    dest: Optional[Dict[str, Any]] = None,
    pipelines: Optional[Dict[str, Any]] = None,
) -> DltPipelineComponent:
    return DltPipelineComponent(
        source_config=source or {"connection": PG, "schema": "src"},
        dest_config=dest if dest is not None else {"io_manager": IO},
        pipelines=pipelines if pipelines is not None else {"p": {"sources": ["orders"]}},
    )


@pytest.fixture
def captured(monkeypatch: pytest.MonkeyPatch) -> List[Dict[str, Any]]:
    """Replace the asset factory with a recorder of what it receives."""
    calls: List[Dict[str, Any]] = []
    import dag_tools.components.dlt_pipeline.component as module

    def record(**kwargs: Any) -> List[Any]:
        calls.append(kwargs)
        return []

    monkeypatch.setattr(module, "create_dlt_assets", record)
    return calls


def _build(component: DltPipelineComponent, tmp_path: Path, **kwargs: Any) -> None:
    component.build_defs(_Context(tmp_path, _connections(), **kwargs))  # type: ignore[arg-type]


# 1. the resolver ---------------------------------------------------------------------

def test_the_dlt_resolver_reads_schema_and_table() -> None:
    resolve = _source_fns["dlt"]
    assert resolve(DLT_KEY) == "landing.orders"
    assert resolve(["dlt", "filesystem", "warehouse", "landing", "orders"]) == "landing.orders"
    assert resolve(["orders"]) == "orders"
    assert resolve(["landing", "orders"]) == "orders"


# 2. what the component hands the factory ----------------------------------------------

def test_the_io_manager_decides_destination_schema_and_key(
    captured: List[Dict[str, Any]], tmp_path: Path
) -> None:
    dest = {"io_manager": IO, "destination": {"loader_file_format": "parquet"}}
    _build(_component(dest=dest), tmp_path)
    (call,) = captured
    assert call["dest_config"] == {
        "drivername": "postgresql",
        "host": {"env": "T_PG_HOST"},
        "port": 5432,
        "database": "warehouse",
        "username": {"env": "T_PG_USER"},
        "password": {"env": "T_PG_PASSWORD"},
        "destination": {"loader_file_format": "parquet"},
    }
    assert call["config"].dest_schema == "landing"
    assert call["config"].io_manager_key == "landing_io_manager"


def test_a_pipeline_may_repeat_what_the_io_manager_says(
    captured: List[Dict[str, Any]], tmp_path: Path
) -> None:
    pipelines = {"p": {"sources": ["orders"], "dest_schema": "landing", "io_manager_key": "landing_io_manager"}}
    _build(_component(pipelines=pipelines), tmp_path)
    assert captured[0]["config"].dest_schema == "landing"


# 3. refusals ------------------------------------------------------------------------------

def _refused(component: DltPipelineComponent, tmp_path: Path, match: str, **kwargs: Any) -> None:
    with pytest.raises(ValueError, match=match):
        _build(component, tmp_path, **kwargs)


def _io(name: str) -> Dict[str, Any]:
    return {"io_manager": {"component": "connections", "name": name}}


def test_a_non_sql_io_manager_is_refused(tmp_path: Path) -> None:
    _refused(_component(dest=_io("arrow_io_manager")), tmp_path,
             r"'arrow_io_manager' is a ConfigurableArrowIOManager; only SQL IO managers")


def test_a_default_resolver_is_refused(tmp_path: Path) -> None:
    _refused(_component(dest=_io("no_resolver_io_manager")), tmp_path,
             r"'no_resolver_io_manager' reads with the 'default' resolver.*get_source_fn: dlt")


def test_another_resolver_is_refused(tmp_path: Path) -> None:
    _refused(_component(dest=_io("other_resolver_io_manager")), tmp_path,
             r"'other_resolver_io_manager' reads with the 'elsewhere' resolver")


def test_an_io_manager_without_a_schema_is_refused(tmp_path: Path) -> None:
    _refused(_component(dest=_io("no_schema_io_manager")), tmp_path,
             r"'no_schema_io_manager' has no `schema`")


def test_an_unknown_resource_is_refused_by_name(tmp_path: Path) -> None:
    _refused(_component(dest=_io("nope")), tmp_path, r"io_manager: unknown resource 'nope'")


def test_connection_keys_next_to_io_manager_are_refused(tmp_path: Path) -> None:
    dest = {**_io("landing_io_manager"), "host": "x", "schema": "y"}
    _refused(_component(dest=dest), tmp_path, r"\['host', 'schema'\].*next to io_manager")


@pytest.mark.parametrize("field,value", [("dest_schema", "other"), ("io_manager_key", "other_io")])
def test_a_pipeline_that_disagrees_is_refused(field: str, value: str, tmp_path: Path) -> None:
    pipelines = {"orders_p": {"sources": ["orders"], field: value}}
    _refused(_component(pipelines=pipelines), tmp_path,
             rf"pipeline 'orders_p': {field} is '{value}' but .*gives")


@pytest.mark.parametrize(
    "connection",
    [
        # SystemLink's own connection block, which existed before this key did.
        {"base_url": "http://127.0.0.1:1", "api_key_env": "T_SL_KEY"},
        "pg",
    ],
)
def test_a_connection_that_is_not_a_reference_reaches_the_source_kind_untouched(
    connection: Any, captured: List[Dict[str, Any]], tmp_path: Path
) -> None:
    source = {"drivername": "sqlite", "connection": connection}
    _component(source=source, dest={"type": "duckdb"}).build_defs(
        _Context(tmp_path, can_load=False)  # type: ignore[arg-type]
    )
    assert captured[0]["source_config"]["connection"] == connection


def test_a_plain_string_io_manager_is_refused(tmp_path: Path) -> None:
    _refused(_component(dest={"io_manager": "landing_io_manager"}), tmp_path,
             r"names a connection in another file")


def test_a_component_that_is_not_connections_is_refused(tmp_path: Path) -> None:
    ctx = _Context(tmp_path, loaded=_component())
    with pytest.raises(ValueError, match=r"'connections' is a DltPipelineComponent, not a ConnectionsComponent"):
        _component().build_defs(ctx)  # type: ignore[arg-type]


def test_a_dagster_without_load_component_is_refused_by_name(tmp_path: Path) -> None:
    _refused(_component(), tmp_path,
             rf"needs Dagster 1\.11 or newer; Dagster {dg.__version__} is installed", can_load=False)


def test_the_default_resolver_would_have_read_another_table() -> None:
    assert get_source_fn_default(DLT_KEY) == "dlt.warehouse_landing_orders"
    assert _source_fns["dlt"](DLT_KEY) != get_source_fn_default(DLT_KEY)


# 4. the source login ---------------------------------------------------------------------------

def test_the_connection_is_merged_under_the_components_own_keys(
    captured: List[Dict[str, Any]], tmp_path: Path
) -> None:
    source = {"connection": PG, "schema": "src", "database": "elsewhere"}
    _build(_component(source=source, dest={"type": "duckdb", "credentials": "x.duckdb"}), tmp_path)
    assert captured[0]["source_config"] == {
        "drivername": "postgresql",
        "host": {"env": "T_PG_HOST"},
        "port": 5432,
        "database": "elsewhere",
        "username": {"env": "T_PG_USER"},
        "password": {"env": "T_PG_PASSWORD"},
        "schema": "src",
    }


def test_a_written_drivername_beats_the_protocol(captured: List[Dict[str, Any]], tmp_path: Path) -> None:
    source = {"connection": PG, "drivername": "postgresql+psycopg2"}
    _build(_component(source=source, dest={"type": "duckdb"}), tmp_path)
    assert captured[0]["source_config"]["drivername"] == "postgresql+psycopg2"
    assert "protocol" not in captured[0]["source_config"]


def test_an_account_becomes_a_host(captured: List[Dict[str, Any]], tmp_path: Path) -> None:
    connections = ConnectionsComponent.resolve_from_yaml(
        "connections:\n  wh: {protocol: snowflake, account: acme}\n"
    )
    source = {"connection": {"component": "connections", "name": "wh"}}
    _component(source=source, dest={"type": "duckdb"}).build_defs(_Context(tmp_path, connections))  # type: ignore[arg-type]
    assert captured[0]["source_config"] == {"drivername": "snowflake", "host": "acme"}


# 5. the dev loader ----------------------------------------------------------------------------------

@pytest.mark.parametrize(
    "section,key,value",
    [("source_config", "connection", PG), ("dest_config", "io_manager", IO)],
)
def test_the_dev_loader_refuses_the_references_by_name(
    section: str, key: str, value: Dict[str, Any], tmp_path: Path
) -> None:
    import yaml

    attributes: Dict[str, Any] = {
        "source_config": {"drivername": "sqlite", "credentials": "sqlite:///x.db"},
        "dest_config": {"type": "duckdb", "credentials": "x.duckdb"},
        "pipelines": {"p": {"sources": ["orders"]}},
    }
    attributes[section] = {**attributes[section], key: value}
    path = tmp_path / "defs.yaml"
    path.write_text(yaml.safe_dump({"type": "dag_tools.DltPipelineComponent", "attributes": attributes}))
    with pytest.raises(DefsError, match=rf"{section}\.{key} names another component.*dagtools dlt"):
        build_runnables_from_defs(str(path))


def test_the_dev_loader_leaves_a_source_kinds_own_connection_block_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import yaml

    import dag_tools.asset_wrappers.dlt_assets_parsing as parsing

    seen: List[Dict[str, Any]] = []
    monkeypatch.setattr(
        parsing, "build_dlt_runnables",
        lambda sources, source_config, *a, **kw: seen.append({"source_config": source_config}) or [],
    )

    attributes: Dict[str, Any] = {
        "source_config": {"drivername": "sqlite", "credentials": "sqlite:///x.db",
                          "connection": {"base_url": "http://127.0.0.1:1"}},
        "dest_config": {"type": "duckdb", "credentials": "x.duckdb"},
        "pipelines": {"p": {"sources": ["orders"]}},
    }
    path = tmp_path / "defs.yaml"
    path.write_text(yaml.safe_dump({"type": "dag_tools.DltPipelineComponent", "attributes": attributes}))
    build_runnables_from_defs(str(path))
    assert seen, "the loader refused or never reached the build"
    assert seen[0]["source_config"]["connection"] == {"base_url": "http://127.0.0.1:1"}


# 6. nothing changes for YAML that uses neither key --------------------------------------------------

def test_yaml_without_either_key_builds_the_same_assets(tmp_path: Path) -> None:
    import sqlite3

    from dag_tools.asset_wrappers.dlt_assets_factory import DltAssetGroupConfig
    from dag_tools.asset_wrappers.dlt_assets_parsing import create_dlt_assets

    db = tmp_path / "s.db"
    with sqlite3.connect(db) as con:
        con.execute("CREATE TABLE widgets (id INTEGER PRIMARY KEY, name TEXT)")
    source = {"type": "sql_database", "drivername": "sqlite", "credentials": f"sqlite:///{db.as_posix()}",
              "database": "main", "schema": "main"}
    dest = {"type": "duckdb", "drivername": "duckdb", "credentials": (tmp_path / "w.duckdb").as_posix(),
            "database": "warehouse", "schema": "raw"}
    ctx = types.SimpleNamespace(path=tmp_path)
    built = DltPipelineComponent(
        source_config=source, dest_config=dest, pipelines={"p": {"sources": ["widgets"]}}
    ).build_defs(ctx)  # type: ignore[arg-type]
    direct = create_dlt_assets(
        sources=["widgets"], source_config=source, dest_config=dest,
        config=DltAssetGroupConfig(name="p"), staging_config=None, query_callback=None,
    )

    def shape(assets: Any) -> List[Any]:
        rows = []
        for a in assets:
            if isinstance(a, dg.AssetsDefinition):
                rows.extend(
                    (spec.key.to_user_string(), a.op.name, a.get_io_manager_key_for_asset_key(spec.key))
                    for spec in a.specs
                )
            else:
                rows.append((a.key.to_user_string(), None, None))
        return sorted(rows, key=str)

    assert shape(built.assets) == shape(direct)  # type: ignore[arg-type]
    assert shape(direct)


# 7. write then read -------------------------------------------------------------------------------

@pytest.fixture(scope="module")
def postgres() -> Any:
    pytest.importorskip("pgserver")
    pytest.importorskip("psycopg2")
    from dag_tools_tests.pg_fixture import running_postgres

    with running_postgres() as server:
        import psycopg2

        con = psycopg2.connect(host=server["host"], port=server["port"], user=server["user"],
                               dbname=server["database"])
        con.autocommit = True
        with con.cursor() as cur:
            cur.execute("CREATE SCHEMA src")
            cur.execute("CREATE TABLE src.orders (id integer PRIMARY KEY, item text)")
            cur.execute("INSERT INTO src.orders VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        con.close()
        yield server


@pytest.mark.skipif(not HAS_LOAD_COMPONENT, reason="needs Dagster 1.11 or newer")
def test_what_dlt_writes_the_io_manager_reads(
    postgres: Dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dagster.components.testing import create_defs_folder_sandbox

    pytest.importorskip("pandas")
    monkeypatch.setenv("T_PG_HOST", postgres["host"])
    monkeypatch.setenv("T_PG_USER", postgres["user"])
    monkeypatch.setenv("T_PG_PASSWORD", "")
    monkeypatch.chdir(tmp_path)  # dlt keeps its pipeline working files under the cwd
    pg = {
        "protocol": "postgresql",
        "host": {"env": "T_PG_HOST"},
        # A literal: the IO manager's `port` is an int, which an EnvVar cannot be.
        "port": postgres["port"],
        "database": postgres["database"],
        "username": {"env": "T_PG_USER"},
        "password": {"env": "T_PG_PASSWORD"},
    }
    with create_defs_folder_sandbox() as sandbox:
        sandbox.scaffold_component(
            ConnectionsComponent,
            defs_path="connections",
            defs_yaml_contents={
                "type": "dag_tools.components.connections.component.ConnectionsComponent",
                "attributes": {
                    "connections": {"pg": pg},
                    "resources": {
                        "landing_io_manager": {
                            "class": "sql", "connection": "pg", "schema": "landing", "get_source_fn": "dlt",
                        }
                    },
                },
            },
        )
        sandbox.scaffold_component(
            DltPipelineComponent,
            defs_path="ingest",
            defs_yaml_contents={
                "type": "dag_tools.components.dlt_pipeline.component.DltPipelineComponent",
                "attributes": {
                    "source_config": {"connection": PG, "schema": "src"},
                    "dest_config": {"io_manager": IO},
                    "pipelines": {"orders_p": {"sources": ["orders"]}},
                },
            },
        )
        with sandbox.load_component_and_build_defs(defs_path=sandbox.defs_folder_path / "connections") as (_, conn):
            resources = dict(conn.resources or {})
        with sandbox.load_component_and_build_defs(defs_path=sandbox.defs_folder_path / "ingest") as (_, ingest):
            resources.update(ingest.resources or {})
            dlt_assets = [a for a in ingest.assets if isinstance(a, dg.AssetsDefinition)]
        (dlt_key,) = [k for a in dlt_assets for k in a.keys if k.path[-1] == "orders"]
        seen: Dict[str, Any] = {}

        @dg.asset(ins={"orders": dg.AssetIn(key=dlt_key)})
        def downstream(orders: Any) -> None:
            seen["frame"] = orders

        result = dg.materialize([*dlt_assets, downstream], resources=resources)
    assert result.success
    frame = seen["frame"].sort_values("id")
    assert frame["id"].tolist() == [1, 2, 3]
    assert frame["item"].tolist() == ["a", "b", "c"]
