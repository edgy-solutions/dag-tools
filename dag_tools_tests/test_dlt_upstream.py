"""A dlt stage reads what an upstream dlt stage wrote: source_config.upstream."""
from __future__ import annotations

import sqlite3
import types
from pathlib import Path
from typing import Any, Dict, List, Optional

import dagster as dg
import pytest

pytest.importorskip("dlt")
pytest.importorskip("yaml")

from dag_tools.components.connections import ConnectionsComponent  # noqa: E402
from dag_tools.components.dlt_pipeline import DltPipelineComponent  # noqa: E402
from dag_tools.dlt_dev import DefsError, build_runnables_from_defs  # noqa: E402
from dag_tools_tests.test_dlt_connections import (  # noqa: E402,F401
    CONNECTIONS, HAS_LOAD_COMPONENT, captured,
)

CURATED = (
    CONNECTIONS.replace(
        "resources:",
        "  ch:\n    protocol: clickhouse\n    host: ch.example\n    port: 9000\n"
        "    database: warehouse\n    username: u\n    password: p\nresources:",
    )
    + "  curated_io_manager: {class: sql, connection: pg, schema: curated, get_source_fn: dlt}\n"
    + "  clickhouse_io_manager: {class: sql, connection: ch, schema: landing, get_source_fn: dlt}\n"
)
UP = {"component": "ingest", "pipeline": "orders_p"}
SOURCE_PG = {"connection": {"component": "connections", "name": "pg"}, "schema": "src"}


class _Context:
    """Loads components by path, or cannot load at all."""

    def __init__(self, path: Path, loaded: Dict[str, Any], can_load: bool = True) -> None:
        self.path = path
        self._loaded = loaded
        if can_load:
            self.load_component = self._load

    def _load(self, path: str) -> Any:
        return self._loaded[path]


def _ingest(io: str = "landing_io_manager") -> DltPipelineComponent:
    return DltPipelineComponent(
        source_config=SOURCE_PG,
        dest_config={"io_manager": {"component": "connections", "name": io}},
        pipelines={"orders_p": {"sources": ["orders"]}},
    )


def _curate(
    tables: Optional[List[str]] = None,
    source: Optional[Dict[str, Any]] = None,
    upstream: Any = UP,
) -> DltPipelineComponent:
    return DltPipelineComponent(
        source_config={"upstream": upstream, **(source or {})},
        dest_config={"io_manager": {"component": "connections", "name": "curated_io_manager"}},
        pipelines={"curated_p": {"sources": tables or ["orders"]}},
    )


def _world(ingest: Any = None) -> Dict[str, Any]:
    return {
        "connections": ConnectionsComponent.resolve_from_yaml(CURATED),
        "ingest": ingest if ingest is not None else _ingest(),
    }


def _build(component: DltPipelineComponent, tmp_path: Path, world: Optional[Dict[str, Any]] = None,
           **kwargs: Any) -> Any:
    return component.build_defs(_Context(tmp_path, world or _world(), **kwargs))  # type: ignore[arg-type]


def _refused(component: DltPipelineComponent, tmp_path: Path, match: str,
             world: Optional[Dict[str, Any]] = None, **kwargs: Any) -> None:
    with pytest.raises(ValueError, match=match):
        _build(component, tmp_path, world, **kwargs)


# 1. what the factory receives -----------------------------------------------------------

def test_the_login_and_schema_come_from_the_upstreams_destination(
    captured: List[Dict[str, Any]], tmp_path: Path
) -> None:
    _build(_curate(source={"fetch_size": 5}), tmp_path)
    call = captured[-1]
    assert call["source_config"] == {
        "drivername": "postgresql",
        "host": {"env": "T_PG_HOST"},
        "port": 5432,
        "database": "warehouse",
        "username": {"env": "T_PG_USER"},
        "password": {"env": "T_PG_PASSWORD"},
        "schema": "landing",
        "fetch_size": 5,
    }
    assert call["config"].dest_schema == "curated"


# 2. the key is the key the upstream's own asset carries -----------------------------------

def _sqlite_ingest(tmp_path: Path, tables: List[str], kwargs: Optional[Dict[str, Any]]) -> DltPipelineComponent:
    db = tmp_path / "s.db"
    with sqlite3.connect(db) as con:
        for table in tables:
            con.execute(f'CREATE TABLE IF NOT EXISTS "{table}" (id INTEGER PRIMARY KEY)')
    pipeline: Dict[str, Any] = {"sources": tables}
    if kwargs:
        pipeline["pipeline_kwargs"] = kwargs
    return DltPipelineComponent(
        source_config={"drivername": "sqlite", "credentials": f"sqlite:///{db.as_posix()}",
                       "database": "main", "schema": "main"},
        dest_config={"io_manager": {"component": "connections", "name": "landing_io_manager"}},
        pipelines={"orders_p": pipeline},
    )


def _keys(defs: Any) -> List[dg.AssetKey]:
    return [k for a in defs.assets if isinstance(a, dg.AssetsDefinition) for k in a.keys]


@pytest.fixture
def pg_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("T_PG_HOST", "T_PG_USER", "T_PG_PASSWORD"):
        monkeypatch.setenv(name, "x")
    monkeypatch.chdir(tmp_path)  # dlt keeps its pipeline working files under the cwd


@pytest.mark.parametrize(
    "tables,kwargs,read",
    [
        (["orders"], None, "orders"),
        (["Orders", "Lines"], None, "orders"),
        (["orders"], {"table_name": "ledger"}, "ledger"),
    ],
)
def test_the_key_is_the_one_the_upstreams_own_asset_carries(
    tables: List[str], kwargs: Optional[Dict[str, Any]], read: str, tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch, pg_env: None,
) -> None:
    import dag_tools.components.dlt_pipeline.component as module

    ingest = _sqlite_ingest(tmp_path, tables, kwargs)
    world = _world(ingest)
    own = {k.path[-1]: k for k in _keys(_build(ingest, tmp_path, world))}
    assert read in own  # the upstream really wrote this name

    seen: List[Any] = []
    monkeypatch.setattr(module, "create_dlt_assets", lambda **kw: seen.append(kw["sources"]) or [])
    _build(_curate(tables=[read]), tmp_path, world)
    assert seen == [[own[read]]]


# 3. refusals by name ---------------------------------------------------------------------------

@pytest.mark.parametrize("ref", [
    {"component": "ingest"},
    {"component": "ingest", "pipeline": "orders_p", "extra": 1},
    "ingest",
])
def test_a_bad_shape_is_refused(ref: Any, tmp_path: Path) -> None:
    _refused(_curate(upstream=ref), tmp_path, r"source_config\.upstream: name the upstream stage as \{component")


def test_a_component_that_is_not_a_dlt_component_is_refused(tmp_path: Path) -> None:
    world = _world()
    world["ingest"] = world["connections"]
    _refused(_curate(), tmp_path, "'ingest' is a ConnectionsComponent, not a DltPipelineComponent", world)


def test_an_unknown_pipeline_is_refused_by_name(tmp_path: Path) -> None:
    _refused(_curate(upstream={**UP, "pipeline": "nope"}), tmp_path, r"no pipeline 'nope'.*\['orders_p'\]")


def test_an_upstream_without_an_io_manager_is_refused(tmp_path: Path) -> None:
    plain = DltPipelineComponent(
        source_config={"drivername": "sqlite"}, dest_config={"drivername": "postgresql"},
        pipelines={"orders_p": {"sources": ["orders"]}},
    )
    _refused(_curate(), tmp_path,
             "writes through dest_config.io_manager so its destination can be read from one place",
             _world(plain))


@pytest.mark.parametrize("key", [
    "drivername", "host", "port", "database", "username", "password", "schema", "connection", "type", "credentials",
])
def test_each_key_the_upstream_decides_is_refused(key: str, tmp_path: Path) -> None:
    _refused(_curate(source={key: "x"}), tmp_path, rf"\['{key}'\] are written next to upstream")


def test_upstream_with_a_connection_is_refused(tmp_path: Path) -> None:
    _refused(_curate(source={"connection": {"component": "connections", "name": "pg"}}),
             tmp_path, r"\['connection'\] are written next to upstream")


def test_an_unknown_table_is_refused_naming_what_was_written(tmp_path: Path) -> None:
    _refused(_curate(tables=["Orders"]), tmp_path,
             r"pipeline 'curated_p' reads table 'Orders'.*did not write.*\['orders'\]")


def test_a_written_source_entry_for_a_derived_table_is_refused(tmp_path: Path) -> None:
    _refused(_curate(source={"source": {"orders": ["a", "b", "orders"]}}), tmp_path,
             "names table 'orders'.*upstream decides")


def test_a_destination_that_names_tables_another_way_is_refused(tmp_path: Path) -> None:
    _refused(_curate(), tmp_path, "'clickhouse'", _world(_ingest(io="clickhouse_io_manager")))


def test_a_dagster_without_load_component_is_refused_by_name(tmp_path: Path) -> None:
    _refused(_curate(), tmp_path, r"Dagster 1\.11 or newer; Dagster \S+ is installed", can_load=False)


# 4. the dependency reaches the multi_asset before it is built --------------------------------

def test_the_downstream_asset_depends_on_the_upstream_asset(tmp_path: Path, pg_env: None) -> None:
    ingest = _sqlite_ingest(tmp_path, ["orders"], None)
    world = _world(ingest)
    up = _build(ingest, tmp_path, world)
    down = _build(_curate(), tmp_path, world)
    (up_key,) = _keys(up)
    (down_key,) = _keys(down)
    graph = dg.Definitions(assets=[*up.assets, *down.assets], resources={**up.resources, "landing_io_manager": dg.mem_io_manager, "curated_io_manager": dg.mem_io_manager}).resolve_asset_graph()
    assert graph.get(down_key).parent_keys == {up_key}
    order = list(graph.toposorted_asset_keys)
    assert order.index(up_key) < order.index(down_key)


# 5. the dev loader -------------------------------------------------------------------------------

def test_the_dev_loader_refuses_the_reference_by_name(tmp_path: Path) -> None:
    import yaml

    attributes: Dict[str, Any] = {
        "source_config": {"upstream": UP},
        "dest_config": {"type": "duckdb", "credentials": "x.duckdb"},
        "pipelines": {"p": {"sources": ["orders"]}},
    }
    path = tmp_path / "defs.yaml"
    path.write_text(yaml.safe_dump({"type": "dag_tools.DltPipelineComponent", "attributes": attributes}))
    with pytest.raises(DefsError, match=r"source_config\.upstream names another component.*dagtools dlt"):
        build_runnables_from_defs(str(path))


# 6. nothing changes without `upstream` --------------------------------------------------------------

def test_yaml_without_upstream_hands_the_factory_what_it_did(
    captured: List[Dict[str, Any]], tmp_path: Path
) -> None:
    source = {"drivername": "sqlite", "credentials": "sqlite:///x.db", "database": "main", "schema": "main"}
    component = DltPipelineComponent(
        source_config=source, dest_config={"drivername": "duckdb", "credentials": "w.duckdb"},
        pipelines={"p": {"sources": ["widgets"]}},
    )
    component.build_defs(types.SimpleNamespace(path=tmp_path))  # type: ignore[arg-type]
    (call,) = captured
    assert call["sources"] == ["widgets"]
    assert call["source_config"] == source


# 7. write, curate, read ------------------------------------------------------------------------------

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
def test_a_stage_reads_what_the_upstream_stage_wrote(
    postgres: Dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dagster.components.testing import create_defs_folder_sandbox

    pytest.importorskip("pandas")
    monkeypatch.setenv("T_PG_HOST", postgres["host"])
    monkeypatch.setenv("T_PG_USER", postgres["user"])
    monkeypatch.setenv("T_PG_PASSWORD", "")
    monkeypatch.chdir(tmp_path)
    pg = {
        "protocol": "postgresql", "host": {"env": "T_PG_HOST"}, "port": postgres["port"],
        "database": postgres["database"], "username": {"env": "T_PG_USER"},
        "password": {"env": "T_PG_PASSWORD"},
    }
    dlt_type = "dag_tools.components.dlt_pipeline.component.DltPipelineComponent"

    def ref(name: str) -> Dict[str, str]:
        return {"component": "connections", "name": name}

    with create_defs_folder_sandbox() as sandbox:
        sandbox.scaffold_component(
            ConnectionsComponent, defs_path="connections",
            defs_yaml_contents={
                "type": "dag_tools.components.connections.component.ConnectionsComponent",
                "attributes": {
                    "connections": {"pg": pg},
                    "resources": {
                        name: {"class": "sql", "connection": "pg", "schema": schema, "get_source_fn": "dlt"}
                        for name, schema in (("landing_io_manager", "landing"), ("curated_io_manager", "curated"))
                    },
                },
            },
        )
        sandbox.scaffold_component(
            DltPipelineComponent, defs_path="ingest",
            defs_yaml_contents={"type": dlt_type, "attributes": {
                "source_config": {"connection": ref("pg"), "schema": "src"},
                "dest_config": {"io_manager": ref("landing_io_manager")},
                "pipelines": {"orders_p": {"sources": ["orders"]}},
            }},
        )
        sandbox.scaffold_component(
            DltPipelineComponent, defs_path="curate",
            defs_yaml_contents={"type": dlt_type, "attributes": {
                "source_config": {"upstream": {"component": "ingest", "pipeline": "orders_p"}},
                "dest_config": {"io_manager": ref("curated_io_manager")},
                "pipelines": {"curated_p": {"sources": ["orders"]}},
            }},
        )
        resources: Dict[str, Any] = {}
        assets: List[Any] = []
        for folder in ("connections", "ingest", "curate"):
            with sandbox.load_component_and_build_defs(defs_path=sandbox.defs_folder_path / folder) as (_, built):
                resources.update(built.resources or {})
                assets.extend(a for a in built.assets if isinstance(a, dg.AssetsDefinition))
        (curated_key,) = [k for a in assets for k in a.keys if "curated" in k.path]
        seen: Dict[str, Any] = {}

        @dg.asset(ins={"orders": dg.AssetIn(key=curated_key)})
        def downstream(orders: Any) -> None:
            seen["frame"] = orders

        result = dg.materialize([*assets, downstream], resources=resources)
    assert result.success
    frame = seen["frame"].sort_values("id")
    assert frame["id"].tolist() == [1, 2, 3]
    assert frame["item"].tolist() == ["a", "b", "c"]
