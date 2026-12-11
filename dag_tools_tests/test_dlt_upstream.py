"""A dlt stage reads what an upstream dlt stage wrote: source_config.upstream."""
from __future__ import annotations

import sqlite3
import types
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

import dagster as dg
import pytest

pytest.importorskip("dlt")
pytest.importorskip("yaml")

from dag_tools.components.connections import ConnectionsComponent  # noqa: E402
from dag_tools.components.dlt_pipeline import DltPipelineComponent  # noqa: E402
from dag_tools.components.dlt_pipeline.upstream import PIPELINE_METADATA  # noqa: E402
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
HAS_BUILD_DEFS = hasattr(dg.ComponentLoadContext, "build_defs")
UP = {"component": "ingest", "pipeline": "orders_p"}
SOURCE_PG = {"connection": {"component": "connections", "name": "pg"}, "schema": "src"}


def _fake_defs(
    schema: str = "landing", tables: Sequence[str] = ("orders",), pipeline: str = "orders_p",
    database: str = "warehouse", prefix: Sequence[str] = ("dlt",),
) -> dg.Definitions:
    """Definitions as the upstream component builds them, without building it."""
    specs = [
        dg.AssetSpec(
            key=dg.AssetKey([*prefix, database, schema, table]),
            metadata={PIPELINE_METADATA: pipeline},
        )
        for table in tables
    ]

    @dg.multi_asset(specs=specs, name=f"{pipeline}_{schema}")
    def built() -> None:
        return None

    return dg.Definitions(assets=[built])


class _Context:
    """Loads and builds components by path, or cannot do either.

    ``built`` holds definitions already built; any other path is built for real with a
    context of the same kind, as Dagster's ``build_defs`` does.
    """

    def __init__(
        self, path: Path, loaded: Dict[str, Any], can_load: bool = True, can_build: bool = True,
        built: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.path = path
        self._loaded = loaded
        self._built: Dict[str, Any] = {} if built is None else built
        if can_load:
            self.load_component = self._load
        if can_load and can_build:
            self.build_defs = self._build

    def _load(self, path: str) -> Any:
        return self._loaded[path]

    def _build(self, path: str) -> Any:
        if path not in self._built:
            self._built[path] = self._loaded[path].build_defs(
                _Context(self.path, self._loaded, built=self._built)
            )
        return self._built[path]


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
           real: bool = False, **kwargs: Any) -> Any:
    """Build ``component``; its upstream is a stand-in unless ``real`` (or ``built``) says otherwise."""
    if not real and "built" not in kwargs:
        kwargs["built"] = {"ingest": _fake_defs()}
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
    upstream = _build(ingest, tmp_path, world, real=True)
    own = {k.path[-1]: k for k in _keys(upstream)}
    assert read in own  # the upstream really wrote this name

    seen: List[Any] = []
    monkeypatch.setattr(module, "create_dlt_assets", lambda **kw: seen.append(kw["sources"]) or [])
    _build(_curate(tables=[read]), tmp_path, world, built={"ingest": upstream})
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


def _written_out(tmp_path: Path, driver_key: str = "drivername") -> DltPipelineComponent:
    """The sqlite-reading upstream with its destination written out, not read from an IO manager."""
    db = tmp_path / "s.db"
    with sqlite3.connect(db) as con:
        con.execute("CREATE TABLE IF NOT EXISTS orders (id INTEGER PRIMARY KEY)")
    return DltPipelineComponent(
        source_config={"drivername": "sqlite", "credentials": f"sqlite:///{db.as_posix()}",
                       "database": "main", "schema": "main"},
        dest_config={
            driver_key: "postgresql", "host": {"env": "T_PG_HOST"}, "port": 5432,
            "database": "warehouse", "username": {"env": "T_PG_USER"},
            "password": {"env": "T_PG_PASSWORD"},
        },
        pipelines={"orders_p": {"sources": ["orders"], "dest_schema": "landing"}},
    )


def _downstream_sees(
    ingest: DltPipelineComponent, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Dict[str, Any]:
    """What the downstream hands the factory when the upstream is built for real."""
    import dag_tools.components.dlt_pipeline.component as module

    world = _world(ingest)
    upstream = _build(ingest, tmp_path, world, real=True)
    seen: List[Dict[str, Any]] = []
    with monkeypatch.context() as patch:
        patch.setattr(module, "create_dlt_assets", lambda **kw: seen.append(kw) or [])
        _build(_curate(), tmp_path, world, built={"ingest": upstream})
    return {"keys": _keys(upstream), "call": seen[-1]}


@pytest.mark.parametrize("driver_key", ["drivername", "protocol", "resource"])
def test_a_written_out_destination_gives_the_keys_and_login_the_io_manager_gives(
    driver_key: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pg_env: None
) -> None:
    # `protocol` and `resource` are the factory's other spellings of the driver; the
    # downstream login carries it as `drivername` whichever one the upstream wrote.
    via_io = _downstream_sees(_sqlite_ingest(tmp_path, ["orders"], None), tmp_path, monkeypatch)
    written = _downstream_sees(_written_out(tmp_path, driver_key), tmp_path, monkeypatch)
    assert written["call"]["source_config"]["drivername"] == "postgresql"
    assert written["keys"] == via_io["keys"]
    assert written["call"]["sources"] == via_io["call"]["sources"] == via_io["keys"]
    assert written["call"]["source_config"] == via_io["call"]["source_config"]
    assert written["call"]["source_config"]["schema"] == "landing"


def test_an_upstream_that_reads_something_else_is_read_by_the_assets_it_built(tmp_path: Path) -> None:
    # Refusal (b), "a source kind other than a SQL database", is gone: every source kind's
    # assets are keyed by the same translator, so the built keys are read whatever the kind.
    other = DltPipelineComponent(
        source_config={"type": "sql_database", "drivername": "sqlite"},
        dest_config={"drivername": "postgresql", "host": "h", "database": "warehouse"},
        pipelines={"orders_p": {"sources": ["orders"], "dest_schema": "landing"}},
    )
    _build(_curate(), tmp_path, _world(other))


def test_an_upstream_that_built_no_asset_for_the_pipeline_is_refused(tmp_path: Path) -> None:
    _refused(_curate(), tmp_path, "built no assets carrying 'dag_tools/dlt_pipeline'",
             built={"ingest": _fake_defs(pipeline="another_p")})


def test_two_tables_with_one_last_segment_are_refused_naming_both(tmp_path: Path) -> None:
    both = dg.Definitions(assets=[
        _fake_defs(schema="a").assets[0], _fake_defs(schema="b").assets[0],  # type: ignore[index]
    ])
    _refused(_curate(), tmp_path, r"built 'dlt/warehouse/a/orders' and 'dlt/warehouse/b/orders'.*table 'orders'",
             built={"ingest": both})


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


def test_a_clickhouse_destination_is_refused_with_its_reason(tmp_path: Path) -> None:
    _refused(_curate(), tmp_path, r"'clickhouse'.*`<schema>___<table>`", _world(_ingest(io="clickhouse_io_manager")))


@pytest.mark.parametrize("driver_key", ["drivername", "protocol"])
def test_a_snowflake_destination_is_refused_with_its_reason(driver_key: str, tmp_path: Path) -> None:
    flake = DltPipelineComponent(
        source_config={"drivername": "sqlite"},
        dest_config={driver_key: "snowflake", "database": "w"},
        pipelines={"orders_p": {"sources": ["orders"]}},
    )
    _refused(_curate(), tmp_path, r"'snowflake'.*`<database>__<schema>__<table>`", _world(flake))


def test_a_dagster_without_load_component_is_refused_by_name(tmp_path: Path) -> None:
    _refused(_curate(), tmp_path, r"Dagster 1.12.3 or newer; Dagster \S+ is installed", can_load=False)


def test_a_dagster_with_load_component_but_no_build_defs_is_refused_by_name(tmp_path: Path) -> None:
    _refused(_curate(), tmp_path,
             r"needs a Dagster whose load context has `build_defs` \(1\.12\.3 or newer\); Dagster \S+ is installed",
             can_build=False)


def test_a_circle_of_stages_is_refused_naming_both(tmp_path: Path, pg_env: None) -> None:
    def stage(other: str, name: str) -> DltPipelineComponent:
        return DltPipelineComponent(
            source_config={"upstream": {"component": other, "pipeline": f"{other}_p"}},
            dest_config={"io_manager": {"component": "connections", "name": "curated_io_manager"}},
            pipelines={f"{name}_p": {"sources": ["orders"]}},
        )

    world = {**_world(), "a": stage("b", "a"), "b": stage("a", "b")}
    _refused(stage("b", "a"), tmp_path, r"in a circle: a:a_p -> b:b_p -> a:a_p|in a circle: b:b_p -> a:a_p -> b:b_p",
             world, real=True)


# 4. the dependency reaches the multi_asset before it is built --------------------------------

def test_the_downstream_asset_depends_on_the_upstream_asset(tmp_path: Path, pg_env: None) -> None:
    ingest = _sqlite_ingest(tmp_path, ["orders"], None)
    world = _world(ingest)
    up = _build(ingest, tmp_path, world, real=True)
    down = _build(_curate(), tmp_path, world, built={"ingest": up})
    (up_key,) = _keys(up)
    (down_key,) = _keys(down)
    graph = dg.Definitions(assets=[*up.assets, *down.assets], resources={**up.resources, "landing_io_manager": dg.mem_io_manager, "curated_io_manager": dg.mem_io_manager}).resolve_asset_graph()
    assert graph.get(down_key).parent_keys == {up_key}
    order = list(graph.toposorted_asset_keys)
    assert order.index(up_key) < order.index(down_key)


# 5. the stamp, and a filesystem upstream ----------------------------------------------------

def test_each_asset_carries_the_pipeline_that_built_it(tmp_path: Path, pg_env: None) -> None:
    db = tmp_path / "s.db"
    with sqlite3.connect(db) as con:
        for table in ("a", "b"):
            con.execute(f'CREATE TABLE "{table}" (id INTEGER PRIMARY KEY)')
    component = DltPipelineComponent(
        source_config={"drivername": "sqlite", "credentials": f"sqlite:///{db.as_posix()}",
                       "database": "main", "schema": "main"},
        dest_config={"drivername": "duckdb", "credentials": str(tmp_path / "w.duckdb"), "database": "w"},
        pipelines={"first_p": {"sources": ["a"], "name": "first"}, "second_p": {"sources": ["b"], "name": "second"}},
    )
    defs = component.build_defs(types.SimpleNamespace(path=tmp_path))  # type: ignore[arg-type]
    stamped = {
        spec.key.path[-1]: spec.metadata[PIPELINE_METADATA]
        for a in defs.assets if isinstance(a, dg.AssetsDefinition) for spec in a.specs
    }
    assert stamped == {"a": "first_p", "b": "second_p"}


def _filesystem_stages(tmp_path: Path) -> Dict[str, Any]:
    db = tmp_path / "s.db"
    with sqlite3.connect(db) as con:
        con.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, item TEXT)")
        con.executemany("INSERT INTO orders VALUES (?, ?)", [(1, "a"), (2, "b")])
    bucket = (tmp_path / "bucket").resolve().as_uri()
    first = DltPipelineComponent(
        source_config={"drivername": "sqlite", "credentials": f"sqlite:///{db.as_posix()}",
                       "database": "main", "schema": "main"},
        dest_config={"drivername": "filesystem", "destination": {"bucket_url": bucket},
                     "endpoint_url": "http://store.example:9000", "aws_access_key_id": "k",
                     "aws_secret_access_key": "s"},
        pipelines={"orders_p": {"sources": ["orders"], "dest_schema": "landing"}},
    )
    return {"bucket": bucket, "first": first}


def test_a_filesystem_upstream_gives_its_keys_with_the_distinction_and_the_bucket(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    parts = _filesystem_stages(tmp_path)
    seen = _downstream_sees(parts["first"], tmp_path, monkeypatch)
    (up_key,) = seen["keys"]
    assert up_key.path[-3:] == ["main", "landing", "orders"] or up_key.path[-2:] == ["landing", "orders"]
    assert len(up_key.path) > 4  # the distinction segments sit between `dlt` and the database
    assert seen["call"]["sources"] == [up_key]
    login = seen["call"]["source_config"]
    assert login["destination"] == {"bucket_url": parts["bucket"]}
    assert login["drivername"] == "filesystem"
    assert set(login) <= {"drivername", "destination", "endpoint_url", "aws_access_key_id", "aws_secret_access_key"}


def test_a_dev_loader_run_moves_the_rows_through_both_filesystem_stages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two real stages through the dev loader: sqlite to a local bucket, then bucket to duckdb."""
    import duckdb
    import yaml
    from dag_tools.dlt_dev import build_runnables_from_defs

    monkeypatch.chdir(tmp_path)
    parts = _filesystem_stages(tmp_path)
    root = tmp_path / "defs"
    for name in ("first", "second"):
        (root / name).mkdir(parents=True)
    dest_first = parts["first"].dest_config  # keys that pick the credentials class; a file:// bucket ignores them
    docs = {
        "first": {"source_config": {"drivername": "sqlite", "database": "main", "schema": "main",
                                   "credentials": f"sqlite:///{(tmp_path / 's.db').as_posix()}"},
                  "dest_config": dest_first,
                  "pipelines": {"orders_p": {"sources": ["orders"], "dest_schema": "landing"}}},
        "second": {"source_config": {"upstream": {"component": "first", "pipeline": "orders_p"}},
                   "dest_config": {"drivername": "duckdb", "credentials": str(tmp_path / "w.duckdb"),
                                   "database": "warehouse", "schema": "curated"},
                   "pipelines": {"orders_q": {"sources": ["orders"]}}},
    }
    for name, attributes in docs.items():
        (root / name / "defs.yaml").write_text(
            yaml.safe_dump({"type": "dag_tools.DltPipelineComponent", "attributes": attributes})
        )
    from dag_tools.dlt_dev import DefsError

    with pytest.raises(DefsError, match=r"--tables names \['nope'\].*Tables: \['orders'\]"):
        build_runnables_from_defs(str(root / "second" / "defs.yaml"), "orders_q", tables=["nope"])
    # The first stage lands in the bucket its dest_config names; the second is redirected to a
    # local DuckDB file, as `dagtools dlt --destination` does for a warehouse it cannot reach.
    for name, pipeline, override in (
        ("first", "orders_p", None), ("second", "orders_q", str(tmp_path / "w.duckdb")),
    ):
        for runnable in build_runnables_from_defs(
            str(root / name / "defs.yaml"), pipeline, destination=override
        ):
            # The component's run passes the filesystem default `loader_file_format: parquet`
            # itself; a dev runnable's run() does not, so the first stage is told.
            runnable.run(**({"loader_file_format": "parquet"} if name == "first" else {}))
    written = sorted(p for p in (tmp_path / "bucket").rglob("*.parquet"))
    assert written, "the first stage wrote no parquet file to the bucket"
    con = duckdb.connect(str(tmp_path / "w.duckdb"), read_only=True)
    try:
        assert sorted(r[0] for r in con.execute("SELECT id FROM curated.orders").fetchall()) == [1, 2]
    finally:
        con.close()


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
    from dag_tools_tests.pg_fixture import skip_where_pgserver_has_no_wheel

    skip_where_pgserver_has_no_wheel()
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


@pytest.mark.skipif(not HAS_BUILD_DEFS, reason="needs a Dagster whose load context has build_defs")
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
