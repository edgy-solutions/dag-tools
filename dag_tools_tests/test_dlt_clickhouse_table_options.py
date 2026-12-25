"""``table_config.<table>.clickhouse``: engine, sort, partition, low_cardinality, codecs, settings.

No server is involved. dlt's job client builds CREATE and ALTER SQL without a
connection, so the statements are asserted directly. Nothing here was run
against a ClickHouse server.
"""
import sqlite3

import pytest

pytest.importorskip("dlt")
pytest.importorskip("dagster_dlt")

import dlt
from dlt.destinations.adapters import clickhouse_adapter

from dag_tools.asset_wrappers import clickhouse_options as co
from dag_tools.asset_wrappers import dlt_assets_parsing as parsing
from dag_tools.asset_wrappers.clickhouse_destination import (
    ClickHouseWithLowCardinality,
    LowCardinalityTypeMapper,
)
from dag_tools.asset_wrappers.clickhouse_options import LOW_CARDINALITY_HINT, parse_clickhouse_block
from dag_tools.asset_wrappers.dlt_assets_factory import DltAssetGroupConfig, TableSpec
from dag_tools_tests._dlt_component_helpers import load_component

CREDS = "clickhouse://u:p@localhost:9000/db"


@pytest.fixture(autouse=True)
def _own_pipeline_state(tmp_path, monkeypatch):
    """Pipeline state lives in the test's folder, so no run reads another's."""
    from dlt.common.runtime import run_context

    context = run_context.active()
    original = context.get_data_entity
    home = tmp_path / "dlt_home"

    def get_data_entity(entity):
        if entity == "pipelines":
            return (home / "pipelines").as_posix()
        return original(entity)

    monkeypatch.setattr(context, "get_data_entity", get_data_entity)
    monkeypatch.chdir(tmp_path)


COLUMNS = {
    "id": {"name": "id", "data_type": "bigint", "nullable": False},
    "region": {"name": "region", "data_type": "text", "nullable": False},
    "status": {"name": "status", "data_type": "text", "nullable": True},
    "event_date": {"name": "event_date", "data_type": "date", "nullable": False},
    "payload": {"name": "payload", "data_type": "text", "nullable": True},
}


def _resource(columns=None):
    return dlt.resource(
        [{"id": 1}], name="events", columns=dict(columns or COLUMNS), write_disposition="append"
    )


def _sql(destination, resource, generate_alter=False, only=None):
    """The statement dlt's job client builds for ``resource``'s table."""
    schema = dlt.source(lambda: resource, name="src")().discover_schema()
    cfg = destination.configuration(destination.spec(credentials=destination.config_params["credentials"]))
    client = destination.client(schema, cfg._bind_dataset_name("ds"))
    cols = list(schema.tables["events"]["columns"].values())
    if only:
        cols = [c for c in cols if c["name"] in only]
    return client._get_table_update_sql("events", cols, generate_alter)[0]


def _stock():
    return dlt.destinations.clickhouse(credentials=CREDS)


def _custom():
    return ClickHouseWithLowCardinality(credentials=CREDS)


def _opts(**kw):
    return parse_clickhouse_block("p", "events", kw)


def _applied(opts, columns=None):
    resource = _resource(columns)

    class Src:
        resources = {"events": resource}

    co.apply_clickhouse_options(Src, {"events": opts})
    return resource


# --- generated SQL -------------------------------------------------------------------


def test_engine_sort_partition_and_settings_reach_the_create_statement():
    resource = _applied(_opts(
        engine="shared_merge_tree", sort=["region", "event_date", "id"],
        partition="toYYYYMM(event_date)", settings={"index_granularity": 8192},
    ))
    sql = _sql(_custom(), resource)
    assert "ENGINE = SharedMergeTree" in sql
    assert "ORDER BY (region, event_date, id)" in sql
    assert "PARTITION BY toYYYYMM(event_date)" in sql
    assert "SETTINGS index_granularity = 8192" in sql


def test_replicated_and_plain_merge_tree_engines():
    assert "ENGINE = ReplicatedMergeTree" in _sql(_custom(), _applied(_opts(engine="replicated_merge_tree")))
    assert "ENGINE = MergeTree" in _sql(_custom(), _applied(_opts(engine="merge_tree")))


def test_a_not_nullable_low_cardinality_column_renders_low_cardinality_string():
    sql = _sql(_custom(), _applied(_opts(low_cardinality=["region"])))
    assert "`region` LowCardinality(String)" in sql
    assert "Nullable(LowCardinality" not in sql


def test_a_nullable_low_cardinality_column_wraps_nullable_inside():
    sql = _sql(_custom(), _applied(_opts(low_cardinality=["status"])))
    assert "`status` LowCardinality(Nullable(String))" in sql
    assert "Nullable(LowCardinality" not in sql


def test_codecs_render_on_the_column():
    sql = _sql(_custom(), _applied(_opts(codecs={"payload": "ZSTD(3)"})))
    assert "`payload` Nullable(String) CODEC(ZSTD(3))" in sql


def test_added_columns_get_the_codec_and_low_cardinality_in_an_alter():
    resource = _applied(_opts(low_cardinality=["status"], codecs={"payload": "ZSTD(3)"}))
    sql = _sql(_custom(), resource, generate_alter=True, only={"status", "payload"})
    assert sql.startswith("ALTER TABLE")
    assert "`status` LowCardinality(Nullable(String))" in sql
    assert "CODEC(ZSTD(3))" in sql
    assert "ENGINE" not in sql and "ORDER BY" not in sql


def test_a_column_that_is_not_hinted_is_untouched_beside_a_hinted_one():
    sql = _sql(_custom(), _applied(_opts(low_cardinality=["region"])))
    assert "`status` Nullable(String)" in sql
    assert "`payload` Nullable(String)" in sql


@pytest.mark.parametrize("alter", [False, True])
def test_control_with_no_hint_the_sql_is_byte_identical_to_stock_dlt(alter):
    stock = _sql(_stock(), _resource(), generate_alter=alter)
    custom = _sql(_custom(), _resource(), generate_alter=alter)
    assert stock == custom
    assert "LowCardinality" not in custom


def test_control_a_table_adapter_with_no_low_cardinality_is_byte_identical_to_stock_dlt():
    opts = _opts(engine="merge_tree", sort=["id"], codecs={"payload": "ZSTD(3)"})
    assert _sql(_stock(), _applied(opts)) == _sql(_custom(), _applied(opts))


def test_the_type_mapper_strips_low_cardinality_like_nullable():
    mapper = LowCardinalityTypeMapper(_custom().capabilities())
    for wrapped in ("LowCardinality(String)", "LowCardinality(Nullable(String))", "Nullable(LowCardinality(String))"):
        assert mapper.from_destination_type(wrapped) == mapper.from_destination_type("String")
    assert mapper.from_destination_type("LowCardinality(String)")["data_type"] == "text"


def test_a_low_cardinality_hint_on_a_non_text_column_is_refused_by_the_client():
    cols = dict(COLUMNS)
    cols["id"] = {**cols["id"], LOW_CARDINALITY_HINT: True}
    with pytest.raises(ValueError, match="only text columns"):
        _sql(_custom(), _resource(cols))


def test_replacing_merge_tree_with_a_version_renders_the_version_argument():
    resource = _applied(_opts(engine="replacing_merge_tree", version="event_date", sort=["region", "id"]))
    sql = _sql(_custom(), resource)
    assert "ENGINE = ReplacingMergeTree(`event_date`)" in sql
    assert "ORDER BY (region, id)" in sql


def test_replacing_merge_tree_without_a_version_has_no_argument():
    sql = _sql(_custom(), _applied(_opts(engine="replacing_merge_tree", sort=["id"])))
    assert "ENGINE = ReplacingMergeTree" in sql
    assert "ReplacingMergeTree(" not in sql
    assert "ORDER BY (id)" in sql


def test_a_table_with_no_block_is_unchanged_by_the_replacing_support():
    assert _sql(_stock(), _resource()) == _sql(_custom(), _resource())
    assert "ReplacingMergeTree" not in _sql(_custom(), _resource())


# --- the destination is the subclass only on request --------------------------------


def _creds():
    from dag_tools.utils.credentials import get_credentials  # noqa: F401
    from dlt.destinations.impl.clickhouse.configuration import ClickHouseCredentials

    return ClickHouseCredentials(CREDS)


def test_get_destination_returns_stock_dlt_without_a_block_and_the_subclass_with_one():
    plain = parsing.get_destination(_creds(), {})
    assert type(plain).__name__ == "clickhouse"
    assert not isinstance(plain, ClickHouseWithLowCardinality)
    opted = parsing.get_destination(_creds(), {}, clickhouse_options=True)
    assert isinstance(opted, ClickHouseWithLowCardinality)
    assert opted.destination_type == plain.destination_type
    assert opted.destination_name == plain.destination_name


# --- refusals at load --------------------------------------------------------------


def test_an_unknown_key_in_the_block_is_refused_naming_pipeline_table_and_field():
    with pytest.raises(ValueError) as e:
        parse_clickhouse_block("pipe", "events", {"sorts": ["id"]})
    msg = str(e.value)
    assert "pipe" in msg and "events" in msg and "sorts" in msg


def test_replacing_is_an_unknown_key():
    with pytest.raises(ValueError, match="replacing"):
        parse_clickhouse_block("pipe", "events", {"replacing": "updated_at"})


def test_version_without_the_replacing_engine_is_refused_at_parse_time():
    for block in ({"version": "event_date"}, {"engine": "merge_tree", "version": "event_date"}):
        with pytest.raises(ValueError) as e:
            parse_clickhouse_block("pipe", "events", block)
        msg = str(e.value)
        assert "pipe" in msg and "events" in msg and "version" in msg and "replacing_merge_tree" in msg


def test_replacing_merge_tree_parses_with_and_without_a_version():
    assert parse_clickhouse_block("pipe", "events", {"engine": "replacing_merge_tree"}).version is None
    opts = parse_clickhouse_block("pipe", "events", {"engine": "replacing_merge_tree", "version": "event_date"})
    assert opts.version == "event_date"


@pytest.mark.parametrize("block, field", [
    ({"sort": []}, "sort"),
    ({"partition": " "}, "partition"),
    ({"codecs": {"payload": ""}}, "codecs.payload"),
    ({"settings": {"a": [1]}}, "settings"),
])
def test_empty_or_malformed_values_are_refused_naming_the_field(block, field):
    with pytest.raises(ValueError, match=field):
        parse_clickhouse_block("pipe", "events", block)


def test_a_block_on_a_destination_that_is_not_clickhouse_is_refused():
    options = {"events": _opts(sort=["id"])}
    with pytest.raises(ValueError) as e:
        co.refuse_unless_clickhouse("pipe", options, "duckdb")
    assert "pipe" in str(e.value) and "table_config.events.clickhouse" in str(e.value)
    co.refuse_unless_clickhouse("pipe", options, "clickhouse")
    co.refuse_unless_clickhouse("pipe", {}, "duckdb")


def test_select_columns_that_drops_a_named_column_is_refused_at_load():
    spec = {"events": TableSpec(primary_key="id", clickhouse=_opts(low_cardinality=["region"]))}
    with pytest.raises(ValueError, match="pipe.*events.*low_cardinality.*region"):
        co.collect_clickhouse_options("pipe", spec, {"events": ["id"]})
    out = co.collect_clickhouse_options("pipe", spec, {"events": ["id", "region"]})
    assert set(out) == {"events"}


def test_select_columns_that_drops_the_version_column_is_refused_at_load():
    spec = {"events": TableSpec(
        primary_key="id", clickhouse=_opts(engine="replacing_merge_tree", version="event_date"),
    )}
    with pytest.raises(ValueError, match="pipe.*events.*version.*event_date"):
        co.collect_clickhouse_options("pipe", spec, {"events": ["id"]})
    assert set(co.collect_clickhouse_options("pipe", spec, {"events": ["id", "event_date"]})) == {"events"}


def _rmt(**kw):
    return {"events": _opts(engine="replacing_merge_tree", **kw)}


@pytest.mark.parametrize("disposition", ["merge", "replace", {"disposition": "merge", "strategy": "scd2"}])
def test_replacing_merge_tree_on_a_table_that_does_not_append_is_refused(disposition):
    hints = {"events": {"write_disposition": disposition, "incremental": {"cursor_path": "id"}}}
    with pytest.raises(ValueError) as e:
        co.refuse_replacing_merge_tree_loads("pipe", _rmt(), hints, None, True)
    msg = str(e.value)
    assert "pipe" in msg and "events" in msg and "replacing_merge_tree" in msg and "append" in msg


def test_a_pipeline_level_merge_disposition_is_refused_too():
    hints = {"events": {"incremental": {"cursor_path": "id"}}}
    with pytest.raises(ValueError, match="pipe.*events.*'merge'"):
        co.refuse_replacing_merge_tree_loads("pipe", _rmt(), hints, "merge", True)
    # a table hint beats the pipeline's disposition
    hints["events"]["write_disposition"] = "append"
    co.refuse_replacing_merge_tree_loads("pipe", _rmt(), hints, "merge", True)


def test_replacing_merge_tree_on_a_sql_table_with_no_cursor_is_refused():
    with pytest.raises(ValueError) as e:
        co.refuse_replacing_merge_tree_loads("pipe", _rmt(), {"events": {"primary_key": "id"}}, None, True)
    msg = str(e.value)
    assert "pipe" in msg and "events" in msg and "cursor" in msg and "load: window" in msg
    # a file source is not replaced by build_dlt_source
    co.refuse_replacing_merge_tree_loads("pipe", _rmt(), {"events": {"primary_key": "id"}}, None, False)


def test_replacing_merge_tree_with_append_and_a_cursor_is_accepted():
    hints = {"events": {"incremental": {"cursor_path": "id"}}}
    co.refuse_replacing_merge_tree_loads("pipe", _rmt(), hints, None, True)
    co.refuse_replacing_merge_tree_loads("pipe", _rmt(), hints, "append", True)


def test_other_engines_are_not_checked_for_disposition():
    options = {"events": _opts(engine="merge_tree")}
    co.refuse_replacing_merge_tree_loads("pipe", options, {"events": {"write_disposition": "merge"}}, None, True)


def test_a_table_with_no_block_collects_nothing():
    assert co.collect_clickhouse_options("pipe", {"events": TableSpec(primary_key="id")}) == {}


# --- refusals at run time, on reflected columns --------------------------------------


def _sqlite_columns(tmp_path):
    from dlt.sources.credentials import ConnectionStringCredentials

    path = tmp_path / "s.db"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, region TEXT, qty INTEGER)")
    conn.commit()
    conn.close()
    creds = ConnectionStringCredentials(f"sqlite:///{path.as_posix()}")
    return co.reflect_sql_columns(creds, None, ["events", "absent"])


def test_the_source_columns_are_read_before_the_run(tmp_path):
    cols = _sqlite_columns(tmp_path)
    assert cols == {"events": {"id": "integer", "region": "text", "qty": "integer"}}


def test_reflected_columns_pass_when_every_named_column_is_a_text_column(tmp_path):
    opts = _opts(low_cardinality=["region"], sort=["id"])
    co.check_reflected_columns("pipe", _sqlite_columns(tmp_path), {"events": opts})


def test_a_low_cardinality_column_the_table_does_not_have_is_refused_before_loading(tmp_path):
    with pytest.raises(ValueError, match="pipe.*events.*low_cardinality.*nope"):
        co.check_reflected_columns("pipe", _sqlite_columns(tmp_path), {"events": _opts(low_cardinality=["nope"])})


def test_a_low_cardinality_column_that_is_not_text_is_refused_before_loading(tmp_path):
    with pytest.raises(ValueError, match="pipe.*events.*low_cardinality.*qty.*text"):
        co.check_reflected_columns("pipe", _sqlite_columns(tmp_path), {"events": _opts(low_cardinality=["qty"])})


def test_a_sort_or_codec_column_the_table_does_not_have_is_refused(tmp_path):
    cols = _sqlite_columns(tmp_path)
    for opts in (_opts(sort=["nope"]), _opts(codecs={"nope": "ZSTD(1)"})):
        with pytest.raises(ValueError, match="events.*nope"):
            co.check_reflected_columns("pipe", cols, {"events": opts})


def test_a_failed_check_stops_the_run_before_the_destination_is_asked():
    class Boom:
        def destination_client(self):
            raise AssertionError("the destination must not be asked")

    cols = {"events": {"id": "integer"}}
    with pytest.raises(ValueError, match="nope"):
        co.prepare_clickhouse_run("pipe", Boom(), cols, {"events": _opts(low_cardinality=["nope"])})


def test_the_hints_survive_a_real_deferred_extract(tmp_path):
    """dlt's deferred reflection must not drop the options on its way to the schema."""
    from dlt.sources.credentials import ConnectionStringCredentials
    from dlt.sources.sql_database import sql_database

    path = tmp_path / "s2.db"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, region TEXT, payload TEXT)")
    conn.execute("INSERT INTO events VALUES (1, 'a', 'x')")
    conn.commit()
    conn.close()
    source = sql_database(
        credentials=ConnectionStringCredentials(f"sqlite:///{path.as_posix()}"),
        table_names=["events"], defer_table_reflect=True,
    )
    opts = _opts(engine="merge_tree", sort=["id"], low_cardinality=["region"], codecs={"payload": "ZSTD(3)"})
    co.apply_clickhouse_options(source, {"events": opts})
    pipeline = dlt.pipeline("hints_p", destination=dlt.destinations.duckdb((tmp_path / "d.duckdb").as_posix()))
    pipeline.extract(source)
    table = pipeline.default_schema.tables["events"]
    assert table["x-table-engine-type"] == "merge_tree"
    assert table["columns"]["region"][LOW_CARDINALITY_HINT] is True
    assert table["columns"]["payload"]["x-clickhouse-codec"] == "ZSTD(3)"
    assert table["columns"]["region"]["data_type"] == "text"


# --- existing tables -------------------------------------------------------------------


class _Client:
    def __init__(self, existing):
        self.existing = existing

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def get_storage_table(self, name):
        return name in self.existing, {}


class _Pipeline:
    pipeline_name = "pipe_pipeline"

    def __init__(self, existing):
        self.existing = existing

    def destination_client(self):
        return _Client(self.existing)


def test_one_info_line_per_existing_table_and_none_for_a_new_one(caplog):
    options = {"old": _opts(sort=["id"]), "new": _opts(sort=["id"])}
    with caplog.at_level("INFO", logger=co.logger.name):
        co.log_existing_tables(_Pipeline({"old"}), options)
    lines = [r.getMessage() for r in caplog.records]
    assert len(lines) == 1 and "'old'" in lines[0] and "applies only to tables dlt creates" in lines[0]


def test_no_block_means_no_destination_is_asked(caplog):
    class Boom:
        def destination_client(self):
            raise AssertionError("must not be called")

    co.prepare_clickhouse_run("pipe", Boom(), {}, {})


def _columns(**types):
    return {"events": {"id": "bigint", "event_date": "date", "updated_at": "timestamp", **types}}


def test_a_version_column_the_source_does_not_have_is_refused():
    with pytest.raises(ValueError, match="pipe.*events.*version.*'nope'"):
        co.check_reflected_columns("pipe", _columns(), _rmt(version="nope"))


@pytest.mark.parametrize("column, type_name", [("id", "bigint"), ("note", "text")])
def test_a_version_column_that_is_not_a_date_or_timestamp_is_refused(column, type_name):
    with pytest.raises(ValueError) as e:
        co.check_reflected_columns("pipe", _columns(note="text"), _rmt(version=column))
    msg = str(e.value)
    assert "pipe" in msg and "events" in msg and column in msg and type_name in msg
    assert "date" in msg and "timestamp" in msg


@pytest.mark.parametrize("column", ["event_date", "updated_at"])
def test_a_date_or_timestamp_version_column_passes(column):
    co.check_reflected_columns("pipe", _columns(), _rmt(version=column))


def test_reflection_names_temporal_columns_date_and_timestamp(tmp_path):
    from dlt.sources.credentials import ConnectionStringCredentials

    path = tmp_path / "t.db"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE events (id INTEGER, d DATE, ts TIMESTAMP, dt DATETIME, note TEXT)")
    conn.commit()
    conn.close()
    cols = co.reflect_sql_columns(ConnectionStringCredentials(f"sqlite:///{path.as_posix()}"), None, ["events"])
    assert cols["events"]["d"] == "date"
    assert cols["events"]["ts"] == "timestamp" and cols["events"]["dt"] == "timestamp"
    assert cols["events"]["note"] == "text"


# --- the YAML loads through the component ----------------------------------------------


def _pipelines(**block):
    return {"p": {
        "name": "alpha", "dest_schema": "raw", "sources": ["widgets"],
        "table_config": {"widgets": {"primary_key": "id", "cursor": "id", "clickhouse": block}},
    }}


CH_DEST = {
    "type": "clickhouse", "drivername": "clickhouse", "host": "localhost", "port": 9000,
    "username": "u", "password": "p", "database": "db", "schema": "raw",
}


def _chain(exc):
    """Every message in an exception's cause chain: dagster wraps the load error."""
    out, seen = [], set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        out.append(str(exc))
        exc = exc.__cause__ or exc.__context__
    return " | ".join(out)


def test_the_component_refuses_a_block_on_a_duckdb_destination(tmp_path, monkeypatch):
    with pytest.raises(Exception) as e:
        load_component(tmp_path, monkeypatch, pipelines=_pipelines(sort=["id"]))
    assert "pipeline 'alpha': table_config.widgets.clickhouse is set" in _chain(e.value)
    assert "'duckdb'" in _chain(e.value)


def _rmt_pipelines(table_config, **extra):
    return {"p": {
        "name": "alpha", "dest_schema": "raw", "sources": ["widgets"],
        "table_config": {"widgets": table_config}, **extra,
    }}


def test_the_component_refuses_replacing_merge_tree_on_a_sql_table_with_no_cursor(tmp_path, monkeypatch):
    block = {"engine": "replacing_merge_tree"}
    with pytest.raises(Exception) as e:
        load_component(
            tmp_path, monkeypatch, extra_attrs={"dest_config": {**CH_DEST}},
            pipelines=_rmt_pipelines({"primary_key": "id", "clickhouse": block}),
        )
    msg = _chain(e.value)
    assert "pipeline 'p'" in msg and "table_config.widgets.clickhouse" in msg and "no cursor" in msg


def test_the_component_refuses_replacing_merge_tree_with_a_merge_hint(tmp_path, monkeypatch):
    block = {"engine": "replacing_merge_tree"}
    with pytest.raises(Exception) as e:
        load_component(
            tmp_path, monkeypatch, extra_attrs={"dest_config": {**CH_DEST}},
            pipelines=_rmt_pipelines(
                {"primary_key": "id", "cursor": "id", "clickhouse": block},
                hints={"widgets": {"write_disposition": "merge"}},
            ),
        )
    assert "'merge'" in _chain(e.value) and "table_config.widgets.clickhouse" in _chain(e.value)


def test_the_component_accepts_replacing_merge_tree_with_load_window(tmp_path, monkeypatch):
    defs = load_component(
        tmp_path, monkeypatch, extra_attrs={"dest_config": {**CH_DEST}},
        pipelines=_rmt_pipelines({
            "primary_key": "id", "cursor": "id", "load": "window", "window_delete": "mutation",
            "clickhouse": {"engine": "replacing_merge_tree", "version": "id"},
        }),
    )
    assert list(defs.assets)


def test_the_component_refuses_an_unknown_key_in_the_block(tmp_path, monkeypatch):
    with pytest.raises(Exception) as e:
        load_component(tmp_path, monkeypatch, pipelines=_pipelines(bogus=1))
    assert "pipeline 'p': table_config.widgets.clickhouse refused: bogus" in _chain(e.value)


def test_the_component_loads_a_block_and_builds_the_subclass_destination(tmp_path, monkeypatch):
    seen = []
    real = parsing.get_destination

    def spy(*a, **k):
        dest = real(*a, **k)
        seen.append(dest)
        return dest

    monkeypatch.setattr(parsing, "get_destination", spy)
    defs = load_component(
        tmp_path, monkeypatch, pipelines=_pipelines(sort=["id"], low_cardinality=["name"]),
        extra_attrs={"dest_config": {**CH_DEST}},
    )
    assert list(defs.assets)
    assert seen and all(isinstance(d, ClickHouseWithLowCardinality) for d in seen)


def test_control_a_pipeline_without_a_block_gets_stock_dlt(tmp_path, monkeypatch):
    seen = []
    real = parsing.get_destination

    def spy(*a, **k):
        dest = real(*a, **k)
        seen.append(dest)
        return dest

    monkeypatch.setattr(parsing, "get_destination", spy)
    pipelines = {"p": {
        "name": "alpha", "dest_schema": "raw", "sources": ["widgets"],
        "table_config": {"widgets": {"primary_key": "id", "cursor": "id"}},
    }}
    load_component(tmp_path, monkeypatch, pipelines=pipelines, extra_attrs={"dest_config": {**CH_DEST}})
    assert seen and not any(isinstance(d, ClickHouseWithLowCardinality) for d in seen)


def test_the_group_config_carries_the_options_as_a_field():
    cfg = DltAssetGroupConfig(name="p", clickhouse_options={"t": {"sort": ["id"]}})
    assert cfg.clickhouse_options["t"].sort == ["id"]


# --- a run checks columns before it loads ----------------------------------------------


def _runnable(tmp_path, opts):
    from dag_tools_tests._dlt_component_helpers import make_source_db

    make_source_db(tmp_path)
    source_config = {
        "type": "sql_database", "drivername": "sqlite",
        "credentials": f"sqlite:///{(tmp_path / 'source.db').as_posix()}",
        "database": "main", "schema": "main",
    }
    dest_config = {
        "type": "duckdb", "drivername": "duckdb",
        "credentials": (tmp_path / "w.duckdb").as_posix(), "database": "warehouse", "schema": "raw",
    }
    config = DltAssetGroupConfig(name="alpha", clickhouse_options={"widgets": opts})
    dest = dlt.destinations.duckdb((tmp_path / "w.duckdb").as_posix())
    [runnable] = parsing.build_dlt_runnables(
        ["widgets"], source_config, dest_config, config, destination_override=dest
    )
    return runnable


def test_a_run_refuses_a_missing_column_before_anything_is_loaded(tmp_path):
    runnable = _runnable(tmp_path, _opts(low_cardinality=["nope"]))
    with pytest.raises(ValueError, match="alpha.*widgets.*low_cardinality.*nope"):
        runnable.run()
    assert not (tmp_path / "w.duckdb").exists() or not runnable.pipeline.default_schema.tables.get("widgets")


def test_control_a_run_with_a_complete_block_loads(tmp_path):
    import duckdb

    runnable = _runnable(tmp_path, _opts(low_cardinality=["name"], sort=["id"]))
    runnable.run()
    con = duckdb.connect((tmp_path / "w.duckdb").as_posix(), read_only=True)
    try:
        assert con.execute("select count(*) from raw.widgets").fetchone() == (1,)
    finally:
        con.close()


# --- each entry point is wired to the options ------------------------------------------


def _sqlite_base(tmp_path, ddl="id INTEGER PRIMARY KEY, name TEXT, region TEXT"):
    from dlt.sources.credentials import ConnectionStringCredentials

    path = tmp_path / "build.db"
    conn = sqlite3.connect(path)
    conn.execute(f"CREATE TABLE widgets ({ddl})")
    conn.commit()
    conn.close()
    return {
        "creds": ConnectionStringCredentials(f"sqlite:///{path.as_posix()}"),
        "tables": ["widgets"],
    }


def test_build_dlt_source_puts_the_options_on_the_resource(tmp_path):
    opts = _opts(sort=["id"], low_cardinality=["region"], codecs={"name": "ZSTD(3)"})
    config = DltAssetGroupConfig(name="alpha", clickhouse_options={"widgets": opts})
    source = parsing.build_dlt_source(
        _sqlite_base(tmp_path), "main", "main", None, config, "clickhouse"
    )
    columns = source.resources["widgets"].compute_table_schema()["columns"]
    assert columns["id"]["sort"] is True
    assert columns["region"][LOW_CARDINALITY_HINT] is True
    assert columns["name"]["x-clickhouse-codec"] == "ZSTD(3)"


def test_the_dagster_asset_run_refuses_a_missing_column_before_loading(tmp_path, monkeypatch):
    import dagster as dg
    import duckdb
    from dagster_dlt import DagsterDltResource

    warehouse = tmp_path / "asset.duckdb"
    monkeypatch.setattr(
        parsing, "get_destination",
        lambda *a, **k: dlt.destinations.duckdb(warehouse.as_posix()),
    )
    defs = load_component(
        tmp_path, monkeypatch, pipelines=_pipelines(low_cardinality=["nope"]),
        extra_attrs={"dest_config": {**CH_DEST}},
    )
    assets = [a for a in defs.assets if isinstance(a, dg.AssetsDefinition)]
    assert assets
    with pytest.raises(Exception) as e:
        dg.materialize(assets, resources={"dlt": DagsterDltResource()})
    assert "table_config.widgets.clickhouse.low_cardinality names column 'nope'" in _chain(e.value)
    if warehouse.exists():
        con = duckdb.connect(warehouse.as_posix(), read_only=True)
        try:
            names = [r[0] for r in con.execute("select table_name from information_schema.tables").fetchall()]
        finally:
            con.close()
        assert "widgets" not in names


def test_a_block_on_another_source_kind_is_refused_at_load(tmp_path, monkeypatch):
    from dag_tools.asset_wrappers.source_kinds import LEGACY, SOURCE_KINDS

    monkeypatch.setitem(SOURCE_KINDS, "fake_other_kind", type(LEGACY)())
    with pytest.raises(Exception) as e:
        load_component(
            tmp_path, monkeypatch, source_type="fake_other_kind",
            pipelines=_pipelines(sort=["id"]), extra_attrs={"dest_config": {**CH_DEST}},
        )
    chain = _chain(e.value)
    assert "pipeline 'alpha': table_config.widgets.clickhouse is set" in chain
    assert "this source kind does not apply ClickHouse table options" in chain


def _restate(tmp_path, monkeypatch, block, pipelines=None):
    from dag_tools.components.restate_dlt_sync import component as restate

    seen = []
    real = restate.create_dlt_assets

    def spy(*a, **k):
        seen.append(k["config"])
        return real(*a, **k)

    monkeypatch.setattr(restate, "create_dlt_assets", spy)
    db = _sqlite_base(tmp_path)["creds"]
    restate.RestateDltSyncComponent(
        source_config={
            "type": "sql_database", "drivername": "sqlite",
            "credentials": f"sqlite:///{db.database}", "database": "main", "schema": "main",
        },
        dest_config={**CH_DEST},
        restate_endpoint="http://restate.invalid/ack/send",
        pipelines=pipelines or {"p": {
            "dest_schema": "raw", "sources": ["widgets"],
            "table_config": {"widgets": {"primary_key": "id", "clickhouse": block}},
        }},
    ).build_defs(None)
    return seen


def test_the_restate_component_refuses_an_unknown_key_in_the_block(tmp_path, monkeypatch):
    with pytest.raises(ValueError, match="pipeline 'p': table_config.widgets.clickhouse refused: bogus"):
        _restate(tmp_path, monkeypatch, {"bogus": 1})


def test_the_restate_component_carries_the_options_to_the_asset_group(tmp_path, monkeypatch):
    [config] = _restate(tmp_path, monkeypatch, {"sort": ["id"]})
    assert config.clickhouse_options["widgets"].sort == ["id"]


def _dev_runnables(tmp_path, block, pipelines=None):
    import json

    from dag_tools.dlt_dev import build_runnables_from_defs

    db = _sqlite_base(tmp_path)["creds"]
    doc = {
        "type": "dag_tools.DltPipelineComponent",
        "attributes": {
            "source_config": {
                "type": "sql_database", "drivername": "sqlite",
                "credentials": f"sqlite:///{db.database}", "database": "main", "schema": "main",
            },
            "dest_config": {**CH_DEST},
            "pipelines": pipelines or _pipelines(**block),
        },
    }
    path = tmp_path / "defs.yaml"
    path.write_text(json.dumps(doc), encoding="utf-8")
    return build_runnables_from_defs(str(path))


def test_the_dev_loader_refuses_an_unknown_key_in_the_block(tmp_path):
    with pytest.raises(ValueError, match="pipeline 'p': table_config.widgets.clickhouse refused: bogus"):
        _dev_runnables(tmp_path, {"bogus": 1})


def test_the_dev_loader_carries_the_options_to_the_runnable(tmp_path):
    [runnable] = _dev_runnables(tmp_path, {"sort": ["id"]})
    assert runnable.config.clickhouse_options["widgets"].sort == ["id"]
    assert isinstance(runnable.pipeline.destination, ClickHouseWithLowCardinality)


def test_a_reflected_varchar_column_is_text(tmp_path):
    base = _sqlite_base(tmp_path, "id INTEGER PRIMARY KEY, region VARCHAR(32)")
    columns = co.reflect_sql_columns(base["creds"], None, ["widgets"])
    assert columns["widgets"]["region"] == "text"
    co.check_reflected_columns("pipe", columns, {"widgets": _opts(low_cardinality=["region"])})


def test_a_file_source_runs_with_a_block_and_no_sql_reflection(tmp_path, monkeypatch):
    """The run step only: the load itself is stubbed, so no file is listed or read."""
    bucket = tmp_path / "bucket"

    def no_reflection(*a, **k):
        raise AssertionError("a file source has no SQL reflection to ask")

    monkeypatch.setattr(parsing, "reflect_sql_columns", no_reflection)
    config = DltAssetGroupConfig(name="alpha", clickhouse_options={"widgets": _opts(sort=["id"])})
    [runnable] = parsing.build_dlt_runnables(
        ["widgets"],
        {
            "type": "filesystem", "drivername": "filesystem",
            "destination": {"bucket_url": bucket.as_uri()},
            "database": "main", "schema": "main",
        },
        {
            "type": "duckdb", "drivername": "duckdb",
            "credentials": (tmp_path / "w.duckdb").as_posix(), "database": "warehouse", "schema": "raw",
        },
        config,
        destination_override=dlt.destinations.duckdb((tmp_path / "w.duckdb").as_posix()),
    )
    loads = []
    monkeypatch.setattr(runnable.pipeline, "run", lambda *a, **k: loads.append(a))
    runnable.run()
    assert len(loads) == 1


def _rmt_merge_pipelines():
    return _rmt_pipelines(
        {"primary_key": "id", "cursor": "id", "clickhouse": {"engine": "replacing_merge_tree"}},
        hints={"widgets": {"write_disposition": "merge"}},
    )


def test_the_restate_component_refuses_replacing_merge_tree_with_a_merge_hint(tmp_path, monkeypatch):
    with pytest.raises(ValueError, match="pipeline 'p': table_config.widgets.clickhouse.*'merge'"):
        _restate(tmp_path, monkeypatch, {}, pipelines=_rmt_merge_pipelines())


def test_the_dev_loader_refuses_replacing_merge_tree_with_a_merge_hint(tmp_path):
    with pytest.raises(ValueError, match="pipeline 'p': table_config.widgets.clickhouse.*'merge'"):
        _dev_runnables(tmp_path, {}, pipelines=_rmt_merge_pipelines())


def test_a_blank_version_is_refused_at_parse_time():
    with pytest.raises(ValueError, match="pipe.*events.*version is empty"):
        parse_clickhouse_block("pipe", "events", {"engine": "replacing_merge_tree", "version": "  "})
