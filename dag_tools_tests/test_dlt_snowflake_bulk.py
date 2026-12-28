"""The ``snowflake_bulk`` source kind, end to end, against a fake connection and DuckDB.

No Snowflake: a fake connection serves synthetic Arrow batches (several int widths) and
records every statement. The tables, columns and credentials are synthetic.
"""
from __future__ import annotations

import json
import re
import shutil
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from itertools import cycle
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pyarrow as pa
import pytest

pytest.importorskip("dlt")
pytest.importorskip("dagster_dlt")
pytest.importorskip("duckdb")

import dagster as dg  # noqa: E402
import duckdb  # noqa: E402
import yaml  # noqa: E402
from dagster.components import build_component_defs  # noqa: E402

from dag_tools.asset_wrappers import dlt_assets_parsing  # noqa: E402
from dag_tools.asset_wrappers.sources import snowflake_bulk as bulk  # noqa: E402
from dag_tools.asset_wrappers.snowflake_plan import ColumnDescription as D  # noqa: E402
from dag_tools.asset_wrappers.source_kinds import (  # noqa: E402
    LEGACY,
    SOURCE_KINDS,
    resolve_source_kind,
)
from dag_tools.dlt_dev.loader import build_runnables_from_defs  # noqa: E402
from dag_tools_tests._dlt_component_helpers import load_component  # noqa: E402

COMPONENT = "dag_tools.components.dlt_pipeline.DltPipelineComponent"
DESCRIPTIONS = [
    D("id", "FIXED", 9, 0, False),
    D("note", "TEXT"),
    D("day", "DATE"),
]
D1 = date(2020, 1, 5)
ROWS = [
    (1, "a", date(2020, 1, 5)),
    (2, "b", date(2020, 1, 20)),
    (3, "c", date(2020, 2, 10)),
    (4, "d", date(2020, 2, 25)),
    (5, "e", date(2020, 3, 5)),
    (6, "f", date(2020, 3, 10)),
]


# ----------------------------------------------------------------------------- the fake


@dataclass
class World:
    """The source table, what the fake connection saw, and how it behaves."""

    rows: List[Tuple[Any, ...]] = field(default_factory=lambda: list(ROWS))
    descriptions: List[Any] = field(default_factory=lambda: list(DESCRIPTIONS))
    cursor_column: Optional[str] = "day"
    cursor_index: int = 2
    id_widths: Any = field(default_factory=lambda: cycle([pa.int8(), pa.int32(), pa.int64()]))
    batch_rows: int = 2
    huge_id: bool = False
    names: List[str] = field(default_factory=lambda: ["id", "note", "day"])
    unload_types: Dict[str, Any] = field(default_factory=dict)
    stages: Dict[str, List[Path]] = field(default_factory=dict)
    stage_dir: Optional[Path] = None
    fail_on: Optional[str] = None
    calls: List[Tuple[str, Optional[Dict[str, Any]]]] = field(default_factory=list)
    connections: List["FakeConnection"] = field(default_factory=list)
    credentials: List[Dict[str, Any]] = field(default_factory=list)

    def windows(self) -> List[Dict[str, Any]]:
        return [p or {} for sql, p in self.calls if sql.startswith(("SELECT", "COPY")) and "MIN(" not in sql]

    def statements(self, start: str) -> List[str]:
        return [s for s, _ in self.calls if s.startswith(start)]

    def selects(self) -> List[str]:
        return [s for s, _ in self.calls if s.startswith("SELECT") and "MIN(" not in s]


class FakeCursor:
    def __init__(self, world: World, connection: "FakeConnection") -> None:
        self.world, self.connection, self._params = world, connection, None
        self._sql = ""

    def _unload(self, sql: str) -> None:
        import pyarrow.parquet as pq

        stage = re.search(r"COPY INTO @(\S+)", sql).group(1)  # type: ignore[union-attr]
        aliases = re.findall(r'AS "([^"]+)"', sql)
        types = {"id": pa.int32(), "note": pa.string(), "day": pa.date32(), "qty": pa.int32()}
        types.update(self.world.unload_types)
        rows = self._selected()
        step = self.world.batch_rows
        folder = self.world.stage_dir / stage  # type: ignore[operator]
        folder.mkdir(parents=True, exist_ok=True)
        files = []
        for number, start in enumerate(range(0, len(rows), step)):
            chunk = rows[start:start + step]
            cols = {}
            for name in aliases:
                present = {d.name for d in self.world.descriptions}
                if name in self.world.names and name in present:
                    at = self.world.names.index(name)
                    cols[name] = pa.array([r[at] for r in chunk], type=types[name])
                else:
                    cols[name] = pa.nulls(len(chunk), types.get(name, pa.int32()))
            path = folder / f"data_{number}_0_0.snappy.parquet"
            pq.write_table(pa.table(cols), path)
            files.append(path)
        self.world.stages[stage] = files

    def _get(self, sql: str) -> None:
        stage, target = re.search(r"GET @(\S+) 'file://([^']+)'", sql).groups()  # type: ignore[union-attr]
        if not Path(target).is_dir():
            raise RuntimeError("The local path is not a directory")
        for path in self.world.stages[stage]:
            shutil.copy(path, Path(target) / path.name)

    def describe(self, sql: str) -> List[Any]:
        self.world.calls.append(("DESCRIBE " + sql, None))
        return list(self.world.descriptions)

    def execute(self, sql: str, params: Optional[Dict[str, Any]] = None) -> "FakeCursor":
        self.world.calls.append((sql, params))
        self._sql, self._params = sql, params
        step = next((k for k in ("CREATE", "COPY", "GET", "DROP") if sql.startswith(k)), None)
        if step and self.world.fail_on == step:
            raise RuntimeError(f"{step} failed")
        if step == "COPY":
            self._unload(sql)
        elif step == "GET":
            self._get(sql)
        return self

    def fetchone(self) -> Tuple[Any, Any]:
        values = [r[self.world.cursor_index] for r in self.world.rows]
        return (min(values), max(values)) if values else (None, None)

    def _selected(self) -> List[Tuple[Any, ...]]:
        rows, params = self.world.rows, self._params or {}
        out = []
        for row in rows:
            value = row[self.world.cursor_index]
            if "lo" in params and value < params["lo"]:
                continue
            if "hi" in params and value >= params["hi"]:
                continue
            out.append(row)
        return out

    def fetch_arrow_batches(self) -> Any:
        rows = self._selected()
        step = self.world.batch_rows
        for start in range(0, len(rows), step):
            chunk = rows[start:start + step]
            width = next(self.world.id_widths)
            ids = [r[0] for r in chunk]
            if self.world.huge_id:
                ids, width = [5_000_000_000 for _ in chunk], pa.int64()
            cols = {
                "id": pa.array(ids, type=width),
                "note": pa.array([r[1] for r in chunk], type=pa.string()),
                "day": pa.array([r[2] for r in chunk], type=pa.date32()),
            }
            for at, name in enumerate(self.world.names[3:], start=3):
                cols[name] = pa.array([r[at] for r in chunk], type=pa.int32())
            yield pa.table(cols)

    def close(self) -> None:
        pass


class FakeConnection:
    def __init__(self, world: World) -> None:
        self.world, self.closed = world, False

    def cursor(self) -> FakeCursor:
        return FakeCursor(self.world, self)

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> World:
    w = World()

    def fake_connect(credentials: Any) -> FakeConnection:
        w.credentials.append(dict(credentials))
        conn = FakeConnection(w)
        w.connections.append(conn)
        return conn

    w.stage_dir = tmp_path / "fake_stages"
    monkeypatch.setattr(bulk, "connect", fake_connect)
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt_data"))
    monkeypatch.setenv("SF_TEST_PASSWORD", "s3cret")
    monkeypatch.chdir(tmp_path)
    return w


# ----------------------------------------------------------------------------- helpers


def source_config(**extra: Any) -> Dict[str, Any]:
    return {
        "type": "snowflake_bulk", "database": "src_db", "schema": "sales",
        "credentials": {"account": "acct", "user": "u", "password": {"env": "SF_TEST_PASSWORD"}},
        **extra,
    }


def dest_config(tmp_path: Path) -> Dict[str, Any]:
    return {
        "type": "duckdb", "drivername": "duckdb", "credentials": (tmp_path / "w.duckdb").as_posix(),
        "database": "warehouse", "schema": "raw",
    }


def pipeline_attrs(table_config: Optional[Dict[str, Any]] = None, **extra: Any) -> Dict[str, Any]:
    attrs: Dict[str, Any] = {"sources": ["orders"]}
    if table_config is not None:
        attrs["table_config"] = {"orders": table_config}
    attrs.update(extra)
    return attrs


def defs_file(tmp_path: Path, attrs: Dict[str, Any], source: Optional[Dict[str, Any]] = None) -> str:
    doc = {"type": COMPONENT, "attributes": {
        "source_config": source or source_config(), "dest_config": dest_config(tmp_path),
        "pipelines": {"p": attrs}}}
    path = tmp_path / "defs.yaml"
    path.write_text(yaml.safe_dump(doc))
    return str(path)


def runnable(tmp_path: Path, attrs: Dict[str, Any]) -> Any:
    found = build_runnables_from_defs(
        defs_file(tmp_path, attrs), "p", destination=str(tmp_path / "out.duckdb")
    )
    assert len(found) == 1
    return found[0]


def run(tmp_path: Path, attrs: Dict[str, Any]) -> Any:
    unit = runnable(tmp_path, attrs)
    unit.run()
    return unit


def query(tmp_path: Path, sql: str) -> List[Tuple[Any, ...]]:
    con = duckdb.connect(str(tmp_path / "out.duckdb"), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def chain_text(exc: BaseException) -> str:
    parts, seen, current = [], set(), exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        parts.append(f"{type(current).__name__}: {current}")
        current = current.__cause__ or current.__context__
    return " | ".join(parts)


def failure(tmp_path: Path, attrs: Dict[str, Any], build_only: bool = False) -> str:
    with pytest.raises(Exception) as caught:
        unit = runnable(tmp_path, attrs)
        if not build_only:
            unit.run()
    return chain_text(caught.value)


def stored_cursor(unit: Any, table: str = "orders", column: str = "day") -> Any:
    sources = unit.pipeline.state.get("sources", {})
    state = sources.get(unit.source.name, {}).get("resources", {}).get(table, {})
    return (state.get("incremental") or {}).get(column, {}).get("last_value")


CURSOR = {"primary_key": "id", "cursor": "day"}
MERGE = {"pipeline_kwargs": {"write_disposition": "merge"}}


# ----------------------------------------------------------------------------- registration


def test_the_kind_is_registered_and_plain_snowflake_still_means_the_sql_kind() -> None:
    assert isinstance(SOURCE_KINDS["snowflake_bulk"], bulk.SnowflakeBulkKind)
    assert resolve_source_kind({"type": "snowflake_bulk"}) is SOURCE_KINDS["snowflake_bulk"]
    assert resolve_source_kind({"type": "snowflake", "drivername": "snowflake"}) is LEGACY


# ----------------------------------------------------------------------------- refusals


def _component(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, attrs: Dict[str, Any]) -> Any:
    pkg = "pkg_" + uuid.uuid4().hex[:8]
    folder = tmp_path / pkg / "components" / "wh"
    folder.mkdir(parents=True)
    (tmp_path / pkg / "__init__.py").write_text("")
    doc = {"type": COMPONENT, "attributes": {
        "source_config": source_config(), "dest_config": dest_config(tmp_path),
        "pipelines": {"p": attrs}}}
    (folder / "component.yaml").write_text(json.dumps(doc))
    monkeypatch.syspath_prepend(str(tmp_path))
    return build_component_defs(tmp_path / pkg / "components")


REFUSALS = [
    ("row_filters", pipeline_attrs(CURSOR, row_filters={"orders": [{"column": "id", "op": "=", "value": 1}]}),
     ["pipeline 'p'", "row_filters", "not supported by this kind"]),
    ("query_callback", pipeline_attrs(CURSOR, query_callback="a.b:c"),
     ["pipeline 'p'", "query_callback", "not supported by this kind"]),
    ("include_blobs", pipeline_attrs(CURSOR, include_blobs={"orders": ["note"]}),
     ["include_blobs", "'p'"]),
    ("window_days_no_cursor", pipeline_attrs({"primary_key": "id", "window_days": 30}),
     ["'p'", "orders", "window_days", "cursor"]),
    ("horizon_days_no_cursor", pipeline_attrs({"primary_key": "id", "horizon_days": 30}),
     ["'p'", "orders", "horizon_days", "cursor"]),
    ("horizon_without_window", pipeline_attrs({**CURSOR, "horizon_days": 30}),
     ["'p'", "orders", "horizon_days", "window_days"]),
    ("initial_value", pipeline_attrs({**CURSOR, "initial_value": "2020-01-01"}),
     ["'p'", "orders", "initial_value"]),
    ("table_named_twice", {"sources": ["orders", "orders"], "table_config": {"orders": CURSOR}},
     ["'p'", "orders", "twice"]),
    ("ingest_runs", pipeline_attrs(CURSOR, ingest_runs=True),
     ["'p'", "ingest_runs", "snowflake_bulk"]),
]


@pytest.mark.parametrize("attrs,words", [(a, w) for _, a, w in REFUSALS], ids=[r[0] for r in REFUSALS])
def test_each_refusal_fails_the_component_load_naming_pipeline_table_and_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, world: World, attrs: Dict[str, Any], words: List[str]
) -> None:
    with pytest.raises(Exception) as caught:
        _component(tmp_path, monkeypatch, attrs)
    text = chain_text(caught.value)
    for word in words:
        assert word in text, (word, text)


def test_the_same_refusals_hold_on_the_dev_loop(tmp_path: Path, world: World) -> None:
    text = failure(tmp_path, pipeline_attrs({**CURSOR, "initial_value": "2020-01-01"}), build_only=True)
    assert "initial_value" in text and "orders" in text


@pytest.mark.parametrize("key,value", [("transport", "arrow"), ("window_days", 30), ("horizon_days", 5)])
def test_the_bulk_keys_are_refused_on_a_sql_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, key: str, value: Any
) -> None:
    pipelines = {"p": {"sources": ["widgets"], "table_config": {"widgets": {"primary_key": "id", key: value}}}}
    with pytest.raises(Exception) as caught:
        load_component(tmp_path, monkeypatch, pipelines=pipelines)
    text = chain_text(caught.value)
    assert key in text and "widgets" in text and "'p'" in text and "snowflake_bulk" in text


def test_a_non_date_cursor_with_window_days_fails_the_run_naming_table_and_column(
    tmp_path: Path, world: World
) -> None:
    world.cursor_index = 0
    world.cursor_column = "id"
    text = failure(tmp_path, pipeline_attrs({"primary_key": "id", "cursor": "id", "window_days": 3}))
    assert "orders" in text and "'id'" in text and "window_days" in text
    assert all(c.closed for c in world.connections)


def test_cursor_cap_on_a_whole_number_cursor_fails_the_run_naming_table_and_column(
    tmp_path: Path, world: World
) -> None:
    world.cursor_index = 0
    world.cursor_column = "id"
    text = failure(tmp_path, pipeline_attrs({"primary_key": "id", "cursor": "id", "cursor_cap": "now"}, **MERGE))
    assert "orders" in text and "'id'" in text and "cursor_cap" in text
    assert all(c.closed for c in world.connections)


def test_a_whole_number_cursor_reads_from_its_stored_value_in_one_open_window(
    tmp_path: Path, world: World
) -> None:
    world.cursor_index = 0
    attrs = pipeline_attrs({"primary_key": "id", "cursor": "id"}, **MERGE)
    unit = run(tmp_path, attrs)
    assert world.windows() == [{"lo": 1}]
    assert stored_cursor(unit, column="id") == 6
    world.calls.clear()
    world.rows = ROWS + [(7, "g", date(2020, 4, 1))]
    run(tmp_path, attrs)
    assert world.windows() == [{"lo": 6}]
    assert query(tmp_path, "select count(*) from raw.orders") == [(7,)]


def test_the_bulk_keys_load_through_the_component_into_the_model(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, world: World
) -> None:
    defs = _component(tmp_path, monkeypatch, pipeline_attrs({**CURSOR, "transport": "arrow", "window_days": 30, "horizon_days": 5}))
    assert [a for a in defs.assets if isinstance(a, dg.AssetsDefinition) and "dlt" in a.op.name]


# ----------------------------------------------------------------------------- reading


def test_the_credentials_reach_the_connection_with_env_references_resolved(
    tmp_path: Path, world: World
) -> None:
    run(tmp_path, pipeline_attrs())
    assert world.credentials == [{"account": "acct", "user": "u", "password": "s3cret"}]


def test_the_first_run_reads_min_max_then_each_window_with_its_binds(tmp_path: Path, world: World) -> None:
    unit = run(tmp_path, pipeline_attrs({**CURSOR, "window_days": 30}, **MERGE))
    sqls = [s for s, _ in world.calls]
    assert sqls[0].startswith("DESCRIBE SELECT * FROM \"src_db\".\"sales\".\"orders\"")
    assert sqls[1] == 'SELECT MIN("day"), MAX("day") FROM "src_db"."sales"."orders"'
    assert world.windows() == [
        {"lo": date(2020, 1, 5), "hi": date(2020, 2, 4)},
        {"lo": date(2020, 2, 4), "hi": date(2020, 3, 5)},
        {"lo": date(2020, 3, 5)},
    ]
    assert query(tmp_path, "select id, note from raw.orders order by id") == [
        (1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e"), (6, "f")]
    assert stored_cursor(unit) == date(2020, 3, 10)
    assert all(c.closed for c in world.connections)


def test_batches_of_different_int_widths_load_as_the_planned_column(tmp_path: Path, world: World) -> None:
    run(tmp_path, pipeline_attrs(CURSOR, **MERGE))
    assert query(tmp_path, "select count(*) from raw.orders") == [(6,)]
    kinds = query(
        tmp_path,
        "select data_type from information_schema.columns "
        "where table_schema='raw' and table_name='orders' and column_name='id'",
    )
    assert kinds == [("INTEGER",)]


def test_a_second_run_reads_only_from_the_stored_cursor_minus_the_lookback(
    tmp_path: Path, world: World
) -> None:
    attrs = pipeline_attrs({**CURSOR, "lookback_days": 5}, **MERGE)
    run(tmp_path, attrs)
    world.calls.clear()
    world.rows = [r for r in ROWS if r[0] != 6] + [(6, "f2", date(2020, 3, 10)), (7, "g", date(2020, 4, 1))]
    unit = run(tmp_path, attrs)
    assert world.windows() == [{"lo": date(2020, 3, 5)}]
    assert query(tmp_path, "select id, note from raw.orders order by id") == [
        (1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e"), (6, "f2"), (7, "g")]
    assert stored_cursor(unit) == date(2020, 4, 1)


def test_a_cursor_table_without_a_write_disposition_merges_and_keeps_the_first_runs_rows(
    tmp_path: Path, world: World
) -> None:
    attrs = pipeline_attrs(CURSOR)
    run(tmp_path, attrs)
    world.rows = ROWS + [(7, "g", date(2020, 4, 1))]
    run(tmp_path, attrs)
    assert query(tmp_path, "select id from raw.orders order by id") == [(i,) for i in range(1, 8)]


def test_the_stored_cursor_never_moves_back_when_the_source_maximum_falls_below_it(
    tmp_path: Path, world: World
) -> None:
    attrs = pipeline_attrs({**CURSOR, "lookback_days": 30}, **MERGE)
    run(tmp_path, attrs)
    world.rows = ROWS[:4]  # the newest rows are gone; the read still reaches back into the rest
    unit = run(tmp_path, attrs)
    assert stored_cursor(unit) == date(2020, 3, 10)


def test_the_cursor_cap_keeps_a_future_dated_row_from_hiding_later_rows(tmp_path: Path, world: World) -> None:
    today = datetime.now(timezone.utc).date()
    world.rows = [(1, "a", today - timedelta(days=3)), (2, "future", today + timedelta(days=30))]
    attrs = pipeline_attrs({**CURSOR, "cursor_cap": "now"}, **MERGE)
    unit = run(tmp_path, attrs)
    assert stored_cursor(unit) == today
    world.rows.append((3, "late", today))
    run(tmp_path, attrs)
    assert query(tmp_path, "select id from raw.orders order by id") == [(1,), (2,), (3,)]


def test_the_horizon_cuts_the_windows_and_an_open_one_loads_a_row_beyond_it(tmp_path: Path, world: World) -> None:
    today = datetime.now(timezone.utc).date()
    far = today + timedelta(days=4000)
    world.rows = [
        (1, "a", today - timedelta(days=100)), (2, "b", today - timedelta(days=50)), (3, "far", far)]
    run(tmp_path, pipeline_attrs({**CURSOR, "window_days": 30, "horizon_days": 10}, **MERGE))
    windows = world.windows()
    assert len(windows) == 4
    assert all("hi" in w for w in windows[:-1]) and "hi" not in windows[-1]
    assert query(tmp_path, "select id from raw.orders order by id") == [(1,), (2,), (3,)]


def test_a_table_without_a_cursor_is_replaced_by_one_full_read(tmp_path: Path, world: World) -> None:
    attrs = pipeline_attrs()
    run(tmp_path, attrs)
    assert not any("MIN(" in s for s, _ in world.calls)
    assert world.windows() == [{}]
    world.rows = ROWS[:2]
    run(tmp_path, attrs)
    assert query(tmp_path, "select id from raw.orders order by id") == [(1,), (2,)]


def test_a_lossy_cast_fails_the_run_naming_the_table_and_column_and_closes_the_connection(
    tmp_path: Path, world: World
) -> None:
    world.huge_id = True
    text = failure(tmp_path, pipeline_attrs(CURSOR, **MERGE))
    assert "orders" in text and "'id'" in text
    assert world.connections and all(c.closed for c in world.connections)


def test_a_failure_while_reading_closes_the_connection(tmp_path: Path, world: World) -> None:
    def boom(self: FakeCursor) -> Any:
        raise RuntimeError("read failed")
        yield  # pragma: no cover

    FakeCursor.fetch_arrow_batches, saved = boom, FakeCursor.fetch_arrow_batches
    try:
        text = failure(tmp_path, pipeline_attrs(CURSOR, **MERGE))
    finally:
        FakeCursor.fetch_arrow_batches = saved
    assert "read failed" in text
    assert world.connections and all(c.closed for c in world.connections)


# ----------------------------------------------------------------------------- pipeline settings


def test_limit_caps_the_batches_a_bulk_pipeline_loads(tmp_path: Path, world: World) -> None:
    run(tmp_path, pipeline_attrs(CURSOR, limit=1, **MERGE))
    assert query(tmp_path, "select count(*) from raw.orders") == [(2,)]  # one batch of two rows


def test_add_timestamp_stamps_each_row_of_a_bulk_pipeline(tmp_path: Path, world: World) -> None:
    run(tmp_path, pipeline_attrs(CURSOR, add_timestamp=True, **MERGE))
    assert query(tmp_path, "select count(*) from raw.orders where _updated_at is not null") == [(6,)]


@pytest.mark.parametrize("driver,expected", [("filesystem", "parquet"), ("databricks", "parquet"), ("duckdb", None)])
def test_the_default_file_format_is_parquet_for_filesystem_and_databricks_only(
    monkeypatch: pytest.MonkeyPatch, driver: str, expected: Optional[str]
) -> None:
    from types import SimpleNamespace

    seen: List[Dict[str, Any]] = []

    def capture(mapping: Any, dest: Any, config: Any, kwargs: Dict[str, Any], **k: Any) -> List[Any]:
        seen.append(dict(kwargs))
        return []

    monkeypatch.setattr(dlt_assets_parsing, "_units_from_mapping", capture)
    config = SimpleNamespace(name="p", pipeline_kwargs={}, incremental_settings={}, table_specs={})
    bulk.SnowflakeBulkKind().prepare_units(["orders"], source_config(), {"drivername": driver}, config)
    assert seen == [{"loader_file_format": expected} if expected else {}]
    config.pipeline_kwargs = {"loader_file_format": "jsonl"}
    bulk.SnowflakeBulkKind().prepare_units(["orders"], source_config(), {"drivername": driver}, config)
    assert seen[-1] == {"loader_file_format": "jsonl"}


def test_window_delete_is_refused_for_a_bulk_pipeline_on_a_destination_that_is_not_clickhouse(
    tmp_path: Path, world: World
) -> None:
    attrs = pipeline_attrs({**CURSOR, "load": "window", "window_delete": "mutation"})
    text = failure(tmp_path, attrs, build_only=True)
    assert "orders" in text and "window_delete" in text and "ClickHouse" in text and "duckdb" in text


# ----------------------------------------------------------------------------- state and drop


def test_the_cursor_lives_in_resource_state_and_a_drop_of_the_resource_clears_it(
    tmp_path: Path, world: World
) -> None:
    from dlt.pipeline.helpers import pipeline_drop

    attrs = pipeline_attrs(CURSOR, **MERGE)
    unit = run(tmp_path, attrs)
    assert stored_cursor(unit) == date(2020, 3, 10)
    pipeline_drop(unit.pipeline, resources=["orders"], schema_name=unit.source.schema.name)()
    assert stored_cursor(unit) is None
    world.calls.clear()
    run(tmp_path, attrs)
    assert world.windows() == [{"lo": date(2020, 1, 5)}]


# ----------------------------------------------------------------------------- load: window


def test_load_window_deletes_the_destination_rows_from_the_window_start(tmp_path: Path, world: World) -> None:
    attrs = pipeline_attrs({**CURSOR, "lookback_days": 5, "load": "window"})
    run(tmp_path, attrs)
    assert query(tmp_path, "select count(*) from raw.orders") == [(6,)]
    world.calls.clear()
    world.rows = [r for r in ROWS if r[0] != 6] + [(7, "g", date(2020, 4, 1))]
    run(tmp_path, attrs)
    assert world.windows() == [{"lo": date(2020, 3, 5)}]
    assert query(tmp_path, "select id from raw.orders order by id") == [(1,), (2,), (3,), (4,), (5,), (7,)]


# ----------------------------------------------------------------------------- naming, Dagster


def test_the_destination_naming_rule_is_applied_to_each_table() -> None:
    from types import SimpleNamespace

    base = {
        "tables": ["orders"], "source": {"orders": ["src_db", "sales", "orders"]},
        "creds": SimpleNamespace(drivername="snowflake_bulk", database="src_db", schema="sales"),
        "source_config": source_config(), "dest": {"driver": "snowflake"},
    }
    source = bulk.build_bulk_source(base, SimpleNamespace())
    assert source.resources["orders"].table_name == "src_db__sales__orders"
    base["dest"] = {"driver": "duckdb"}
    assert bulk.build_bulk_source(base, SimpleNamespace()).resources["orders"].table_name == "orders"


def test_a_cursor_table_with_no_write_disposition_anywhere_defaults_to_merge_and_a_plain_table_to_replace() -> None:
    from types import SimpleNamespace

    from dag_tools.asset_wrappers.dlt_assets_factory import TableSpec

    base = {
        "tables": ["orders", "codes"],
        "source": {"orders": ["src_db", "sales", "orders"], "codes": ["src_db", "sales", "codes"]},
        "creds": SimpleNamespace(drivername="snowflake_bulk", database="src_db", schema="sales"),
        "source_config": source_config(), "dest": {"driver": "duckdb"},
    }
    config = SimpleNamespace(table_specs={"orders": TableSpec(primary_key="id", cursor="day")})
    source = bulk.build_bulk_source(base, config)
    assert source.resources["orders"].compute_table_schema()["write_disposition"] == "merge"
    assert source.resources["codes"].compute_table_schema()["write_disposition"] == "replace"


def test_the_component_materializes_the_table_through_dagster(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, world: World
) -> None:
    import dlt

    destination = dlt.destinations.duckdb((tmp_path / "out.duckdb").as_posix())
    monkeypatch.setattr(dlt_assets_parsing, "get_destination", lambda *a, **k: destination)
    defs = _component(tmp_path, monkeypatch, pipeline_attrs({**CURSOR, "lookback_days": 5, "load": "window"}))
    assets = [a for a in defs.assets if isinstance(a, dg.AssetsDefinition) and "dlt" in a.op.name]
    assert len(assets) == 1
    result = dg.materialize(assets, resources=defs.resources)
    assert result.success
    assert query(tmp_path, "select count(*) from raw.orders") == [(6,)]
    assert all(c.closed for c in world.connections)


# ----------------------------------------------------------------------------- transport: unload

UNLOAD = {**CURSOR, "transport": "unload"}


def dlt_columns_of(unit: Any, table: str = "orders") -> Dict[str, Tuple[Any, ...]]:
    columns = unit.pipeline.default_schema.tables[table]["columns"]
    return {
        n: (c.get("data_type"), c.get("nullable"), c.get("precision"), c.get("scale"))
        for n, c in columns.items() if not n.startswith("_dlt_")
    }


def duck_columns(path: Path) -> List[Tuple[Any, ...]]:
    con = duckdb.connect(str(path), read_only=True)
    try:
        return con.execute(
            "select column_name, data_type, is_nullable, numeric_precision, numeric_scale "
            "from information_schema.columns where table_schema='raw' and table_name='orders' "
            "order by ordinal_position"
        ).fetchall()
    finally:
        con.close()


def test_both_transports_give_the_same_schema_and_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, world: World
) -> None:
    seen = {}
    for transport in ("arrow", "unload"):
        sub = tmp_path / transport
        sub.mkdir()
        monkeypatch.setenv("DLT_DATA_DIR", str(sub / "dlt_data"))
        unit = run(sub, pipeline_attrs({**CURSOR, "transport": transport}, **MERGE))
        seen[transport] = (
            dlt_columns_of(unit), duck_columns(sub / "out.duckdb"),
            query(sub, "select id, note, day from raw.orders order by id"),
        )
    assert seen["arrow"] == seen["unload"]
    assert seen["unload"][0]["id"] == ("bigint", False, 32, None)
    assert len(seen["unload"][2]) == 6
    assert world.statements("COPY") and world.statements("SELECT \"")


def test_the_stage_is_created_loaded_from_fetched_and_dropped_on_success(tmp_path: Path, world: World) -> None:
    run(tmp_path, pipeline_attrs(UNLOAD, **MERGE))
    steps = [s.split(" ")[0] for s, _ in world.calls if s.startswith(("CREATE", "COPY", "GET", "DROP"))]
    assert steps == ["CREATE", "COPY", "GET", "DROP"]
    stage = world.statements("CREATE")[0].split()[-1]
    assert world.statements("DROP") == [f"DROP STAGE IF EXISTS {stage}"]
    assert world.statements("COPY")[0].startswith(f"COPY INTO @{stage} ")
    assert all(c.closed for c in world.connections)


@pytest.fixture
def local_dirs(monkeypatch: pytest.MonkeyPatch) -> List[Path]:
    import tempfile

    made: List[Path] = []
    real = tempfile.mkdtemp

    def record(*a: Any, **k: Any) -> str:
        path = real(*a, **k)
        made.append(Path(path))
        return path

    monkeypatch.setattr(bulk.tempfile, "mkdtemp", record)
    return made


def test_the_local_files_are_removed_after_a_good_load(tmp_path: Path, world: World, local_dirs: List[Path]) -> None:
    run(tmp_path, pipeline_attrs(UNLOAD, **MERGE))
    assert local_dirs and not any(d.exists() for d in local_dirs)
    assert query(tmp_path, "select count(*) from raw.orders") == [(6,)]


@pytest.mark.parametrize("step", ["CREATE", "COPY", "GET", "footer", "import"])
def test_the_stage_is_dropped_and_the_files_removed_when_any_step_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, world: World, local_dirs: List[Path], step: str
) -> None:
    if step in ("CREATE", "COPY", "GET"):
        world.fail_on = step
    elif step == "footer":
        world.unload_types["id"] = pa.int64()
    else:
        def refuse(*a: Any, **k: Any) -> Any:
            raise RuntimeError("import failed")

        monkeypatch.setattr(bulk.dlt.mark, "with_file_import", refuse)
    text = failure(tmp_path, pipeline_attrs(UNLOAD, **MERGE))
    said = {"CREATE": "CREATE failed", "COPY": "COPY failed", "GET": "GET failed",
            "footer": "column 'id'", "import": "import failed"}[step]
    assert said in text, text
    stage = world.statements("CREATE")[0].split()[-1]
    assert world.statements("DROP") == [f"DROP STAGE IF EXISTS {stage}"]
    assert local_dirs and not any(d.exists() for d in local_dirs)
    assert all(c.closed for c in world.connections)


def test_a_footer_that_differs_from_the_plan_fails_naming_the_table_and_column(tmp_path: Path, world: World) -> None:
    world.unload_types["note"] = pa.large_string()
    text = failure(tmp_path, pipeline_attrs(UNLOAD, **MERGE))
    assert "orders" in text and "'note'" in text and "large_string" in text


def test_a_normalizer_that_adds_dlt_columns_refuses_unload_at_load_and_at_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, world: World
) -> None:
    for setting in ("NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_ID", "NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_LOAD_ID"):
        monkeypatch.setenv(setting, "true")
        with pytest.raises(Exception) as caught:
            _component(tmp_path, monkeypatch, pipeline_attrs(UNLOAD))
        text = chain_text(caught.value)
        assert setting in text and "'p'" in text and "orders" in text, text
        assert setting in failure(tmp_path, pipeline_attrs(UNLOAD), build_only=True)
        monkeypatch.delenv(setting)
    run(tmp_path, pipeline_attrs(UNLOAD, **MERGE))  # settings off: it loads


def test_a_planned_type_that_conflicts_with_the_stored_type_is_refused_before_the_import(
    tmp_path: Path, world: World
) -> None:
    attrs = pipeline_attrs(UNLOAD, **MERGE)
    unit = run(tmp_path, attrs)
    before = dlt_columns_of(unit)
    world.descriptions = [D("id", "FIXED", 9, 0, False), D("note", "FIXED", 9, 0), D("day", "DATE")]
    world.unload_types["note"] = pa.int32()
    world.calls.clear()
    text = failure(tmp_path, attrs)
    assert "orders" in text and "'note'" in text and "text" in text and "bigint" in text, text
    assert not world.statements("CREATE") and not world.statements("COPY")
    assert dlt_columns_of(unit) == before
    assert query(tmp_path, "select count(*) from raw.orders") == [(6,)]


def test_the_unloaded_columns_follow_the_stored_table_and_a_new_column_goes_last(
    tmp_path: Path, world: World
) -> None:
    attrs = pipeline_attrs(UNLOAD, **MERGE)
    run(tmp_path, attrs)
    first = re.findall(r'AS "([^"]+)"', world.statements("COPY")[0])
    assert first == ["id", "note", "day"]
    # the source now lists the new column first; the file must still put it last
    world.names.append("qty")
    world.rows = [r + (i * 10,) for i, r in enumerate(ROWS)]
    world.descriptions = [D("qty", "FIXED", 9, 0)] + list(DESCRIPTIONS)
    world.calls.clear()
    run(tmp_path, attrs)
    assert re.findall(r'AS "([^"]+)"', world.statements("COPY")[0]) == ["id", "note", "day", "qty"]
    cols = [c[0] for c in duck_columns(tmp_path / "out.duckdb") if not c[0].startswith("_dlt")]
    assert cols == ["id", "note", "day", "qty"]
    assert query(tmp_path, "select id, qty from raw.orders where id = 6") == [(6, 50)]


def test_the_last_file_need_not_hold_the_maximum_for_the_stored_cursor_to_be_right(
    tmp_path: Path, world: World
) -> None:
    world.rows = list(reversed(ROWS))  # the first file now holds the newest rows
    unit = run(tmp_path, pipeline_attrs(UNLOAD, **MERGE))
    assert len(world.stages[next(iter(world.stages))]) == 3
    assert stored_cursor(unit) == date(2020, 3, 10)


@pytest.mark.parametrize(
    "setting, column",
    [
        ("NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_LOAD_ID", "_dlt_load_id"),
        ("NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_ID", "_dlt_id"),
    ],
)
def test_an_unload_into_a_table_with_a_stored_not_null_dlt_column_is_refused_before_any_statement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, world: World, setting: str, column: str
) -> None:
    # a table first loaded with the normalizer on stores that _dlt_ column NOT NULL
    monkeypatch.setenv(setting, "true")
    unit = run(tmp_path, pipeline_attrs(CURSOR, **MERGE))
    monkeypatch.delenv(setting)
    stored = unit.pipeline.default_schema.tables["orders"]["columns"]
    assert stored[column].get("nullable") is False
    before = dlt_columns_of(unit)
    world.calls.clear()
    text = failure(tmp_path, pipeline_attrs(UNLOAD, **MERGE))
    assert "'orders'" in text and repr(column) in text and "NOT NULL" in text, text
    assert "transport: arrow" in text, text
    assert world.calls == []
    assert dlt_columns_of(unit) == before
    assert query(tmp_path, "select count(*) from raw.orders") == [(len(ROWS),)]


def test_stored_nullable_dlt_columns_are_neither_selected_nor_reordered_by_an_unload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, world: World
) -> None:
    run(tmp_path, pipeline_attrs(CURSOR, **MERGE))
    real = bulk._stored_table_columns

    def with_a_nullable_dlt_column_first(table: str) -> Dict[str, Dict[str, Any]]:
        found = real(table)
        assert found, "the first load stored the table"
        return {"_dlt_load_id": {"name": "_dlt_load_id", "data_type": "text", "nullable": True}, **found}

    monkeypatch.setattr(bulk, "_stored_table_columns", with_a_nullable_dlt_column_first)
    world.calls.clear()
    run(tmp_path, pipeline_attrs(UNLOAD, **MERGE))
    assert re.findall(r'AS "([^"]+)"', world.statements("COPY")[0]) == ["id", "note", "day"]


@pytest.mark.parametrize("planned", [D("amount", "FIXED", 14, 2), D("amount", "FIXED", 12, 3)])
def test_a_decimal_whose_precision_or_scale_differs_from_the_stored_one_is_refused(planned: D) -> None:
    from dag_tools.asset_wrappers.snowflake_plan import plan_columns
    from dlt.common.normalizers.naming.snake_case import NamingConvention

    stored = {"amount": {"name": "amount", "data_type": "decimal", "precision": 12, "scale": 2}}
    columns = plan_columns([planned], NamingConvention())
    with pytest.raises(ValueError) as caught:
        bulk.check_stored_types("orders", columns, stored)
    assert "orders" in str(caught.value) and "'amount'" in str(caught.value) and "decimal(12,2)" in str(caught.value)
    same = plan_columns([D("amount", "FIXED", 12, 2)], NamingConvention())
    bulk.check_stored_types("orders", same, stored)  # the same type passes


def test_outside_a_dlt_source_there_are_no_stored_columns() -> None:
    assert bulk._stored_columns("orders", None) == {}


def test_an_unexpected_error_while_reading_the_stored_schema_is_not_swallowed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, world: World
) -> None:
    def broken() -> Any:
        raise RuntimeError("schema read broke")

    monkeypatch.setattr(bulk.dlt.current, "source_schema", broken)
    assert "schema read broke" in failure(tmp_path, pipeline_attrs(UNLOAD, **MERGE))


def test_a_column_the_source_lost_is_unloaded_as_a_typed_null_in_its_stored_place(
    tmp_path: Path, world: World
) -> None:
    attrs = pipeline_attrs(UNLOAD, **MERGE)
    run(tmp_path, attrs)
    world.descriptions = [D("id", "FIXED", 9, 0, False), D("day", "DATE")]
    world.calls.clear()
    run(tmp_path, attrs)
    sql = world.statements("COPY")[0]
    assert re.findall(r'AS "([^"]+)"', sql) == ["id", "note", "day"]
    assert 'CAST(NULL AS VARCHAR) AS "note"' in sql


def test_windows_and_the_cursor_work_as_on_arrow_and_a_second_run_reads_from_the_stored_value(
    tmp_path: Path, world: World
) -> None:
    attrs = pipeline_attrs({**UNLOAD, "window_days": 30, "lookback_days": 5}, **MERGE)
    unit = run(tmp_path, attrs)
    assert world.windows() == [
        {"lo": date(2020, 1, 5), "hi": date(2020, 2, 4)},
        {"lo": date(2020, 2, 4), "hi": date(2020, 3, 5)},
        {"lo": date(2020, 3, 5)},
    ]
    assert len(world.statements("CREATE")) == 3 and len(world.statements("DROP")) == 3
    assert stored_cursor(unit) == date(2020, 3, 10)
    world.calls.clear()
    world.rows = [r for r in ROWS if r[0] != 6] + [(6, "f2", date(2020, 3, 10)), (7, "g", date(2020, 4, 1))]
    unit = run(tmp_path, attrs)
    assert world.windows() == [{"lo": date(2020, 3, 5)}]
    assert query(tmp_path, "select id, note from raw.orders order by id") == [
        (1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e"), (6, "f2"), (7, "g")]
    assert stored_cursor(unit) == date(2020, 4, 1)


def test_the_benchmark_script_prints_help_without_credentials() -> None:
    import importlib.util

    path = Path(__file__).resolve().parent.parent / "scripts" / "benchmark_snowflake_bulk.py"
    spec = importlib.util.spec_from_file_location("benchmark_snowflake_bulk", path)
    module = importlib.util.module_from_spec(spec)  # type: ignore[arg-type]
    spec.loader.exec_module(module)  # type: ignore[union-attr]
    assert "--yes-run-against-snowflake" in module.build_parser().format_help()
    with pytest.raises(SystemExit) as stop:
        module.main([])
    assert stop.value.code == 2
    with pytest.raises(SystemExit) as stop:
        module.main(["--table", "orders", "--database", "d", "--schema", "s", "--destination", "x.duckdb"])
    assert stop.value.code == 2  # all given, but without the flag it does not run


def test_a_normalizer_turned_on_after_the_load_still_refuses_unload_at_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, world: World
) -> None:
    unit = runnable(tmp_path, pipeline_attrs(UNLOAD, **MERGE))
    monkeypatch.setenv("NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_ID", "true")
    with pytest.raises(Exception) as caught:
        unit.run()
    assert "NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_ID" in chain_text(caught.value) and "orders" in chain_text(caught.value)
    assert not world.statements("CREATE")
