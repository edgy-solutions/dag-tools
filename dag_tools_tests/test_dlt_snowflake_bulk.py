"""The ``snowflake_bulk`` source kind, end to end, against a fake connection and DuckDB.

No Snowflake: a fake connection serves synthetic Arrow batches (several int widths) and
records every statement. The tables, columns and credentials are synthetic.
"""
from __future__ import annotations

import json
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
    calls: List[Tuple[str, Optional[Dict[str, Any]]]] = field(default_factory=list)
    connections: List["FakeConnection"] = field(default_factory=list)
    credentials: List[Dict[str, Any]] = field(default_factory=list)

    def windows(self) -> List[Dict[str, Any]]:
        return [p or {} for sql, p in self.calls if sql.startswith("SELECT") and "MIN(" not in sql
                and not sql.startswith("DESCRIBE")]

    def selects(self) -> List[str]:
        return [s for s, _ in self.calls if s.startswith("SELECT") and "MIN(" not in s]


class FakeCursor:
    def __init__(self, world: World, connection: "FakeConnection") -> None:
        self.world, self.connection, self._params = world, connection, None
        self._sql = ""

    def describe(self, sql: str) -> List[Any]:
        self.world.calls.append(("DESCRIBE " + sql, None))
        return list(self.world.descriptions)

    def execute(self, sql: str, params: Optional[Dict[str, Any]] = None) -> "FakeCursor":
        self.world.calls.append((sql, params))
        self._sql, self._params = sql, params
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
            yield pa.table({
                "id": pa.array(ids, type=width),
                "note": pa.array([r[1] for r in chunk], type=pa.string()),
                "day": pa.array([r[2] for r in chunk], type=pa.date32()),
            })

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
    ("unload", pipeline_attrs({**CURSOR, "transport": "unload"}),
     ["'p'", "orders", "transport", "not built yet"]),
    ("window_days_no_cursor", pipeline_attrs({"primary_key": "id", "window_days": 30}),
     ["'p'", "orders", "window_days", "cursor"]),
    ("horizon_days_no_cursor", pipeline_attrs({"primary_key": "id", "horizon_days": 30}),
     ["'p'", "orders", "horizon_days", "cursor"]),
    ("horizon_without_window", pipeline_attrs({**CURSOR, "horizon_days": 30}),
     ["'p'", "orders", "horizon_days", "window_days"]),
    ("initial_value", pipeline_attrs({**CURSOR, "initial_value": "2020-01-01"}),
     ["'p'", "orders", "initial_value"]),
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
    text = failure(tmp_path, pipeline_attrs({**CURSOR, "transport": "unload"}), build_only=True)
    assert "not built yet" in text and "orders" in text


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
