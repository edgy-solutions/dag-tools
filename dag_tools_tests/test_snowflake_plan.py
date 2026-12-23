"""Planning for a bulk read: type map, Arrow schema, casts, windows, SQL, footer."""
from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal

import pyarrow as pa
import pytest
from dlt.common.libs.pyarrow import py_arrow_to_table_schema_columns
from dlt.common.normalizers.naming.snake_case import NamingConvention

from dag_tools.asset_wrappers.snowflake_plan import (
    ColumnDescription as D,
    PlanError,
    Window,
    cast_to_plan,
    check_footer,
    create_stage_sql,
    dlt_columns,
    drop_stage_sql,
    plan_column,
    plan_columns,
    planned_schema,
    quote_ident,
    unload_sql,
    window_sql,
)
from dag_tools.asset_wrappers.snowflake_windows import plan_windows, value_to_store

NAMING = NamingConvention()
NOW = datetime(2026, 6, 10, 12, 0, tzinfo=timezone.utc)

TYPE_ROWS = [
    (D("a", "FIXED", 2, 0), pa.int8(), {"data_type": "bigint", "precision": 8}),
    (D("a", "FIXED", 3, 0), pa.int16(), {"data_type": "bigint", "precision": 16}),
    (D("a", "FIXED", 4, 0), pa.int16(), {"data_type": "bigint", "precision": 16}),
    (D("a", "FIXED", 5, 0), pa.int32(), {"data_type": "bigint", "precision": 32}),
    (D("a", "FIXED", 9, 0), pa.int32(), {"data_type": "bigint", "precision": 32}),
    (D("a", "FIXED", 10, 0), pa.int64(), {"data_type": "bigint"}),
    (D("a", "FIXED", 18, 0), pa.int64(), {"data_type": "bigint"}),
    (D("a", "FIXED", 19, 0), pa.decimal128(19, 0), {"data_type": "decimal", "precision": 19, "scale": 0}),
    (D("a", "FIXED", 38, 0), pa.decimal128(38, 0), {"data_type": "decimal", "precision": 38, "scale": 0}),
    (D("a", "FIXED", 30, 0), pa.decimal128(30, 0), {"data_type": "decimal", "precision": 30, "scale": 0}),
    (D("a", "FIXED", 12, 3), pa.decimal128(12, 3), {"data_type": "decimal", "precision": 12, "scale": 3}),
    (D("a", "FIXED", 50, 5), pa.decimal256(50, 5), {"data_type": "decimal", "precision": 50, "scale": 5}),
    (D("a", "REAL"), pa.float64(), {"data_type": "double"}),
    (D("a", "TEXT"), pa.string(), {"data_type": "text"}),
    (D("a", "BINARY"), pa.binary(), {"data_type": "binary"}),
    (D("a", "BOOLEAN"), pa.bool_(), {"data_type": "bool"}),
    (D("a", "DATE"), pa.date32(), {"data_type": "date"}),
    (D("a", "TIME"), pa.time64("us"), {"data_type": "time", "precision": 6}),
    (D("a", "TIMESTAMP_NTZ"), pa.timestamp("us"), {"data_type": "timestamp", "precision": 6, "timezone": False}),
    (D("a", "TIMESTAMP_LTZ"), pa.timestamp("us", tz="UTC"), {"data_type": "timestamp", "precision": 6, "timezone": True}),
    (D("a", "TIMESTAMP_TZ"), pa.timestamp("us", tz="UTC"), {"data_type": "timestamp", "precision": 6, "timezone": True}),
    (D("a", "VARIANT"), pa.string(), {"data_type": "json"}),
    (D("a", "OBJECT"), pa.string(), {"data_type": "json"}),
    (D("a", "ARRAY"), pa.string(), {"data_type": "json"}),
]
IDS = [f"{r[0].type_code}-{r[0].precision}-{r[0].scale}" for r in TYPE_ROWS]


@pytest.mark.parametrize("desc,arrow,hint", TYPE_ROWS, ids=IDS)
def test_type_map_row(desc, arrow, hint):
    col = plan_column(desc, NAMING)
    assert col.arrow_type == arrow
    assert {k: v for k, v in col.hint.items() if k not in ("name", "nullable")} == hint


@pytest.mark.parametrize("desc,arrow,hint", TYPE_ROWS, ids=IDS)
def test_arrow_round_trips_to_the_same_dlt_type(desc, arrow, hint):
    col = plan_column(desc, NAMING)
    back = py_arrow_to_table_schema_columns(planned_schema([col]))["a"]
    if hint["data_type"] == "json":
        # a string arrives as text; the json hint is what makes it json
        assert back["data_type"] == "text" and col.hint["data_type"] == "json"
        return
    for key, value in hint.items():
        assert back.get(key, True if key == "timezone" else None) == value, key


def test_the_connector_type_code_is_named():
    FIELD_ID_TO_NAME = pytest.importorskip("snowflake.connector.constants").FIELD_ID_TO_NAME

    code = next(k for k, v in FIELD_ID_TO_NAME.items() if v == "TIMESTAMP_LTZ")
    assert plan_column(D("a", code), NAMING).type_name == "TIMESTAMP_LTZ"


def test_an_unsupported_type_is_refused_naming_column_and_type():
    with pytest.raises(PlanError, match=r"'geo'.*GEOGRAPHY"):
        plan_column(D("geo", "GEOGRAPHY"), NAMING)


def test_nullability_carries_to_the_hint_and_the_schema():
    cols = plan_columns([D("a", "TEXT", is_nullable=False), D("b", "TEXT")], NAMING)
    assert [c.hint["nullable"] for c in cols] == [False, True]
    assert [f.nullable for f in planned_schema(cols)] == [False, True]
    assert dlt_columns(cols)["a"]["nullable"] is False


def test_names_are_normalized_and_the_source_name_kept():
    (col,) = plan_columns([D("Order Date", "DATE")], NAMING)
    assert (col.source_name, col.name) == ("Order Date", "order_date")
    assert planned_schema([col]).names == ["order_date"]


def test_two_columns_that_normalize_alike_are_refused():
    with pytest.raises(PlanError, match="both normalize"):
        plan_columns([D("Item Id", "TEXT"), D("item_id", "TEXT")], NAMING)


# ------------------------------------------------------------ casts

SCHEMA = planned_schema(plan_columns(
    [D("a", "FIXED", 9, 0), D("b", "FIXED", 4, 0), D("c", "TEXT")], NAMING))


def test_wider_ints_and_reordered_columns_are_cast_to_the_plan():
    t = pa.table({"c": ["x", "y"], "b": pa.array([1, 2], pa.int64()), "a": pa.array([3, 4], pa.int8())})
    out = cast_to_plan(t, SCHEMA)
    assert out.schema.equals(SCHEMA)
    assert out.to_pydict() == {"a": [3, 4], "b": [1, 2], "c": ["x", "y"]}


def test_a_record_batch_stays_a_record_batch():
    b = pa.record_batch({"c": ["x"], "b": [1], "a": [2]})
    out = cast_to_plan(b, SCHEMA)
    assert isinstance(out, pa.RecordBatch) and out.schema.equals(SCHEMA)


def test_a_lossy_cast_is_refused_naming_the_column():
    t = pa.table({"a": pa.array([1], pa.int64()), "b": pa.array([70000], pa.int64()), "c": ["x"]})
    with pytest.raises(PlanError, match="'b'"):
        cast_to_plan(t, SCHEMA)


def test_a_fractional_float_into_an_int_is_refused():
    t = pa.table({"a": [1.5], "b": [1], "c": ["x"]})
    with pytest.raises(PlanError, match="'a'"):
        cast_to_plan(t, SCHEMA)


def test_a_missing_column_and_a_null_in_a_not_null_column_are_refused():
    with pytest.raises(PlanError, match="'c' is missing"):
        cast_to_plan(pa.table({"a": [1], "b": [1]}), SCHEMA)
    s = planned_schema(plan_columns([D("a", "TEXT", is_nullable=False)], NAMING))
    with pytest.raises(PlanError, match="'a'.*not null"):
        cast_to_plan(pa.table({"a": ["x", None]}), s)


# ------------------------------------------------------------ windows

D1, D5, D10 = date(2026, 1, 1), date(2026, 1, 5), date(2026, 1, 10)


def test_first_run_starts_at_the_source_minimum_and_without_window_days_is_one_open_window():
    w = plan_windows(None, D1, D10, NOW)
    assert w == [Window(D1, None)]


def test_closed_windows_then_one_open_window_without_a_horizon():
    w = plan_windows(None, D1, date(2026, 1, 11), NOW, window_days=5)
    assert w == [Window(date(2026, 1, 1), date(2026, 1, 6)),
                 Window(date(2026, 1, 6), date(2026, 1, 11)),
                 Window(date(2026, 1, 11), None)]


def test_a_later_run_starts_at_stored_minus_lookback():
    w = plan_windows(date(2026, 1, 8), D1, D10, NOW, lookback_days=3)
    assert w == [Window(date(2026, 1, 5), None)]


def test_a_stored_cursor_in_the_future_is_capped_before_the_lookback():
    stored = datetime(2027, 1, 1, tzinfo=timezone.utc)
    src_max = datetime(2027, 1, 2, tzinfo=timezone.utc)
    src_min = datetime(2026, 1, 1, tzinfo=timezone.utc)
    (w,) = plan_windows(stored, src_min, src_max, NOW, lookback_days=1, cursor_cap=True)
    assert w.lo == datetime(2026, 6, 9, 12, 0, tzinfo=timezone.utc)
    (w,) = plan_windows(stored, src_min, src_max, NOW, lookback_days=1, cursor_cap=False)
    assert w.lo == datetime(2026, 12, 31, tzinfo=timezone.utc)


def test_a_horizon_cuts_the_closed_windows_and_a_far_future_row_is_not_dropped():
    far = date(2099, 1, 1)
    w = plan_windows(None, date(2026, 6, 1), far, NOW, window_days=5, horizon_days=10)
    assert w[-1].hi is None and w[-1].lo <= far
    assert all(x.hi is not None and x.hi <= date(2026, 6, 20) for x in w[:-1])
    assert w[-1].lo == w[-2].hi  # contiguous: nothing between the last closed and the open


def test_a_horizon_past_the_source_maximum_makes_no_window_that_starts_after_it():
    top = date(2026, 6, 12)
    w = plan_windows(None, date(2026, 6, 1), top, NOW, window_days=5, horizon_days=100)
    assert w == [Window(date(2026, 6, 1), date(2026, 6, 6)),
                 Window(date(2026, 6, 6), date(2026, 6, 11)),
                 Window(date(2026, 6, 11), None)]
    assert all(x.lo <= top for x in w)


def test_windows_are_contiguous_and_cover_the_max():
    w = plan_windows(None, D1, D10, NOW, window_days=3)
    assert w[0].lo == D1
    for a, b in zip(w, w[1:]):
        assert a.hi == b.lo
    assert w[-1].hi is None and w[-1].lo <= D10


def test_an_empty_source_has_no_windows():
    assert plan_windows(None, None, None, NOW, window_days=2) == []
    assert plan_windows(date(2026, 1, 1), None, None, NOW) == []


def test_datetime_cursors_work_naive_as_utc():
    lo, hi = datetime(2026, 1, 1), datetime(2026, 1, 3, 6)
    w = plan_windows(None, lo, hi, NOW, window_days=1)
    assert w[0] == Window(datetime(2026, 1, 1), datetime(2026, 1, 2))
    assert w[-1] == Window(datetime(2026, 1, 3), None)
    w = plan_windows(None, lo, datetime(2099, 1, 1), NOW, window_days=1, horizon_days=2)
    assert w[-2].hi == datetime(2026, 6, 12) and w[-1].hi is None


def test_other_cursor_types_are_refused():
    with pytest.raises(TypeError, match="date or datetime"):
        plan_windows(None, 1, 5, NOW)
    with pytest.raises(TypeError, match="mix"):
        plan_windows(None, D1, datetime(2026, 2, 1), NOW)


def test_the_stored_value_is_the_loaded_max_clamped_by_the_cap():
    future = date(2099, 1, 1)
    assert value_to_store(future, NOW, True) == date(2026, 6, 10)
    assert value_to_store(future, NOW, False) == future
    assert value_to_store(None, NOW, True) is None


# ------------------------------------------------------------ SQL

COLS = plan_columns([D("Id", "FIXED", 9, 0), D('we"ird', "TEXT"), D("Ts", "TIMESTAMP_NTZ"),
                     D("Doc", "VARIANT")], NAMING)


def test_window_sql_has_binds_and_no_values():
    lo, hi = date(2026, 1, 1), date(2026, 1, 8)
    sql, params = window_sql("DB", "SC", "T", COLS, "Ts", Window(lo, hi))
    assert sql == ('SELECT "Id", "we""ird", "Ts", "Doc" FROM "DB"."SC"."T" '
                   'WHERE "Ts" >= %(lo)s AND "Ts" < %(hi)s')
    assert params == {"lo": lo, "hi": hi}
    assert "2026" not in sql


def test_the_open_window_has_no_upper_bound_and_no_cursor_no_where():
    sql, params = window_sql("DB", "SC", "T", COLS, "Ts", Window(D1, None))
    assert sql.endswith('WHERE "Ts" >= %(lo)s') and params == {"lo": D1}
    sql, params = window_sql("DB", "SC", "T", COLS, None, None)
    assert "WHERE" not in sql and params == {}


def test_a_hostile_value_never_reaches_the_sql_text():
    evil = "x'; DROP TABLE t; --"
    sql, params = window_sql("DB", "SC", "T", COLS, "Ts", Window(evil, evil))
    assert evil not in sql and params["lo"] == evil
    usql, _ = unload_sql("st", "DB", "SC", "T", COLS, "Ts", Window(evil, evil))
    assert evil not in usql


def test_identifier_quoting_doubles_quotes():
    assert quote_ident('a"b') == '"a""b"'


def test_unload_sql_reorders_appends_new_columns_and_types_a_missing_one_as_null():
    stored = {"gone": {"name": "gone", "data_type": "decimal", "precision": 10, "scale": 2}}
    sql, params = unload_sql("st", "DB", "SC", "T", COLS, "Ts", Window(D1, None),
                             order=["ts", "gone", "id"], stored=stored)
    assert sql.startswith("COPY INTO @st FROM (SELECT ")
    items = sql.split("SELECT ", 1)[1].split(" FROM \"DB\"")[0]
    assert items == ('CAST("Ts" AS TIMESTAMP_NTZ(6)) AS "ts", CAST(NULL AS NUMBER(10,2)) AS "gone", '
                     'CAST("Id" AS NUMBER(9,0)) AS "id", CAST("we""ird" AS VARCHAR) AS "we_ird", '
                     'TO_JSON("Doc") AS "doc"')
    assert sql.endswith('WHERE "Ts" >= %(lo)s) FILE_FORMAT = (TYPE = PARQUET) HEADER = TRUE')
    assert params == {"lo": D1}


@pytest.mark.parametrize("precision,digits", [(8, 3), (16, 5), (32, 10), (None, 19)])
def test_a_lost_integer_column_is_unloaded_as_a_typed_null_at_its_stored_width(precision, digits):
    hint = {"name": "gone", "data_type": "bigint"}
    if precision:
        hint["precision"] = precision
    sql, _ = unload_sql("st", "DB", "SC", "T", COLS, None, None, order=["gone", "id"], stored={"gone": hint})
    assert f'CAST(NULL AS NUMBER({digits},0)) AS "gone"' in sql


def test_a_missing_column_without_a_stored_type_is_refused():
    with pytest.raises(PlanError, match="'gone'"):
        unload_sql("st", "DB", "SC", "T", COLS, None, None, order=["gone"])


def test_stage_statements_and_a_bad_stage_name():
    assert create_stage_sql("s1") == "CREATE TEMPORARY STAGE s1"
    assert drop_stage_sql("s1") == "DROP STAGE IF EXISTS s1"
    with pytest.raises(PlanError):
        create_stage_sql("s1; DROP")


# ------------------------------------------------------------ footer

def test_footer_accepts_the_plan_and_refuses_reorder_and_retype(tmp_path):
    import pyarrow.parquet as pq

    plan = planned_schema(COLS)
    good = tmp_path / "g.parquet"
    pq.write_table(pa.Table.from_pylist([], schema=plan), good)
    check_footer(pq.read_schema(good), plan)

    swapped = pa.schema([plan.field(1), plan.field(0), plan.field(2), plan.field(3)])
    with pytest.raises(PlanError, match=r"column 0 is named 'we_ird'; expected 'id'"):
        check_footer(swapped, plan)
    retyped = plan.set(0, pa.field("id", pa.int64()))
    p = tmp_path / "r.parquet"
    pq.write_table(pa.Table.from_pylist([], schema=retyped), p)
    with pytest.raises(PlanError, match=r"'id'.*int64.*expected int32"):
        check_footer(pq.read_schema(p), plan)
    with pytest.raises(PlanError, match="file ends at column 3; expected 'doc'"):
        check_footer(plan.remove(3), plan)
    with pytest.raises(PlanError, match="column 4 'extra' is not in the plan"):
        check_footer(plan.append(pa.field("extra", pa.int32())), plan)
