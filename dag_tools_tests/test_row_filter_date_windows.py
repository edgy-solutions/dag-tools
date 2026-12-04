"""Date windows and ordering operators on the shared row-filter grammar.

``row_filters`` (a dlt pipeline) and a contract mapping's ``where`` share one
validator. The relative date exists only in ``row_filters``. No live database:
each dialect's SQL is compiled from a fixture. The snowflake and clickhouse
SQLAlchemy dialects are not installed, so a minimal stand-in
(``DefaultDialect`` with that ``name``) selects the same ``@compiles`` hook.
All table and column names are invented.
"""
import sqlite3
from datetime import date, datetime, timezone
from decimal import Decimal

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import mssql, oracle, postgresql, sqlite
from sqlalchemy.engine.default import DefaultDialect

from dag_tools.asset_wrappers import row_filters as rf
from dag_tools.contract_mapping import WHERE_OPS, validate_where
from dag_tools.contract_mapping.emit import (
    RenderError,
    _filter_holds,
    _sql_predicate,
)
from dag_tools.contract_mapping.plan import PlannedFilter


class _Snowflake(DefaultDialect):
    name = "snowflake"


class _ClickHouse(DefaultDialect):
    name = "clickhouse"


class _Db2Sa(DefaultDialect):
    name = "ibm_db_sa"


class _Db2(DefaultDialect):
    name = "db2"


def _orders() -> sa.Table:
    return sa.Table(
        "orders", sa.MetaData(),
        sa.Column("id", sa.Integer), sa.Column("event_date", sa.Date),
    )


def _filter(**kw):
    return rf.RowFilter.model_validate({"column": "event_date", **kw})


def _compile(dialect, flt):
    table = _orders()
    query = sa.select(table).where(rf.predicate(table.c.event_date, flt))
    compiled = query.compile(dialect=dialect)
    return str(compiled).replace("\n", " "), compiled.params


WINDOW = {
    "op": "between",
    "values": [{"relative": "today", "days": -14}, {"relative": "today"}],
}


@pytest.mark.parametrize(
    "dialect, expected_low, expected_high",
    [
        (postgresql.dialect(),
         "CURRENT_DATE + CAST(%(days_1)s AS INTEGER)",
         "CURRENT_DATE + CAST(%(days_2)s AS INTEGER)"),
        (mssql.dialect(),
         "DATEADD(day, :days_1, CAST(GETDATE() AS DATE))",
         "DATEADD(day, :days_2, CAST(GETDATE() AS DATE))"),
        (_Snowflake(),
         "DATEADD(day, :days_1, CURRENT_DATE())", "DATEADD(day, :days_2, CURRENT_DATE())"),
        (_ClickHouse(),
         "addDays(today(), :days_1)", "addDays(today(), :days_2)"),
        (oracle.dialect(),
         "TRUNC(SYSDATE) + :days_1", "TRUNC(SYSDATE) + :days_2"),
        (_Db2Sa(),
         "ADD_DAYS(CURRENT DATE, CAST(:days_1 AS INTEGER))",
         "ADD_DAYS(CURRENT DATE, CAST(:days_2 AS INTEGER))"),
        (_Db2(),
         "ADD_DAYS(CURRENT DATE, CAST(:days_1 AS INTEGER))",
         "ADD_DAYS(CURRENT DATE, CAST(:days_2 AS INTEGER))"),
    ],
)
def test_today_window_per_dialect(dialect, expected_low, expected_high):
    sql, params = _compile(dialect, _filter(**WINDOW))
    assert f"BETWEEN {expected_low} AND {expected_high}" in sql
    # days is a bound parameter, never part of the text.
    assert "-14" not in sql
    assert sorted(params.values()) == [-14, 0]


@pytest.mark.parametrize(
    "dialect, expected",
    [
        (postgresql.dialect(),
         "CURRENT_TIMESTAMP + CAST(%(days_1)s AS INTEGER) * INTERVAL '1 day'"),
        (mssql.dialect(), "DATEADD(day, :days_1, GETDATE())"),
        (_Snowflake(), "DATEADD(day, :days_1, CURRENT_TIMESTAMP())"),
        (_ClickHouse(), "addDays(now(), :days_1)"),
        (oracle.dialect(), "SYSDATE + :days_1"),
        (_Db2Sa(), "ADD_DAYS(CURRENT TIMESTAMP, CAST(:days_1 AS INTEGER))"),
        (_Db2(), "ADD_DAYS(CURRENT TIMESTAMP, CAST(:days_1 AS INTEGER))"),
    ],
)
def test_now_per_dialect(dialect, expected):
    sql, params = _compile(
        dialect, _filter(op=">=", value={"relative": "now", "days": -3})
    )
    assert f">= {expected}" in sql
    assert list(params.values()) == [-3]


def test_days_defaults_to_zero():
    _, params = _compile(
        postgresql.dialect(), _filter(op="<", value={"relative": "today"})
    )
    assert list(params.values()) == [0]


def test_an_unsupported_dialect_is_refused_naming_it():
    with pytest.raises(sa.exc.CompileError) as raised:
        _compile(sqlite.dialect(), _filter(**WINDOW))
    message = str(raised.value)
    assert "'sqlite'" in message
    for name in rf.RELATIVE_DIALECTS:
        assert name in message


def test_literals_are_bound_as_date_objects():
    flt = _filter(op="between", values=["2024-01-01", "2024-01-31T10:00:00"])
    assert flt.values == [date(2024, 1, 1), datetime(2024, 1, 31, 10)]
    sql, params = _compile(postgresql.dialect(), flt)
    assert "BETWEEN %(event_date_1)s AND %(event_date_2)s" in sql
    assert date(2024, 1, 1) in params.values()


@pytest.mark.parametrize("op, sign", [("<", "<"), ("<=", "<="), (">", ">"), (">=", ">=")])
def test_ordering_ops_render(op, sign):
    sql, params = _compile(postgresql.dialect(), _filter(op=op, value=5))
    assert f"event_date {sign} %(event_date_1)s" in sql
    assert list(params.values()) == [5]


def test_the_grammar_is_one_list():
    assert set(rf.OPS) == set(WHERE_OPS)
    assert {"<", "<=", ">", ">=", "between"} <= set(WHERE_OPS)


# --------------------------------------------------------------------------
# grammar refusals
# --------------------------------------------------------------------------
def _refused(match, **kw):
    with pytest.raises(ValueError, match=match):
        validate_where({"column": "event_date", **kw}, allow_relative=True)


@pytest.mark.parametrize("op", ["<", "<=", ">", ">="])
def test_comparison_shape_refusals(op):
    _refused("takes `value`", op=op, values=[1])
    _refused("takes `value`", op=op)
    _refused("takes `value`", op=op, value=1, values=[1])


def test_between_shape_refusals():
    _refused("exactly two", op="between", values=[1])
    _refused("exactly two", op="between", values=[1, 2, 3])
    _refused("exactly two", op="between", value=1)
    _refused("exactly two", op="between", value=1, values=[1, 2])


def test_plain_text_ordering_is_refused_with_the_reason():
    _refused("collation", op=">", value="abc")
    _refused("collation", op="between", values=["a", "b"])
    _refused("not an ISO-8601", op="<", value="2024-13-45")


@pytest.mark.parametrize(
    "kw",
    [
        {"op": ">", "value": True},
        {"op": ">", "value": 1.5},
        {"op": ">", "value": None},
        {"op": "between", "values": [True, 3]},
        {"op": "between", "values": [1, "2024-01-01"]},
        {"op": "between", "values": [1, 2.5]},
    ],
)
def test_bool_float_null_and_mixed_kinds_are_refused(kw):
    with pytest.raises(ValueError, match="event_date"):
        validate_where({"column": "event_date", **kw}, allow_relative=True)


def test_relative_dict_refusals():
    _refused("only `relative` and `days`", op=">", value={"relative": "today", "hours": 1})
    _refused("`relative` must be", op=">", value={"relative": "tomorrow"})
    _refused("`relative` must be", op=">", value={"days": 1})
    _refused("`days` must be an integer", op=">", value={"relative": "today", "days": True})
    _refused("`days` must be an integer", op=">", value={"relative": "today", "days": 1.5})
    _refused("allowed only with", op="=", value={"relative": "today"})
    _refused("allowed only with", op="in", values=[{"relative": "today"}])
    _refused("cannot be paired", op="between", values=[{"relative": "today"}, "2024-01-01"])
    _refused("cannot be paired", op="between", values=[3, {"relative": "today"}])


def test_a_relative_date_is_refused_on_row_filters_with_a_bad_key_via_the_model():
    with pytest.raises(ValueError, match="only `relative` and `days`"):
        _filter(op=">", value={"relative": "now", "weeks": 1})


def test_a_mapping_refuses_a_relative_date_naming_the_filter():
    from dag_tools.contract_mapping.mapping import RowFilter as MappingFilter

    with pytest.raises(ValueError) as raised:
        MappingFilter.model_validate(
            {"column": "event_date", "op": ">=", "value": {"relative": "today", "days": -1}}
        )
    message = str(raised.value)
    assert "filter on 'event_date'" in message
    assert "needs a clock" in message
    assert "worker's clock" in message
    assert "row_filters" in message


def test_validate_where_default_refuses_a_relative_value():
    with pytest.raises(ValueError, match="needs a clock"):
        validate_where({"column": "c", "op": ">", "value": {"relative": "now"}})
    validate_where({"column": "c", "op": ">", "value": 3})  # existing call shape


# --------------------------------------------------------------------------
# the mapping's two routes agree on the new operators
# --------------------------------------------------------------------------
def _planned(op, value=None, values=None):
    return PlannedFilter(column="n", op=op, value=value, values=values)


def _sql_rows(flt, rows, column="n"):
    """Evaluate the rendered predicate in sqlite, so the SQL text is run."""
    connection = sqlite3.connect(":memory:")
    connection.execute(f"create table t (i integer, {column})")
    connection.executemany("insert into t values (?, ?)", list(enumerate(rows)))
    found = connection.execute(
        f"select i from t where {_sql_predicate(flt)} order by i"
    ).fetchall()
    return [i for (i,) in found]


def _py_rows(flt, rows):
    return [i for i, v in enumerate(rows) if _filter_holds(flt, {"n": v})]


INT_ROWS = [None, 1, 5, 10, 11, -3]
DATE_ROWS = [None, date(2024, 1, 1), date(2024, 1, 15), date(2024, 1, 31), date(2024, 2, 1)]


@pytest.mark.parametrize(
    "flt",
    [
        _planned("<", 10), _planned("<=", 10), _planned(">", 5), _planned(">=", 5),
        _planned("between", values=[5, 10]), _planned("between", values=[11, 11]),
    ],
)
def test_int_routes_agree(flt):
    assert _sql_rows(flt, INT_ROWS) == _py_rows(flt, INT_ROWS)


@pytest.mark.parametrize(
    "flt",
    [
        _planned("<", "2024-01-15"), _planned(">=", "2024-01-15"),
        _planned("between", values=["2024-01-01", "2024-01-31"]),
    ],
)
def test_date_routes_agree(flt):
    # sqlite stores a date as ISO text, which orders as the date does.
    sql_rows = [None if d is None else d.isoformat() for d in DATE_ROWS]
    assert _sql_rows(flt, sql_rows) == _py_rows(flt, DATE_ROWS)


def test_a_null_fails_every_new_operator():
    for flt in (_planned(">", 0), _planned("between", values=[0, 9])):
        assert _py_rows(flt, [None]) == []
        assert _sql_rows(flt, [None]) == []


def test_between_is_inclusive_at_both_ends():
    assert _py_rows(_planned("between", values=[5, 10]), [4, 5, 10, 11]) == [1, 2]


def test_a_datetime_value_against_a_date_literal_compares_at_midnight():
    flt = _planned(">=", "2024-01-15")
    assert _filter_holds(flt, {"n": datetime(2024, 1, 15, 0, 0)}) is True
    assert _filter_holds(flt, {"n": datetime(2024, 1, 14, 23, 59)}) is False


@pytest.mark.parametrize(
    "value, flt",
    [
        ("abc", _planned(">", 1)),
        (True, _planned(">", 1)),
        (3, _planned(">", "2024-01-01")),
        (date(2024, 1, 1), _planned(">", "2024-01-01T10:00:00")),
        (True, _planned("<=", 1)),
        (3, _planned("between", values=["2024-01-01", "2024-02-01"])),
    ],
)
def test_the_row_route_refuses_a_type_it_would_have_to_coerce(value, flt):
    with pytest.raises(RenderError, match="'n'"):
        _filter_holds(flt, {"n": value})


# --------------------------------------------------------------------------
# column checks
# --------------------------------------------------------------------------
def _engine(*ddl):
    engine = sa.create_engine("sqlite://", poolclass=sa.pool.StaticPool)
    with engine.begin() as conn:
        for statement in ddl:
            conn.exec_driver_sql(statement)
    return engine


def _callback(filters):
    parsed = rf.parse_row_filters("p", filters, list(filters))
    return rf.build_query_callback("p", parsed)


def _reflect(engine, name):
    return sa.Table(name, sa.MetaData(), autoload_with=engine)


def test_every_filtered_table_is_checked_on_the_first_call():
    engine = _engine("create table a (id integer)", "create table b (id integer)")
    cb = _callback({
        "a": [{"column": "id", "op": "not_null"}],
        "b": [{"column": "missing", "op": "not_null"}],
    })
    first = _reflect(engine, "a")
    # Table a is fine and would have loaded; b's bad column fails the run
    # on the first call, before a's query is returned.
    with pytest.raises(ValueError) as raised:
        cb(sa.select(first), first, None, engine)
    message = str(raised.value)
    assert "pipeline 'p'" in message and "'b'" in message and "'missing'" in message
    assert "['id']" in message


def test_a_second_run_checks_again():
    engine = _engine("create table a (id integer)", "create table b (id integer)")
    cb = _callback({
        "a": [{"column": "id", "op": "not_null"}],
        "b": [{"column": "id", "op": "not_null"}],
    })
    a, b = _reflect(engine, "a"), _reflect(engine, "b")
    cb(sa.select(a), a, None, engine)
    cb(sa.select(b), b, None, engine)
    with engine.begin() as conn:
        conn.exec_driver_sql("drop table b")
        conn.exec_driver_sql("create table b (other integer)")
    # Run 2: the table name `a` arrives again, which re-arms the check.
    with pytest.raises(ValueError, match="'b'.*'id'"):
        cb(sa.select(a), a, None, engine)


def test_a_filtered_table_outside_the_run_is_not_a_failure():
    engine = _engine("create table a (id integer)")
    cb = _callback({
        "a": [{"column": "id", "op": "not_null"}],
        "gone": [{"column": "id", "op": "not_null"}],
    })
    table = _reflect(engine, "a")
    assert cb(sa.select(table), table, None, engine) is not None


def test_a_hostile_column_name_is_refused_and_the_query_is_untouched():
    engine = _engine("create table a (id integer)")
    hostile = "id = id OR 1=1 --"
    cb = _callback({"a": [{"column": hostile, "op": "=", "value": 1}]})
    table = _reflect(engine, "a")
    query = sa.select(table)
    before = str(query.compile(engine))
    with pytest.raises(ValueError, match="does not have"):
        cb(query, table, None, None)  # the per-table check, no engine
    with pytest.raises(ValueError, match="does not have"):
        cb(query, table, None, engine)  # the all-tables check
    assert str(query.compile(engine)) == before


def test_a_real_column_named_with_quotes_and_semicolons_is_quoted_and_bound():
    name = "we\"ird'; drop table t; --"
    engine = sa.create_engine("sqlite://", poolclass=sa.pool.StaticPool)
    meta = sa.MetaData()
    t = sa.Table("t", meta, sa.Column("id", sa.Integer), sa.Column(name, sa.String))
    meta.create_all(engine)
    with engine.begin() as conn:
        conn.execute(t.insert(), [{"id": 1, name: "x"}, {"id": 2, name: "y"}])
    cb = _callback({"t": [{"column": name, "op": "=", "value": "x"}]})
    reflected = _reflect(engine, "t")
    query = cb(sa.select(reflected), reflected, None, engine)
    compiled = query.compile(engine)
    assert '"we""ird\'; drop table t; --" = ?' in str(compiled)
    assert list(compiled.params.values()) == ["x"]
    with engine.connect() as conn:
        assert [r.id for r in conn.execute(query)] == [1]
        assert conn.execute(sa.text("select count(*) from t")).scalar() == 2


# ---------------------------------------------------------------------------
# existing operators: no behaviour change
# ---------------------------------------------------------------------------

OLD_OPS = ("=", "!=", "in", "not_null", "not_in", "is_null")
NEW_OPS = ("<", "<=", ">", ">=", "between")


def test_the_six_old_operators_are_the_first_six_of_the_grammar():
    assert WHERE_OPS[:6] == ("=", "!=", "in", "not_in", "is_null", "not_null")
    assert set(OLD_OPS) | set(NEW_OPS) == set(WHERE_OPS)


@pytest.mark.parametrize(
    "value, flt, expected",
    [
        (Decimal("5"), _planned("=", 5), True),
        (5.0, _planned("=", 5), True),
        (Decimal("5.5"), _planned("=", 5), False),
        ("5", _planned("=", 5), False),
        (date(2024, 1, 1), _planned("=", 5), False),
        ("abc", _planned("!=", 5), True),
        (Decimal("5"), _planned("!=", 5), False),
        ("x", _planned("in", values=[1, 2]), False),
        (Decimal("2"), _planned("in", values=[1, 2]), True),
        ("x", _planned("not_in", values=[1, 2]), True),
        (b"x", _planned("not_in", values=[1, 2]), True),
        (True, _planned("=", 1), False),
        (True, _planned("in", values=[1]), False),
        (0, _planned("=", False), False),
        (date(2024, 1, 1), _planned("is_null"), False),
        (date(2024, 1, 1), _planned("not_null"), True),
        (None, _planned("is_null"), True),
        (None, _planned("not_null"), False),
        (None, _planned("="), False),
        (None, _planned("!=", 1), False),
        (None, _planned("not_in", values=[1]), False),
    ],
)
def test_old_operators_never_raise_on_mismatched_types(value, flt, expected):
    assert _filter_holds(flt, {"n": value}) is expected


def _accepted(flt):
    try:
        validate_where(flt)
        return True
    except ValueError:
        return False


def _w(op, **kw):
    return {"column": "c", "op": op, **kw}


# Each outcome was recorded from origin/master's validate_where.
OLD_ACCEPTED = [
    _w("=", value=1), _w("=", value="a"), _w("!=", value=1), _w("=", value=""),
    _w("in", values=[1]), _w("in", values=["a", "b"]), _w("not_in", values=[1, 2]),
    _w("is_null"), _w("not_null"), _w("=", value=1, extra=1),
]
OLD_REFUSED = [
    _w("="), _w("=", value=None), _w("=", value=True), _w("=", value=[1]),
    _w("=", value=1, values=[1]),
    _w("in", values=[]), _w("in", values="x"), _w("in", values=[None]),
    _w("in", values=[True]), _w("in"), _w("in", value=1),
    _w("is_null", value=1), _w("not_null", values=[1]),
    {"op": "="}, _w("!=", value=1.5), _w("in", values=["a", 2]),
    _w("not_in", values=[1.5]),
    # a dict value: refused on master by the literal check, still refused
    _w("=", value={"relative": "today"}),
    _w("!=", value={"relative": "today", "days": -1}),
    _w("in", values=[{"relative": "today"}]),
    _w("not_in", values=[1, {"relative": "now"}]),
    _w("is_null", value={"relative": "today"}),
    _w("not_null", values=[{"relative": "today"}]),
]


@pytest.mark.parametrize("flt", OLD_ACCEPTED, ids=str)
def test_validate_where_still_accepts_what_master_accepted(flt):
    assert _accepted(flt)
    validate_where(flt, allow_relative=True)


@pytest.mark.parametrize("flt", OLD_REFUSED, ids=str)
def test_validate_where_still_refuses_what_master_refused(flt):
    assert not _accepted(flt)
    with pytest.raises(ValueError):
        validate_where(flt, allow_relative=True)


@pytest.mark.parametrize(
    "value, literal, op, expected",
    [
        (Decimal("5"), 5, "<", False), (Decimal("5"), 5, "<=", True),
        (Decimal("5.01"), 5, ">", True), (Decimal("4.99"), 5, ">=", False),
        (5.5, 5, ">", True), (5.5, 5, "<", False),
        (4.5, 5, "<=", True), (5.0, 5, ">=", True),
    ],
)
def test_numeric_values_order_against_int_literals_as_sql_does(value, literal, op, expected):
    flt = _planned(op, literal)
    assert _filter_holds(flt, {"n": value}) is expected
    rows = [value] if not isinstance(value, Decimal) else [float(value)]
    assert (_sql_rows(flt, rows) == [0]) is expected


@pytest.mark.parametrize("value, expected", [
    (Decimal("1"), True), (Decimal("1.5"), True), (10.0, True),
    (Decimal("10.01"), False), (0.99, False), (3, True),
])
def test_between_takes_numeric_values_against_int_literals(value, expected):
    flt = _planned("between", values=[1, 10])
    assert _filter_holds(flt, {"n": value}) is expected


@pytest.mark.parametrize("op", ["<", "<=", ">", ">="])
@pytest.mark.parametrize("value", [Decimal("2"), 2.5, 3])
def test_every_ordering_op_accepts_decimal_and_float(op, value):
    assert isinstance(_filter_holds(_planned(op, 3), {"n": value}), bool)


def test_a_bool_is_refused_on_either_side():
    with pytest.raises(RenderError):
        _filter_holds(_planned("<", 3), {"n": True})
    with pytest.raises(ValueError):
        validate_where(_w(">", value=True))


def test_timezone_mismatch_and_date_against_datetime_stay_refused():
    aware = datetime(2024, 1, 1, tzinfo=timezone.utc)
    with pytest.raises(RenderError):
        _filter_holds(_planned(">", "2024-01-01T00:00:00"), {"n": aware})
    with pytest.raises(RenderError):
        _filter_holds(_planned(">", "2024-01-01T00:00:00+00:00"), {"n": datetime(2024, 1, 1)})
    with pytest.raises(RenderError):
        _filter_holds(_planned(">", "2024-01-01T10:00:00"), {"n": date(2024, 1, 1)})
    flt = _planned(">=", "2024-01-01")
    assert _filter_holds(flt, {"n": datetime(2024, 1, 1)}) is True


def test_a_reflection_error_skips_the_early_check_and_the_per_table_check_runs(monkeypatch):
    engine = _engine("create table a (id integer)", "create table b (id integer)")

    class Broken:
        def get_columns(self, *a, **k):
            raise RuntimeError("permission denied")

    cb = _callback({
        "a": [{"column": "id", "op": ">", "value": 1}],
        "b": [{"column": "id", "op": "not_null"}],
    })
    monkeypatch.setattr(sa, "inspect", lambda e: Broken())
    table = _reflect(engine, "a")
    query = cb(sa.select(table), table, None, engine)
    assert "id >" in str(query).replace("\n", " ")

    def boom(e):
        raise RuntimeError("cannot inspect")

    monkeypatch.setattr(sa, "inspect", boom)
    query = cb(sa.select(table), table, None, engine)
    assert "id >" in str(query).replace("\n", " ")
    cb2 = _callback({"a": [{"column": "missing", "op": "not_null"}]})
    with pytest.raises(ValueError, match="'missing'"):
        cb2(sa.select(table), table, None, engine)
