"""``query_callback`` in a DltPipelineComponent pipeline: a reference string.

Sqlite is the source, duckdb the destination. All names are invented.
"""
import inspect
import sqlite3

import pytest
import sqlalchemy as sa

pytest.importorskip("dlt")
pytest.importorskip("dagster_dlt")
pytest.importorskip("duckdb")

import duckdb

from dag_tools.asset_wrappers import row_filters as rf
from dag_tools_tests import _qcb_callbacks as cbs
from dag_tools_tests._dlt_component_helpers import load_component
from dag_tools_tests.test_dlt_pipeline_read_config import _Spy, _refusal

REF = "dag_tools_tests._qcb_callbacks:"


@pytest.fixture(autouse=True)
def _clear_calls():
    cbs.CALLS.clear()


def _orders():
    meta = sa.MetaData()
    table = sa.Table(
        "orders", meta,
        sa.Column("id", sa.Integer, primary_key=True),
        sa.Column("region", sa.String),
    )
    engine = sa.create_engine("sqlite://")
    meta.create_all(engine)
    with engine.begin() as con:
        con.execute(table.insert(), [
            {"id": 1, "region": "n"}, {"id": 2, "region": "n"},
            {"id": 3, "region": "s"}, {"id": 4, "region": "n"},
        ])
    return engine, table


def _ids(engine, query):
    with engine.connect() as con:
        return sorted(r[0] for r in con.execute(query))


def _cb(reference=None, raw=None, **kw):
    kw.setdefault("builds_sql_query", True)
    kw.setdefault("source_description", "type 'sql_database', driver 'sqlite'")
    return rf.callback_for("recent", raw, ["orders"], reference=reference, **kw)


def _flt():
    return {"orders": [{"column": "region", "op": "=", "value": "n"}]}


def test_no_reference_and_no_filters_is_none():
    assert _cb() is None


def test_the_dlt_callback_has_four_parameters_whatever_the_user_function():
    for name in ("two_arg", "four_arg", "star_args", "defaulted"):
        cb = _cb(REF + name)
        assert list(inspect.signature(cb).parameters) == [
            "query", "table", "incremental", "engine"
        ], name


def test_a_two_arg_callback_receives_query_and_table():
    engine, table = _orders()
    cb = _cb(REF + "two_arg")
    assert _ids(engine, cb(sa.select(table.c.id), table, "inc", engine)) == [2, 3, 4]
    assert cbs.CALLS == [("two", "orders")]


def test_a_four_arg_callback_receives_all_four():
    engine, table = _orders()
    cb = _cb(REF + "four_arg")
    assert _ids(engine, cb(sa.select(table.c.id), table, "inc", engine)) == [2, 3, 4]
    assert cbs.CALLS == [("four", "orders", "inc", engine)]


def test_star_args_and_defaulted_callbacks_get_four():
    engine, table = _orders()
    _cb(REF + "star_args")(sa.select(table.c.id), table, "inc", engine)
    _cb(REF + "defaulted")(sa.select(table.c.id), table, "inc", engine)
    assert cbs.CALLS == [("star", 3), ("defaulted", "inc", engine)]


def test_the_reference_alone_applies_without_filters():
    engine, table = _orders()
    cb = _cb(REF + "two_arg")
    assert _ids(engine, cb(sa.select(table.c.id), table, None, engine)) == [2, 3, 4]


def test_row_filters_apply_first_then_the_callback():
    engine, table = _orders()
    cb = _cb(REF + "two_arg", _flt())
    # region = 'n' leaves 1, 2, 4; the callback's id > 1 leaves 2, 4.
    assert _ids(engine, cb(sa.select(table.c.id), table, None, engine)) == [2, 4]
    assert cbs.CALLS == [("two", "orders")]


def test_filters_alone_still_work_and_take_four_parameters():
    engine, table = _orders()
    cb = _cb(None, _flt())
    assert len(inspect.signature(cb).parameters) == 4
    assert _ids(engine, cb(sa.select(table.c.id), table, None, engine)) == [1, 2, 4]


@pytest.mark.parametrize("reference, fragment", [
    ("no_colon_here", "exactly one colon"),
    ("a:b:c", "exactly one colon"),
    (":attr", "non-empty"),
    ("pkg.mod:", "non-empty"),
    ("no_such_module_qcb.sub:fn", "cannot be imported"),
    (REF + "missing", "no attribute"),
    (REF + "NOT_CALLABLE", "not callable"),
    (REF + "one_arg", "must accept"),
    (REF + "three_required", "must accept"),
    (REF + "keyword_only_required", "must accept"),
])
def test_load_time_refusals_name_the_pipeline_and_reference(reference, fragment):
    with pytest.raises(ValueError) as err:
        _cb(reference)
    text = str(err.value)
    assert "'recent'" in text
    assert repr(reference) in text
    assert fragment in text


def test_an_import_error_carries_the_error_text(tmp_path, monkeypatch):
    (tmp_path / "qcb_boom.py").write_text("raise RuntimeError('boom at import')\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    with pytest.raises(ValueError, match="boom at import"):
        _cb("qcb_boom:fn")


# --- the component and the dev loader --------------------------------------
def _pipe(**kw):
    return {"name": "alpha", "dest_schema": "raw", "sources": ["widgets"], **kw}


def test_the_component_resolves_the_reference_at_load(tmp_path, monkeypatch):
    spy = _Spy(monkeypatch)
    load_component(tmp_path, monkeypatch, pipelines={"p": _pipe(query_callback=REF + "two_arg")})
    cb = spy.last["query_callback"]
    assert list(inspect.signature(cb).parameters) == [
        "query", "table", "incremental", "engine"
    ]


def test_the_component_refuses_a_bad_reference_naming_the_pipeline(tmp_path, monkeypatch):
    text = _refusal(lambda: load_component(
        tmp_path, monkeypatch, pipelines={"p": _pipe(query_callback=REF + "missing")},
    ))
    assert "pipeline 'p'" in text and "no attribute" in text


def test_the_component_refuses_a_source_that_builds_no_query(tmp_path, monkeypatch):
    text = _refusal(lambda: load_component(
        tmp_path, monkeypatch, source_type="systemlink_test_monitor",
        pipelines={"p": _pipe(query_callback=REF + "two_arg")},
    ))
    assert "pipeline 'p'" in text
    assert "query_callback is set" in text
    assert "systemlink_test_monitor" in text


def test_the_component_refuses_the_filesystem_driver(tmp_path, monkeypatch):
    text = _refusal(lambda: load_component(
        tmp_path, monkeypatch,
        extra_attrs={"source_config": {
            "type": "sql_database", "drivername": "filesystem",
            "database": "main", "schema": "main",
            "destination": {"bucket_url": (tmp_path / "bkt").as_posix()},
        }},
        pipelines={"p": _pipe(query_callback=REF + "two_arg")},
    ))
    assert "pipeline 'p'" in text and "query_callback is set" in text


def test_the_non_sql_refusal_is_the_callback_for_refusal():
    with pytest.raises(ValueError) as err:
        _cb(REF + "two_arg", builds_sql_query=False, source_description="type 'x'")
    assert "pipeline 'recent'" in str(err.value)
    assert "query_callback is set" in str(err.value)
    assert "type 'x'" in str(err.value)


def test_the_dev_loader_honours_the_reference(tmp_path):
    from dag_tools.dlt_dev.loader import build_runnables_from_defs

    db = tmp_path / "s.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE widgets (id INTEGER PRIMARY KEY, tag TEXT)")
    conn.executemany("INSERT INTO widgets VALUES (?, ?)",
                     [(1, "a"), (2, "b"), (3, "a"), (4, "a")])
    conn.commit()
    conn.close()
    wh = tmp_path / "d.duckdb"
    defs = tmp_path / "defs.yaml"
    defs.write_text(
        "\n".join([
            "type: x",
            "attributes:",
            "  source_config:",
            "    type: sql_database",
            "    drivername: sqlite",
            f"    credentials: sqlite:///{db.as_posix()}",
            "    database: main",
            "    schema: main",
            "  dest_config:",
            "    type: duckdb",
            "    drivername: duckdb",
            f"    credentials: {(tmp_path / 'w.duckdb').as_posix()}",
            "    database: warehouse",
            "    schema: raw",
            "  pipelines:",
            "    p:",
            "      dest_schema: raw",
            "      sources: [widgets]",
            "      row_filters:",
            "        widgets:",
            "          - {column: tag, op: '=', value: a}",
            f"      query_callback: '{REF}two_arg'",
            "",
        ]),
        encoding="utf-8",
    )
    runnable = build_runnables_from_defs(str(defs), destination=f"duckdb:///{wh.as_posix()}")[0]
    runnable.run()
    con = duckdb.connect(str(wh), read_only=True)
    try:
        ids = sorted(r[0] for r in con.execute("SELECT id FROM raw.widgets").fetchall())
    finally:
        con.close()
    # tag = 'a' leaves 1, 3, 4; the callback's id > 1 leaves 3, 4.
    assert ids == [3, 4]
    assert ("two", "widgets") in cbs.CALLS


def test_the_dev_loader_refuses_a_bad_reference(tmp_path):
    from dag_tools.dlt_dev import DefsError
    from dag_tools.dlt_dev.loader import build_runnables_from_defs

    defs = tmp_path / "defs.yaml"
    defs.write_text(
        "\n".join([
            "type: x",
            "attributes:",
            "  source_config: {type: sql_database, drivername: sqlite,"
            " credentials: 'sqlite:///x.db', database: main, schema: main}",
            "  dest_config: {type: duckdb, drivername: duckdb,"
            " credentials: w.duckdb, database: warehouse, schema: raw}",
            "  pipelines:",
            "    p:",
            "      sources: [widgets]",
            "      query_callback: 'nocolon'",
            "",
        ]),
        encoding="utf-8",
    )
    with pytest.raises((ValueError, DefsError), match="pipeline 'p'"):
        build_runnables_from_defs(str(defs))
