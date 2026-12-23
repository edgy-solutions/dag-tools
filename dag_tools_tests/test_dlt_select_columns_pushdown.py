"""``select_columns`` narrows the source SELECT, not only the loaded rows.

The statement a source receives is captured with a SQLAlchemy engine event,
so what is asserted is what was sent, not what was logged. The loaded table
is compared with the one the post-extraction map alone produces.
"""
import sqlite3

import pytest

pytest.importorskip("dlt")
pytest.importorskip("duckdb")

import dlt
import duckdb
from dlt.sources.credentials import ConnectionStringCredentials
from sqlalchemy import event
from sqlalchemy.engine import Engine

from dag_tools.asset_wrappers import dlt_assets_parsing as parsing
from dag_tools.asset_wrappers.dlt_assets_factory import DltAssetGroupConfig
from dag_tools.asset_wrappers.dlt_assets_parsing import build_dlt_runnables


@pytest.fixture(autouse=True)
def _own_pipeline_state(tmp_path, monkeypatch):
    """Pipeline state lives in the test's folder, so no run reads another's."""
    # The active run context fixes its data folder at import, so DLT_DATA_DIR
    # set now would not move it; dlt asks the context for the pipelines folder.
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


@pytest.fixture
def statements():
    seen = []

    def grab(conn, cursor, statement, parameters, context, executemany):
        seen.append(statement)

    event.listen(Engine, "before_cursor_execute", grab)
    yield seen
    event.remove(Engine, "before_cursor_execute", grab)


def _make_source(path, rows=None):
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, note TEXT, "
        "changed_on TEXT, qty INTEGER)"
    )
    conn.executemany(
        "INSERT INTO items VALUES (?,?,?,?,?)",
        rows or [
            (1, "a", "n1", "2026-01-01", 10),
            (2, "b", "n2", "2026-01-02", 20),
            (3, "c", "n3", "2026-01-03", 30),
        ],
    )
    conn.commit()
    conn.close()


@pytest.fixture
def source_db(tmp_path):
    path = tmp_path / "source.db"
    _make_source(path)
    return path


def _run(source_db, tmp_path, name, **config_kw):
    source_config = {
        "type": "sql_database",
        "drivername": "sqlite",
        "credentials": f"sqlite:///{source_db}",
        "database": "main",
        "schema": "main",
    }
    dest_config = {
        "type": "duckdb",
        "drivername": "duckdb",
        "credentials": str(tmp_path / f"{name}.duckdb"),
        "database": "warehouse",
        "schema": "raw",
    }
    warehouse = tmp_path / f"{name}.duckdb"
    config = DltAssetGroupConfig(name=name, dest_schema="raw", **config_kw)
    runnable = build_dlt_runnables(
        ["items"], source_config, dest_config, config,
        destination_override=dlt.destinations.duckdb(str(warehouse)),
    )[0]
    runnable.run()
    return warehouse


def _table(warehouse):
    con = duckdb.connect(str(warehouse), read_only=True)
    try:
        cols = [r[0] for r in con.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='raw' AND table_name='items' "
            "AND column_name NOT LIKE '\\_dlt\\_%' ESCAPE '\\' ORDER BY ordinal_position"
        ).fetchall()]
        rows = con.execute(
            f"SELECT {', '.join(cols)} FROM raw.items ORDER BY 1"
        ).fetchall()
    finally:
        con.close()
    return cols, rows


def _item_selects(statements):
    return [s for s in statements if s.lstrip().upper().startswith("SELECT") and "items" in s
            and "sqlite_master" not in s and "PRAGMA" not in s.upper()]


def _select_list(statement):
    head = statement.split("FROM", 1)[0]
    return {c.strip().split(".")[-1].strip('"') for c in head[len("SELECT"):].split(",")}


REPLACE = {"write_disposition": "replace"}


def test_the_source_select_names_only_the_pushed_columns(source_db, tmp_path, statements):
    _run(source_db, tmp_path, "p1", select_columns={"items": ["name"]},
         hints={"items": {"primary_key": "id"}}, pipeline_kwargs=REPLACE)
    selects = _item_selects(statements)
    assert selects
    for s in selects:
        assert _select_list(s) == {"name"}, s


def test_loaded_table_matches_the_map_only_result(source_db, tmp_path, monkeypatch):
    kw = dict(select_columns={"items": ["name", "qty"]},
              hints={"items": {"primary_key": "id"}}, pipeline_kwargs=REPLACE)
    pushed = _table(_run(source_db, tmp_path, "pushed", **kw))
    monkeypatch.setattr(
        parsing, "_make_select_pushdown_adapter", lambda config, existing: existing
    )
    mapped = _table(_run(source_db, tmp_path, "mapped", **kw))
    assert pushed == mapped
    assert pushed[0] == ["name", "qty"] or set(pushed[0]) >= {"name", "qty"}


def _map_only(monkeypatch):
    """Leave the narrowing out for the calls made inside the context."""
    ctx = monkeypatch.context()
    return _MapOnly(ctx)


class _MapOnly:
    def __init__(self, ctx):
        self.ctx = ctx

    def __enter__(self):
        patch = self.ctx.__enter__()
        patch.setattr(parsing, "_make_select_pushdown_adapter", lambda config, inner: inner)

    def __exit__(self, *exc):
        return self.ctx.__exit__(*exc)


_CURSOR_KW = dict(
    select_columns={"items": ["name"]},
    hints={"items": {
        "primary_key": "id",
        "incremental": {"cursor_path": "changed_on", "initial_value": "2026-01-01"},
    }},
    pipeline_kwargs={"write_disposition": "merge"},
)


def _first_error(source_db, tmp_path, name):
    with pytest.raises(Exception) as exc:
        _run(source_db, tmp_path, name, **_CURSOR_KW)
    return str(exc.value) + repr(exc.value.__cause__) + repr(exc.value.__context__)


def test_cursor_outside_select_columns_fails_as_it_does_today(source_db, tmp_path, monkeypatch):
    """Existing limit, unchanged: the map removes the cursor before the incremental step."""
    with _map_only(monkeypatch):
        control = _first_error(source_db, tmp_path, "inc_ctl")
    pushed = _first_error(source_db, tmp_path, "inc_push")
    assert "IncrementalCursorPathMissing" in control
    assert "IncrementalCursorPathMissing" in pushed


def _merge_twice(source_db, tmp_path, name):
    kw = dict(select_columns={"items": ["name"]},
              hints={"items": {"primary_key": "id"}},
              pipeline_kwargs={"write_disposition": "merge"})
    wh = _run(source_db, tmp_path, name, **kw)
    first = _table(wh)
    conn = sqlite3.connect(source_db)
    conn.execute("UPDATE items SET name='z' WHERE id=2")
    conn.commit()
    conn.close()
    _run(source_db, tmp_path, name, **kw)
    cols, rows = _table(wh)
    return first, (cols, sorted(map(tuple, rows), key=repr))


def test_key_outside_select_columns_loads_as_it_does_today(tmp_path, monkeypatch):
    """Existing limit, unchanged: no dedup when the key is not selected."""
    (tmp_path / "a").mkdir()
    _make_source(tmp_path / "a" / "s.db")
    with _map_only(monkeypatch):
        control = _merge_twice(tmp_path / "a" / "s.db", tmp_path / "a", "mrg_ctl")
    (tmp_path / "b").mkdir()
    _make_source(tmp_path / "b" / "s.db")
    pushed = _merge_twice(tmp_path / "b" / "s.db", tmp_path / "b", "mrg_push")
    assert pushed == control
    # The exact rows, as read from an unmodified master: every key is null
    # (the map removed it) so the rows collapse on the first load and the
    # second run adds a duplicate. Pushdown must not change either figure.
    cols = ["id", "name", "note", "changed_on", "qty"]
    row = (None, "a", None, None, None)
    assert pushed[0] == (cols, [row])
    assert pushed[1] == (cols, [row, row])


def test_without_select_columns_the_query_reads_every_column(source_db, tmp_path, statements):
    _run(source_db, tmp_path, "ctl", hints={"items": {"primary_key": "id"}},
         pipeline_kwargs=REPLACE)
    for s in _item_selects(statements):
        assert _select_list(s) == {"id", "name", "note", "changed_on", "qty"}, s


def test_unknown_select_column_is_ignored_as_before(source_db, tmp_path):
    kw = dict(select_columns={"items": ["name", "nope"]},
              hints={"items": {"primary_key": "id"}}, pipeline_kwargs=REPLACE)
    cols, rows = _table(_run(source_db, tmp_path, "unk", **kw))
    assert "nope" not in cols and "name" in cols and len(rows) == 3


def _build(source_db, qcb, config, **kw):
    return parsing.build_dlt_source(
        {"creds": ConnectionStringCredentials(f"sqlite:///{source_db}"), "tables": ["items"], "source_config": {}},
        "main", "main", qcb, config, "duckdb", **kw,
    )


@pytest.mark.parametrize("defer", [True, False])
def test_a_query_callback_runs_after_the_narrowing(source_db, tmp_path, statements, defer):
    """A filter on a column that is not selected needs no SELECT-list entry."""
    seen = []

    def qcb(query, table, incremental, engine):
        seen.append({c.name for c in table.c})
        return query.where(table.c.qty > 10)

    config = DltAssetGroupConfig(
        name="qc", dest_schema="raw", select_columns={"items": ["name"]},
        hints={"items": {"primary_key": "id"}}, pipeline_kwargs=REPLACE,
    )
    source = _build(source_db, qcb, config, defer_table_reflect=defer)
    pipe = dlt.pipeline(
        f"qc{int(defer)}", destination=dlt.destinations.duckdb(str(tmp_path / "qc.duckdb")),
        dataset_name="raw",
    )
    pipe.run(source)
    assert seen and seen[0] == {"id", "name", "note", "changed_on", "qty"}
    selects = _item_selects(statements)
    assert selects
    for s in selects:
        assert _select_list(s) == {"name"}, s
        assert "qty" in s.split("WHERE", 1)[1]


def test_the_two_argument_callback_form_is_composed(source_db, tmp_path):
    calls = []

    def qcb(query, table):
        calls.append(table.name)
        return query

    config = DltAssetGroupConfig(
        name="qc2", dest_schema="raw", select_columns={"items": ["name"]},
        pipeline_kwargs=REPLACE,
    )
    source = _build(source_db, qcb, config)
    dlt.pipeline("qc2", destination=dlt.destinations.duckdb(str(tmp_path / "q2.duckdb")),
                 dataset_name="raw").run(source)
    assert calls == ["items"]


def _three_parameters(calls):
    def qcb(query, table, incremental=None):
        calls.append(table.name)
        return query
    return qcb


def _keywords(calls):
    def qcb(query, table, **kw):
        calls.append(table.name)
        return query
    return qcb


@pytest.mark.parametrize("make", [_three_parameters, _keywords], ids=["incremental=None", "**kw"])
def test_a_callback_dlt_would_call_with_two_arguments_is_called_with_two(source_db, tmp_path, statements, make):
    """dlt calls with four, then with two when the call itself is refused; so does the adapter."""
    calls: list = []
    config = DltAssetGroupConfig(
        name="qc3", dest_schema="raw", select_columns={"items": ["name"]},
        pipeline_kwargs=REPLACE,
    )
    source = _build(source_db, make(calls), config)
    dlt.pipeline("qc3", destination=dlt.destinations.duckdb(str(tmp_path / "q3.duckdb")),
                 dataset_name="raw").run(source)
    assert calls == ["items"]
    selects = _item_selects(statements)
    assert selects
    for s in selects:
        assert _select_list(s) == {"name"}, s


def test_a_type_error_raised_inside_the_callback_is_not_retried(source_db, tmp_path):
    calls = []

    def qcb(query, table, incremental=None, engine=None):
        # Accepts two arguments too, so a retry would run the body a second time.
        calls.append(table.name)
        raise TypeError("the callback's own failure")

    config = DltAssetGroupConfig(
        name="qc4", dest_schema="raw", select_columns={"items": ["name"]},
        pipeline_kwargs=REPLACE,
    )
    source = _build(source_db, qcb, config)
    pipe = dlt.pipeline("qc4", destination=dlt.destinations.duckdb(str(tmp_path / "q4.duckdb")),
                        dataset_name="raw")
    with pytest.raises(Exception) as error:
        pipe.run(source)
    chain, text = error.value, ""
    while chain is not None:
        text += str(chain)
        chain = chain.__cause__ or chain.__context__
    assert "the callback's own failure" in text
    assert calls == ["items"]


def test_a_selection_naming_only_unknown_columns_leaves_the_query_whole(source_db, tmp_path, statements):
    config = DltAssetGroupConfig(
        name="qc5", dest_schema="raw", select_columns={"items": ["nope"]},
        pipeline_kwargs=REPLACE,
    )
    source = _build(source_db, None, config)
    dlt.pipeline("qc5", destination=dlt.destinations.duckdb(str(tmp_path / "q5.duckdb")),
                 dataset_name="raw").extract(source)
    selects = _item_selects(statements)
    assert selects
    for s in selects:
        assert _select_list(s) == {"id", "name", "note", "changed_on", "qty"}, s


@pytest.mark.parametrize("defer", [True, False])
def test_deferred_and_eager_reflection_both_narrow(source_db, tmp_path, statements, defer):
    config = DltAssetGroupConfig(
        name="df", dest_schema="raw", select_columns={"items": ["name"]},
        pipeline_kwargs=REPLACE,
    )
    source = _build(source_db, None, config, defer_table_reflect=defer)
    dlt.pipeline(f"df{int(defer)}", destination=dlt.destinations.duckdb(str(tmp_path / "d.duckdb")),
                 dataset_name="raw").run(source)
    selects = _item_selects(statements)
    assert selects and all(_select_list(s) == {"name"} for s in selects)


def test_a_non_sql_kind_keeps_only_the_map(tmp_path, monkeypatch):
    from dag_tools.asset_wrappers.dlt_assets_factory import _LocalFilesystemCredentials

    def boom(config, inner):
        raise AssertionError("pushdown must not be built for a non-SQL kind")

    def fake_filesystem(**kw):
        return dlt.resource(
            [{"id": 1, "name": "a", "note": "x"}, {"id": 2, "name": "b", "note": "y"}],
            name="files",
        )

    @dlt.transformer
    def passthrough(item):
        yield item

    monkeypatch.setattr(parsing, "_make_select_pushdown_adapter", boom)
    monkeypatch.setattr(parsing, "filesystem", fake_filesystem)
    monkeypatch.setattr(parsing, "read_parquet", lambda: passthrough)
    config = DltAssetGroupConfig(
        name="fs", dest_schema="raw", select_columns={"items": ["name"]},
    )
    source = parsing.build_dlt_source(
        {"creds": _LocalFilesystemCredentials(),
         "tables": ["items"],
         "source_config": {"destination": {"bucket_url": (tmp_path / "lake").as_uri()}}},
        "main", "main", None, config, "duckdb",
    )
    rows = list(source.resources["items"])
    assert rows and all(set(r) == {"name"} for r in rows)


def test_pushdown_and_a_lookback_window_both_apply_to_one_table(tmp_path):
    """Both callbacks reach ``sql_database``: the SELECT is narrowed and the look-back widens its bound.

    ``select_columns`` passes a query adapter and ``lookback_days`` a table
    adapter (#230); a regression in their wiring would drop one of them.
    The disposition is set to merge explicitly, so the second run's read is
    driven by the stored cursor less one day.
    """
    from dag_tools.asset_wrappers.dlt_assets_factory import (
        TableSpec,
        build_incremental_settings,
        build_table_hints,
    )

    path = tmp_path / "dated.db"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, note TEXT, d DATE, qty INTEGER)")
    conn.executemany(
        "INSERT INTO items VALUES (?,?,?,?)",
        [(1, "n1", "2024-05-01", 10), (2, "n2", "2024-05-02", 20), (3, "n3", "2024-05-03", 30)],
    )
    conn.commit()
    conn.close()

    specs = {"items": TableSpec(primary_key="id", cursor="d", lookback_days=1)}
    hints = build_table_hints(specs, {})
    config_kw = dict(
        select_columns={"items": ["id", "d", "qty"]},
        hints=hints,
        incremental_settings=build_incremental_settings(specs, hints, "merge"),
        pipeline_kwargs={"write_disposition": "merge"},
    )
    warehouse = _run(path, tmp_path, "both", **config_kw)

    seen: list = []

    def grab(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("SELECT") and "items" in statement \
                and "sqlite_master" not in statement:
            seen.append((statement, parameters))

    event.listen(Engine, "before_cursor_execute", grab)
    try:
        _run(path, tmp_path, "both", **config_kw)
    finally:
        event.remove(Engine, "before_cursor_execute", grab)

    assert seen
    for statement, parameters in seen:
        assert _select_list(statement) == {"id", "d", "qty"}
        # The stored cursor is 2024-05-03; one day of look-back reads from May 2.
        assert "WHERE" in statement.upper()
        assert [str(p) for p in parameters] == ["2024-05-02"]
    con = duckdb.connect(str(warehouse), read_only=True)
    try:
        count = con.execute("SELECT count(*) FROM raw.items").fetchone()[0]
        note = con.execute("SELECT count(note) FROM raw.items").fetchone()[0]
    finally:
        con.close()
    assert count == 3
    assert note == 0
