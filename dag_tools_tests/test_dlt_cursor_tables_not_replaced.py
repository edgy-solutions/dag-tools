"""A SQL table with a cursor keeps its disposition and its stored cursor.

Synthetic data: a SQLite source, a DuckDB destination. The tests drive the real entry
points (``build_dlt_runnables`` and the asset path), because a harness built over a
plain ``sql_database`` skips the loop in ``build_dlt_source`` that switches a table
that appends and has no cursor to ``replace``. That loop once switched every cursor
table too, which reset the stored cursor and read the whole table on every run.
The statement the source receives is captured with a SQLAlchemy engine event, so what
is asserted is what was sent.
"""
from __future__ import annotations

import sqlite3
from typing import Any, Dict, List, Optional

import pytest

pytest.importorskip("dlt")
pytest.importorskip("dagster_dlt")
pytest.importorskip("duckdb")

import dagster as dg
import dlt
import duckdb
from sqlalchemy import event
from sqlalchemy.engine import Engine

from dag_tools.asset_wrappers import dlt_assets_parsing as parsing
from dag_tools.asset_wrappers.dlt_assets_factory import (
    DltAssetGroupConfig,
    TableSpec,
    build_incremental_settings,
    build_table_hints,
)
from dag_tools.asset_wrappers.dlt_assets_parsing import _has_cursor, build_dlt_runnables

ROWS = [(1, "a", "2024-05-01"), (2, "b", "2024-05-02"), (3, "c", "2024-05-03")]


@pytest.fixture(autouse=True)
def _duckdb_destination(tmp_path, monkeypatch):
    """Runs land in a local DuckDB file; dlt's state stays under tmp_path."""
    from dlt.common.runtime import run_context

    context = run_context.active()
    original = context.get_data_entity
    home = tmp_path / "dlt_home"

    def get_data_entity(entity):
        if entity == "pipelines":
            return (home / "pipelines").as_posix()
        return original(entity)

    monkeypatch.setattr(context, "get_data_entity", get_data_entity)
    monkeypatch.setenv("DLT_DATA_DIR", home.as_posix())
    dest = dlt.destinations.duckdb((tmp_path / "w.duckdb").as_posix())
    monkeypatch.setattr(parsing, "get_destination", lambda *a, **k: dest)


@pytest.fixture
def selects():
    seen: List[Any] = []

    def grab(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("SELECT") and "items" in statement \
                and "sqlite_master" not in statement:
            seen.append((statement, parameters))

    event.listen(Engine, "before_cursor_execute", grab)
    yield seen
    event.remove(Engine, "before_cursor_execute", grab)


def _source_db(tmp_path):
    path = tmp_path / "source.db"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, note TEXT, d DATE)")
    conn.executemany("INSERT INTO items VALUES (?,?,?)", ROWS)
    conn.commit()
    conn.close()
    return path


def _add_row(path):
    conn = sqlite3.connect(path)
    conn.execute("INSERT INTO items VALUES (4, 'd', '2024-05-04')")
    conn.commit()
    conn.close()


def _configs(tmp_path, path):
    return (
        {"type": "sql_database", "drivername": "sqlite", "credentials": f"sqlite:///{path}",
         "database": "main", "schema": "main"},
        {"type": "duckdb", "drivername": "duckdb", "credentials": (tmp_path / "w.duckdb").as_posix(),
         "database": "warehouse", "schema": "raw"},
    )


def _group(specs: Dict[str, TableSpec], explicit: Optional[Dict[str, Any]] = None) -> DltAssetGroupConfig:
    """The config the component builds for YAML with no pipeline write_disposition."""
    hints = build_table_hints(specs, explicit or {})
    return DltAssetGroupConfig(
        name="cursors", dest_schema="raw", hints=hints, pipeline_kwargs={},
        incremental_settings=build_incremental_settings(specs, hints, None),
    )


def _run_local(tmp_path, path, config):
    source_config, dest_config = _configs(tmp_path, path)
    runnable = build_dlt_runnables(
        ["items"], source_config, dest_config, config,
        destination_override=dlt.destinations.duckdb((tmp_path / "w.duckdb").as_posix()),
    )[0]
    runnable.run()
    return runnable


def _run_assets(tmp_path, path, config):
    from dagster_dlt import DagsterDltResource

    source_config, dest_config = _configs(tmp_path, path)
    assets = parsing.create_dlt_assets(["items"], source_config, dest_config, config)
    result = dg.materialize(
        [a for a in assets if isinstance(a, dg.AssetsDefinition)],
        resources={"dlt": DagsterDltResource()}, raise_on_error=False,
    )
    assert result.success


def _ids(tmp_path) -> List[int]:
    con = duckdb.connect((tmp_path / "w.duckdb").as_posix(), read_only=True)
    try:
        return sorted(r[0] for r in con.execute("SELECT id FROM raw.items").fetchall())
    finally:
        con.close()


def _bound(parameters) -> List[str]:
    values = parameters.values() if isinstance(parameters, dict) else parameters
    return [str(p) for p in values]


def _second_run_select(selects, first_count):
    later = selects[first_count:]
    assert later
    return later[-1]


def _two_runs(tmp_path, run, config, selects):
    path = _source_db(tmp_path)
    run(tmp_path, path, config)
    first = len(selects)
    _add_row(path)
    run(tmp_path, path, config)
    return _second_run_select(selects, first)


def test_a_cursor_table_with_the_default_disposition_reads_from_the_stored_cursor(tmp_path, selects):
    config = _group({"items": TableSpec(primary_key="id", cursor="d")})
    path = _source_db(tmp_path)
    runnable = _run_local(tmp_path, path, config)
    assert runnable.source.resources["items"].write_disposition == "append"
    first = len(selects)
    _add_row(path)
    _run_local(tmp_path, path, config)
    statement, parameters = _second_run_select(selects, first)
    assert "WHERE" in statement.upper()
    assert _bound(parameters) == ["2024-05-03"]
    assert _ids(tmp_path) == [1, 2, 3, 4]


def test_a_window_table_deletes_from_the_window_start_and_reloads_through_the_real_path(tmp_path, selects):
    config = _group({"items": TableSpec(primary_key="id", cursor="d", load="window", lookback_days=1)})
    statement, parameters = _two_runs(tmp_path, _run_local, config, selects)
    assert "WHERE" in statement.upper()
    assert _bound(parameters) == ["2024-05-02"]
    assert _ids(tmp_path) == [1, 2, 3, 4]


def test_a_cursor_table_with_the_default_disposition_reads_from_the_stored_cursor_on_the_asset_path(tmp_path, selects):
    config = _group({"items": TableSpec(primary_key="id", cursor="d")})
    statement, parameters = _two_runs(tmp_path, _run_assets, config, selects)
    assert "WHERE" in statement.upper()
    assert _bound(parameters) == ["2024-05-03"]
    assert _ids(tmp_path) == [1, 2, 3, 4]


def test_a_key_with_no_cursor_is_still_replaced_not_appended_twice(tmp_path, selects):
    config = _group({"items": TableSpec(primary_key="id")})
    _two_runs(tmp_path, _run_local, config, selects)
    assert _ids(tmp_path) == [1, 2, 3, 4]


def test_a_table_with_no_table_config_and_no_hints_is_still_replaced(tmp_path, selects):
    config = DltAssetGroupConfig(name="cursors", dest_schema="raw", pipeline_kwargs={})
    _two_runs(tmp_path, _run_local, config, selects)
    assert _ids(tmp_path) == [1, 2, 3, 4]


def test_an_explicit_merge_with_a_cursor_is_untouched(tmp_path, selects):
    config = _group(
        {"items": TableSpec(primary_key="id", cursor="d")},
        {"items": {"write_disposition": "merge"}},
    )
    path = _source_db(tmp_path)
    runnable = _run_local(tmp_path, path, config)
    assert runnable.source.resources["items"].write_disposition == "merge"
    first = len(selects)
    _add_row(path)
    _run_local(tmp_path, path, config)
    statement, parameters = _second_run_select(selects, first)
    assert "WHERE" in statement.upper()
    assert _bound(parameters) == ["2024-05-03"]
    assert _ids(tmp_path) == [1, 2, 3, 4]


def test_has_cursor_is_true_only_with_an_incremental_that_names_a_column(tmp_path):
    from dlt.sources.sql_database import sql_database

    @dlt.resource(name="plain")
    def plain():
        yield {"d": 1}

    @dlt.resource(name="cursored")
    def cursored():
        yield {"d": 1}

    db = tmp_path / "items.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, d DATE)")
    conn.commit()
    conn.close()
    table = sql_database(f"sqlite:///{db.as_posix()}", table_names=["items"]).resources["items"]
    bare_table = sql_database(f"sqlite:///{db.as_posix()}", table_names=["items"]).resources["items"]

    table.apply_hints(incremental=dlt.sources.incremental("d"))
    cursored.apply_hints(incremental=dlt.sources.incremental("d"))
    # the SQL table resource takes an incremental argument, so it carries dlt's
    # wrapper; a resource that takes none carries the incremental itself
    assert type(table.incremental).__name__ == "IncrementalResourceWrapper"
    assert type(cursored.incremental).__name__ != "IncrementalResourceWrapper"
    assert _has_cursor(table) is True
    assert _has_cursor(cursored) is True
    assert _has_cursor(bare_table) is False
    assert _has_cursor(plain) is False


# Upgrading from the old loop. A table loaded for months under the old loop was
# replaced on every run: the destination held one copy of the source, and each run
# reset the stored cursor before it extracted. dlt still saved the cursor after the
# extract, so the state those runs left behind holds the newest value. The first run
# after the upgrade reads from that value and does not append the whole table again.

def _insert(path, rows):
    conn = sqlite3.connect(path)
    conn.executemany("INSERT INTO items VALUES (?,?,?)", rows)
    conn.commit()
    conn.close()


def _old_loop_runs(monkeypatch, selects, tmp_path, path, config):
    """Three runs with the loop as it was: every table that appends is replaced."""
    with monkeypatch.context() as old:
        old.setattr(parsing, "_has_cursor", lambda resource: False)
        _run_local(tmp_path, path, config)
        _run_local(tmp_path, path, config)
        _insert(path, [(4, "d", "2024-05-04")])
        before = len(selects)
        runnable = _run_local(tmp_path, path, config)
    assert runnable.source.resources["items"].write_disposition == "replace"
    statement, parameters = _second_run_select(selects, before)
    assert _bound(parameters) == []
    assert _ids(tmp_path) == [1, 2, 3, 4]


def _first_run_after_upgrade(selects, tmp_path, path, config):
    _insert(path, [(5, "e", "2024-05-05")])
    before = len(selects)
    runnable = _run_local(tmp_path, path, config)
    return runnable, _second_run_select(selects, before)


def test_the_first_run_after_upgrading_reads_from_the_cursor_the_old_runs_saved(tmp_path, selects, monkeypatch):
    config = _group({"items": TableSpec(primary_key="id", cursor="d")})
    path = _source_db(tmp_path)
    _old_loop_runs(monkeypatch, selects, tmp_path, path, config)
    runnable, (statement, parameters) = _first_run_after_upgrade(selects, tmp_path, path, config)
    assert runnable.source.resources["items"].write_disposition == "append"
    assert "WHERE" in statement.upper()
    assert _bound(parameters) == ["2024-05-04"]
    assert _ids(tmp_path) == [1, 2, 3, 4, 5]


def test_the_first_run_after_upgrading_on_a_new_worker_reads_the_cursor_from_the_destination(tmp_path, selects, monkeypatch):
    import shutil

    config = _group({"items": TableSpec(primary_key="id", cursor="d")})
    path = _source_db(tmp_path)
    _old_loop_runs(monkeypatch, selects, tmp_path, path, config)
    shutil.rmtree(tmp_path / "dlt_home" / "pipelines")
    runnable, (statement, parameters) = _first_run_after_upgrade(selects, tmp_path, path, config)
    assert runnable.source.resources["items"].write_disposition == "append"
    assert "WHERE" in statement.upper()
    assert _bound(parameters) == ["2024-05-04"]
    assert _ids(tmp_path) == [1, 2, 3, 4, 5]


def test_the_first_run_after_upgrading_a_window_table_reloads_only_the_window(tmp_path, selects, monkeypatch):
    config = _group({"items": TableSpec(primary_key="id", cursor="d", load="window", lookback_days=1)})
    path = _source_db(tmp_path)
    _old_loop_runs(monkeypatch, selects, tmp_path, path, config)
    runnable, (statement, parameters) = _first_run_after_upgrade(selects, tmp_path, path, config)
    assert "WHERE" in statement.upper()
    assert _bound(parameters) == ["2024-05-03"]
    assert _ids(tmp_path) == [1, 2, 3, 4, 5]


def test_control_without_the_stored_cursor_the_first_run_after_upgrading_appends_a_second_copy(tmp_path, selects, monkeypatch):
    """What the changelog tells an operator to avoid: the stored cursor is gone."""
    import shutil

    config = _group({"items": TableSpec(primary_key="id", cursor="d")})
    path = _source_db(tmp_path)
    _old_loop_runs(monkeypatch, selects, tmp_path, path, config)
    shutil.rmtree(tmp_path / "dlt_home" / "pipelines")
    con = duckdb.connect((tmp_path / "w.duckdb").as_posix())
    try:
        con.execute("DROP TABLE raw._dlt_pipeline_state")
    finally:
        con.close()
    runnable, (statement, parameters) = _first_run_after_upgrade(selects, tmp_path, path, config)
    assert _bound(parameters) == []
    assert _ids(tmp_path) == [1, 1, 2, 2, 3, 3, 4, 4, 5]
