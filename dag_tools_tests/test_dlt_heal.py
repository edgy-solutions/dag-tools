"""Healing a missing or emptied destination table, end to end on duckdb.

The component is loaded from real YAML, so the ``heal`` pop is exercised on the
way in. Source is sqlite, destination is duckdb; all names are invented.
"""
import logging
import sqlite3

import dagster as dg
import duckdb
import pytest

pytest.importorskip("dlt")
pytest.importorskip("dagster_dlt")

from dag_tools.asset_wrappers import dlt_assets_parsing, dlt_heal_run
from dag_tools_tests._dlt_component_helpers import load_component

CURSORS = {
    "widgets": {"primary_key": "id", "cursor": "id"},
    "gadgets": {"primary_key": "id", "cursor": "id"},
}


class Env:
    def __init__(self, tmp_path, monkeypatch, disposition="merge", **pipeline):
        import dlt

        monkeypatch.setenv("DLT_DATA_DIR", (tmp_path / "dlt_home").as_posix())
        self.tmp_path = tmp_path
        dest = dlt.destinations.duckdb((tmp_path / "w.duckdb").as_posix())
        monkeypatch.setattr(dlt_assets_parsing, "get_destination", lambda *a, **k: dest)
        monkeypatch.chdir(tmp_path)
        spec = {
            "name": "healme", "dest_schema": "raw", "sources": ["widgets", "gadgets"],
            "table_config": CURSORS,
            "pipeline_kwargs": {"write_disposition": disposition}, **pipeline,
        }
        self.defs = load_component(
            tmp_path, monkeypatch, pipelines={"p": spec}, tables=("widgets", "gadgets"),
        )
        self.source_write("INSERT INTO widgets VALUES (2, 'b')")
        self.source_write("INSERT INTO gadgets VALUES (2, 'b')")

    def settle(self):
        """Two runs, so the schema and stored state are settled before a table is tampered with."""
        assert self.run().success
        assert self.run().success

    def source_write(self, sql):
        con = sqlite3.connect(self.tmp_path / "source.db")
        con.execute(sql)
        con.commit()
        con.close()

    def run(self):
        return dg.materialize(
            list(self.defs.assets), resources=self.defs.resources, raise_on_error=False
        )

    def sql(self, sql):
        con = duckdb.connect((self.tmp_path / "w.duckdb").as_posix())
        try:
            return con.execute(sql).fetchall()
        finally:
            con.close()

    def ids(self, table):
        return sorted(r[0] for r in self.sql(f"select id from raw.{table}"))

    def tables(self):
        return {r[0] for r in self.sql("select table_name from information_schema.tables where table_schema='raw'")}


@pytest.fixture
def spies(monkeypatch):
    calls = {"existing": 0, "empty": 0, "drop": []}
    for name, key in (("existing_tables", "existing"), ("empty_tables", "empty")):
        real = getattr(dlt_heal_run, name)

        def wrapper(*a, _real=real, _key=key, **k):
            calls[_key] += 1
            return _real(*a, **k)

        monkeypatch.setattr(dlt_heal_run, name, wrapper)
    real_drop = dlt_heal_run.pipeline_drop

    def drop(pipeline, resources=(), **k):
        calls["drop"].append(list(resources))
        return real_drop(pipeline, resources=resources, **k)

    monkeypatch.setattr(dlt_heal_run, "pipeline_drop", drop)
    return calls


def _healed(result):
    out = {}
    for event in result.get_asset_materialization_events():
        meta = event.materialization.metadata.get("healed")
        if meta is not None:
            out.update(meta.value)
    return out


def test_no_heal_block_queries_nothing_and_a_dropped_table_still_fails(tmp_path, monkeypatch, spies):
    env = Env(tmp_path, monkeypatch, disposition="replace")
    env.settle()
    env.sql("drop table raw.widgets")
    env.source_write("INSERT INTO widgets VALUES (3, 'c')")
    result = env.run()
    assert not result.success
    assert spies["existing"] == 0 and spies["empty"] == 0 and spies["drop"] == []


def test_control_a_dropped_table_fails_without_healing(tmp_path, monkeypatch):
    """With both switches false the run fails exactly as with no block, so the healing tests below cannot pass vacuously."""
    env = Env(
        tmp_path, monkeypatch, disposition="replace",
        heal={"missing_tables": False, "empty_tables": False},
    )
    env.settle()
    env.sql("drop table raw.widgets")
    env.source_write("INSERT INTO widgets VALUES (3, 'c')")
    assert not env.run().success
    assert "widgets" not in env.tables()


def test_a_first_run_has_nothing_to_heal(tmp_path, monkeypatch, spies):
    env = Env(tmp_path, monkeypatch, heal={"missing_tables": True, "empty_tables": True})
    result = env.run()
    assert result.success
    assert spies["drop"] == [] and _healed(result) == {}
    assert env.ids("widgets") == [1, 2]


def test_a_dropped_table_is_recreated_and_reloaded_in_full(tmp_path, monkeypatch, spies):
    env = Env(tmp_path, monkeypatch, heal={"missing_tables": True})
    env.settle()
    env.sql("drop table raw.widgets")
    env.source_write("INSERT INTO widgets VALUES (3, 'c')")
    result = env.run()
    assert result.success
    assert env.ids("widgets") == [1, 2, 3]
    assert spies["drop"] == [["widgets"]]
    assert _healed(result) == {"widgets": "missing"}


def test_a_dropped_table_that_fails_a_plain_run_is_healed(tmp_path, monkeypatch, spies):
    """The same drop as the control above, with `missing_tables` on: the run that failed now succeeds."""
    env = Env(tmp_path, monkeypatch, disposition="replace", heal={"missing_tables": True})
    env.settle()
    env.sql("drop table raw.widgets")
    env.source_write("INSERT INTO widgets VALUES (3, 'c')")
    result = env.run()
    assert result.success
    assert env.ids("widgets") == [1, 2, 3]
    assert _healed(result) == {"widgets": "missing"}


def test_a_truncated_table_is_left_alone_with_missing_tables_alone(tmp_path, monkeypatch, spies):
    env = Env(tmp_path, monkeypatch, heal={"missing_tables": True})
    env.settle()
    env.sql("delete from raw.widgets")
    env.source_write("INSERT INTO widgets VALUES (3, 'c')")
    result = env.run()
    assert result.success
    assert spies["drop"] == [] and _healed(result) == {}
    assert env.ids("widgets") == [3]  # the cursor carried on: history stays lost, as before


def test_a_truncated_table_is_healed_with_empty_tables(tmp_path, monkeypatch, spies):
    env = Env(tmp_path, monkeypatch, heal={"empty_tables": True})
    env.settle()
    env.sql("delete from raw.widgets")
    env.source_write("INSERT INTO widgets VALUES (3, 'c')")
    result = env.run()
    assert result.success
    assert env.ids("widgets") == [1, 2, 3]
    assert spies["drop"] == [["widgets"]]
    assert _healed(result) == {"widgets": "empty"}


def test_a_failing_check_heals_nothing_and_warns(tmp_path, monkeypatch, caplog, spies):
    env = Env(tmp_path, monkeypatch, heal={"missing_tables": True, "empty_tables": True})
    env.settle()
    env.sql("delete from raw.widgets")
    env.source_write("INSERT INTO widgets VALUES (3, 'c')")

    def boom(*a, **k):
        raise ConnectionError("destination unreachable")

    monkeypatch.setattr(dlt_heal_run, "existing_tables", boom)
    with caplog.at_level(logging.WARNING):
        result = env.run()
    assert result.success
    assert spies["drop"] == []
    assert env.ids("widgets") == [3]
    assert "could not check the destination tables" in caplog.text


def test_only_the_affected_resources_state_is_wiped(tmp_path, monkeypatch, spies):
    env = Env(tmp_path, monkeypatch, heal={"missing_tables": True})
    env.settle()
    env.sql("drop table raw.widgets")
    env.sql("delete from raw.gadgets where id = 1")
    assert env.run().success
    assert env.ids("widgets") == [1, 2]
    # gadgets kept its cursor, so row 1 was not reloaded; a wiped cursor would have restored it
    assert env.ids("gadgets") == [2]
    assert spies["drop"] == [["widgets"]]


def test_a_misspelt_switch_in_the_block_fails_the_load(tmp_path, monkeypatch):
    import traceback

    with pytest.raises(Exception) as failure:
        Env(tmp_path, monkeypatch, heal={"missing_table": True})
    assert "missing_table" in "".join(traceback.format_exception(failure.value))


def test_the_dev_loader_carries_the_block_to_the_runnable(tmp_path, monkeypatch):
    pytest.importorskip("yaml")
    from dag_tools.dlt_dev import build_runnables_from_defs

    monkeypatch.setenv("DLT_DATA_DIR", (tmp_path / "dlt_home").as_posix())
    db = tmp_path / "source.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE widgets (id INTEGER PRIMARY KEY, name TEXT)")
    con.commit()
    con.close()
    path = tmp_path / "defs.yaml"
    path.write_text(
        "type: dag_tools.DltPipelineComponent\n"
        "attributes:\n"
        "  source_config:\n"
        f"    drivername: sqlite\n    credentials: sqlite:///{db.as_posix()}\n"
        "    database: main\n    schema: main\n"
        "  dest_config:\n"
        f"    drivername: duckdb\n    credentials: {(tmp_path / 'w.duckdb').as_posix()}\n"
        "    database: warehouse\n    schema: raw\n"
        "  pipelines:\n"
        "    one:\n"
        "      sources: [widgets]\n"
        "      heal:\n        missing_tables: true\n",
        encoding="utf-8",
    )
    runnables = build_runnables_from_defs(str(path), pipeline="one")
    heal = runnables[0].config.heal
    assert (heal.missing_tables, heal.empty_tables) == (True, False)


def test_healing_keeps_the_other_fields_of_a_materialization():
    from dagster import DataVersion, MaterializeResult

    event = MaterializeResult(
        asset_key=dg.AssetKey("widgets"), metadata={"rows": 3},
        data_version=DataVersion("v1"), tags={"k": "v"},
    )
    (out,) = dlt_assets_parsing._with_healed(iter([event]), {"widgets": "missing"})
    assert out.data_version == DataVersion("v1") and out.tags == {"k": "v"}
    assert out.asset_key == event.asset_key
    assert set(out.metadata) == {"rows", "healed"}
