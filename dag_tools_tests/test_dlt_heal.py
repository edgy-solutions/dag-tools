"""Healing a missing or emptied destination table, end to end on duckdb.

The component is loaded from real YAML, so the ``heal`` pop is exercised on the
way in. Source is sqlite, destination is duckdb; all names are invented.
"""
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
    def __init__(
        self, tmp_path, monkeypatch, disposition="merge", tables=("widgets", "gadgets"), **pipeline
    ):
        import dlt

        monkeypatch.setenv("DLT_DATA_DIR", (tmp_path / "dlt_home").as_posix())
        self.tmp_path = tmp_path
        dest = dlt.destinations.duckdb((tmp_path / "w.duckdb").as_posix())
        monkeypatch.setattr(dlt_assets_parsing, "get_destination", lambda *a, **k: dest)
        monkeypatch.chdir(tmp_path)
        spec = {
            "name": "healme", "dest_schema": "raw", "sources": list(tables),
            "table_config": CURSORS,
            "pipeline_kwargs": {"write_disposition": disposition}, **pipeline,
        }
        self.defs = load_component(
            tmp_path, monkeypatch, pipelines={"p": spec}, tables=tables,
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

    def state_snapshot(self):
        """The stored per-resource incremental state, read from the pipeline's local files."""
        import json

        out = {}
        for f in sorted((self.tmp_path / "dlt_home").rglob("state.json")):
            sources = json.loads(f.read_text()).get("sources", {})
            out[f.parent.name] = {
                schema: {r: v.get("incremental") for r, v in body.get("resources", {}).items()}
                for schema, body in sources.items()
            }
        return out

    def ids(self, table):
        return sorted(r[0] for r in self.sql(f"select id from raw.{table}"))

    def tables(self):
        return {r[0] for r in self.sql("select table_name from information_schema.tables where table_schema='raw'")}


@pytest.fixture
def spies(monkeypatch):
    calls = {"existing": 0, "empty": 0, "drop": [], "state_after_drop": []}
    for name, key in (("existing_tables", "existing"), ("empty_tables", "empty")):
        real = getattr(dlt_heal_run, name)

        def wrapper(*a, _real=real, _key=key, **k):
            calls[_key] += 1
            return _real(*a, **k)

        monkeypatch.setattr(dlt_heal_run, name, wrapper)
    real_drop = dlt_heal_run.pipeline_drop

    def drop(pipeline, resources=(), **k):
        calls["drop"].append(list(resources))
        command = real_drop(pipeline, resources=resources, **k)

        def execute():
            command()
            stored = pipeline.state["sources"][k["schema_name"]]["resources"]
            calls["state_after_drop"].append(
                {name: bool((stored.get(name) or {}).get("incremental")) for name in ("widgets", "gadgets")}
            )

        return execute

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


# --------------------------------------------------------------------------
# Every write disposition: a healed table is reloaded in full, never left partial
# --------------------------------------------------------------------------
FULL = [1, 2, 3]
DISPOSITIONS = ["merge", "append", "replace"]


def _outcome(env):
    """The widgets rows after a run, or "failed" when the run failed."""
    result = env.run()
    return env.ids("widgets") if result.success else "failed"


def _drop_outside(env):
    env.sql("drop table raw.widgets")


def _empty_outside(env):
    env.sql("delete from raw.widgets")


@pytest.mark.parametrize("disposition", DISPOSITIONS)
@pytest.mark.parametrize(
    "tamper, switch", [(_drop_outside, "missing_tables"), (_empty_outside, "empty_tables")]
)
def test_a_healed_table_holds_the_full_history_under_every_disposition(
    tmp_path, monkeypatch, spies, disposition, tamper, switch
):
    env = Env(tmp_path, monkeypatch, disposition=disposition, heal={switch: True})
    env.settle()
    tamper(env)
    env.source_write("INSERT INTO widgets VALUES (3, 'c')")
    assert _outcome(env) == FULL
    assert spies["drop"] == [["widgets"]]
    # the drop reset widgets' stored cursor and left gadgets' alone
    assert spies["state_after_drop"] == [{"widgets": False, "gadgets": True}]


@pytest.mark.parametrize("disposition", DISPOSITIONS)
@pytest.mark.parametrize("tamper", [_drop_outside, _empty_outside])
def test_control_without_heal_the_same_tampering_is_partial_or_fails(
    tmp_path, monkeypatch, disposition, tamper
):
    env = Env(tmp_path, monkeypatch, disposition=disposition)
    env.settle()
    tamper(env)
    env.source_write("INSERT INTO widgets VALUES (3, 'c')")
    if disposition == "replace" and tamper is _empty_outside:
        # A replace load rewrites the whole table from the source every run, so an
        # emptied table refills by itself: there is no partial outcome to show.
        assert _outcome(env) == FULL
        return
    assert _outcome(env) != FULL


@pytest.mark.parametrize("disposition", DISPOSITIONS)
def test_a_dropped_child_table_reloads_the_whole_resource_without_duplicates(
    tmp_path, monkeypatch, disposition
):
    import dlt
    from dag_tools.asset_wrappers.dlt_heal import HealSettings

    monkeypatch.setenv("DLT_DATA_DIR", (tmp_path / "dlt_home").as_posix())
    rows = [{"id": 1, "items": [{"n": 1}]}, {"id": 2, "items": [{"n": 2}, {"n": 3}]}]

    @dlt.source(name="demo")
    def demo():
        @dlt.resource(name="orders", write_disposition=disposition, primary_key="id")
        def orders(cursor=dlt.sources.incremental("id", initial_value=0)):
            yield from rows

        return orders

    pipeline = dlt.pipeline(
        "heal_nested", destination=dlt.destinations.duckdb((tmp_path / "n.duckdb").as_posix()),
        dataset_name="raw", pipelines_dir=(tmp_path / "pipes").as_posix(),
    )
    pipeline.run(demo())
    pipeline.run(demo())
    con = duckdb.connect((tmp_path / "n.duckdb").as_posix())
    con.execute("drop table raw.orders__items")
    con.close()
    rows.append({"id": 3, "items": [{"n": 4}]})

    healed = dlt_heal_run.heal_before_run(
        pipeline, "demo", ["orders"], HealSettings(missing_tables=True)
    )
    pipeline.run(demo())

    assert healed == {"orders__items": "missing"}
    con = duckdb.connect((tmp_path / "n.duckdb").as_posix(), read_only=True)
    try:
        assert sorted(r[0] for r in con.execute("select id from raw.orders").fetchall()) == FULL
        assert con.execute("select count(*) from raw.orders__items").fetchone()[0] == 4
    finally:
        con.close()


# --------------------------------------------------------------------------
# A check that cannot be made fails the run before it loads
# --------------------------------------------------------------------------
def _boom(*a, **k):
    raise ConnectionError("destination unreachable")


def _failure_text(result):
    return "".join(
        str(getattr(e.event_specific_data, "error", "") or "") for e in result.all_events
    ) + "".join(
        f"{c.message}" for e in result.all_events
        if getattr(e.event_specific_data, "error", None)
        for c in [e.event_specific_data.error]
    )


@pytest.mark.parametrize("disposition", DISPOSITIONS)
@pytest.mark.parametrize("probe", ["existing_tables", "empty_tables"])
def test_a_failing_check_fails_the_run_before_any_load(tmp_path, monkeypatch, spies, disposition, probe):
    env = Env(
        tmp_path, monkeypatch, disposition=disposition,
        heal={"missing_tables": True, "empty_tables": True},
    )
    env.settle()
    before = env.sql("select id, name from raw.widgets order by id")
    env.source_write("INSERT INTO widgets VALUES (3, 'c')")
    monkeypatch.setattr(dlt_heal_run, probe, _boom)
    result = env.run()
    assert not result.success
    text = _failure_text(result)
    for expected in ("healing is on", "ConnectionError", "destination unreachable",
                     "widgets", "remove the pipeline's `heal:` block", "table_config.<table>.heal: false"):
        assert expected in text
    assert spies["drop"] == []
    assert env.sql("select id, name from raw.widgets order by id") == before


@pytest.mark.parametrize("disposition", DISPOSITIONS)
def test_control_with_healing_off_the_same_broken_probe_is_never_called(
    tmp_path, monkeypatch, disposition
):
    env = Env(tmp_path, monkeypatch, disposition=disposition)
    env.settle()
    env.source_write("INSERT INTO widgets VALUES (3, 'c')")
    monkeypatch.setattr(dlt_heal_run, "existing_tables", _boom)
    monkeypatch.setattr(dlt_heal_run, "empty_tables", _boom)
    assert env.run().success


@pytest.mark.parametrize("disposition", DISPOSITIONS)
def test_a_table_opted_out_is_not_checked_while_another_is_still_healed(
    tmp_path, monkeypatch, spies, disposition
):
    table_config = {
        "widgets": {"primary_key": "id", "cursor": "id"},
        "gadgets": {"primary_key": "id", "cursor": "id", "heal": False},
    }
    env = Env(
        tmp_path, monkeypatch, disposition=disposition,
        heal={"missing_tables": True}, table_config=table_config,
    )
    env.settle()
    env.sql("drop table raw.widgets")
    env.source_write("INSERT INTO widgets VALUES (3, 'c')")
    real = dlt_heal_run.existing_tables
    seen = []

    def watching(pipeline, tables):
        seen.extend(tables)
        return real(pipeline, tables)

    monkeypatch.setattr(dlt_heal_run, "existing_tables", watching)
    assert env.run().success
    assert "gadgets" not in seen and "widgets" in seen
    assert env.ids("widgets") == FULL
    assert spies["drop"] == [["widgets"]]


def test_an_opted_out_table_whose_check_would_fail_does_not_fail_the_run(tmp_path, monkeypatch):
    table_config = {
        "widgets": {"primary_key": "id", "cursor": "id", "heal": False},
        "gadgets": {"primary_key": "id", "cursor": "id", "heal": False},
    }
    env = Env(tmp_path, monkeypatch, heal={"missing_tables": True}, table_config=table_config)
    env.settle()
    monkeypatch.setattr(dlt_heal_run, "existing_tables", _boom)
    assert env.run().success


def test_an_opt_out_with_no_pipeline_heal_block_is_refused_at_load(tmp_path, monkeypatch):
    import traceback

    table_config = {"widgets": {"primary_key": "id", "cursor": "id", "heal": False}}
    with pytest.raises(Exception) as failure:
        Env(tmp_path, monkeypatch, table_config=table_config)
    assert "would do nothing" in "".join(traceback.format_exception(failure.value))


def _sync_boom(self, *a, **k):
    raise ConnectionError("state restore refused")


@pytest.mark.parametrize("disposition", DISPOSITIONS)
def test_a_failed_state_restore_fails_the_run_before_any_load(
    tmp_path, monkeypatch, spies, disposition
):
    import dlt

    env = Env(
        tmp_path, monkeypatch, disposition=disposition,
        heal={"missing_tables": True, "empty_tables": True},
    )
    env.settle()
    before = env.sql("select id, name from raw.widgets order by id")
    state_before = env.state_snapshot()
    assert state_before and any(state_before.values())
    env.source_write("INSERT INTO widgets VALUES (3, 'c')")
    monkeypatch.setattr(dlt.Pipeline, "sync_destination", _sync_boom)
    result = env.run()
    assert not result.success
    text = _failure_text(result)
    for expected in ("restoring the pipeline state", "state restore refused", "healing is on",
                     "table_config.<table>.heal: false"):
        assert expected in text
    assert spies["drop"] == []
    assert env.sql("select id, name from raw.widgets order by id") == before
    assert env.state_snapshot() == state_before


@pytest.mark.parametrize("disposition", DISPOSITIONS)
def test_control_with_healing_off_a_failing_state_restore_is_not_heal_s_failure(
    tmp_path, monkeypatch, disposition
):
    import dlt

    env = Env(tmp_path, monkeypatch, disposition=disposition)
    env.settle()
    env.source_write("INSERT INTO widgets VALUES (3, 'c')")
    monkeypatch.setattr(dlt.Pipeline, "sync_destination", _sync_boom)
    result = env.run()
    assert "healing is on" not in _failure_text(result)


# --- never-loaded tables, cursorless resources, selection, the dev loop, opt-outs ---


def test_a_table_dlt_never_created_is_not_healed_every_run(tmp_path, monkeypatch, spies):
    """A resource that yielded no row has no destination table, ever: dlt creates a table only once it has seen data."""
    table_config = {**CURSORS, "ghosts": {"primary_key": "id", "cursor": "id"}}
    env = Env(
        tmp_path, monkeypatch, heal={"missing_tables": True},
        tables=("widgets", "gadgets", "ghosts"), table_config=table_config,
    )
    env.source_write("DELETE FROM ghosts")
    env.settle()
    assert env.tables() == {"widgets", "gadgets"} | {t for t in env.tables() if t.startswith("_dlt")}
    result = env.run()
    assert result.success
    assert _healed(result) == {} and spies["drop"] == []


def test_a_resource_with_no_cursor_is_not_healed_when_its_table_is_emptied(tmp_path, monkeypatch, spies):
    table_config = {"widgets": {"primary_key": "id", "cursor": "id"}, "gadgets": {"primary_key": "id"}}
    env = Env(
        tmp_path, monkeypatch, disposition="replace",
        heal={"empty_tables": True}, table_config=table_config,
    )
    env.settle()
    env.sql("delete from raw.gadgets")
    env.sql("delete from raw.widgets")
    result = env.run()
    assert result.success
    assert _healed(result) == {"widgets": "empty"}
    assert spies["drop"] == [["widgets"]]


def _key(env, table):
    keys = [k for a in env.defs.assets for k in (a.keys if hasattr(a, 'keys') else [a.key]) if k.path[0] == "dlt" and k.path[-1] == table]
    assert len(keys) == 1
    return keys[0]


def test_only_the_selected_asset_is_checked_and_healed(tmp_path, monkeypatch, spies):
    env = Env(tmp_path, monkeypatch, heal={"missing_tables": True})
    env.settle()
    env.sql("drop table raw.gadgets")
    env.sql("drop table raw.widgets")
    result = dg.materialize(
        list(env.defs.assets), resources=env.defs.resources, raise_on_error=False,
        selection=[_key(env, "widgets")],
    )
    assert result.success
    assert spies["drop"] == [["widgets"]]
    assert _healed(result) == {"widgets": "missing"}
    assert env.tables() >= {"widgets"} and "gadgets" not in env.tables()


def _runnable(tmp_path, monkeypatch, extra=""):
    pytest.importorskip("yaml")
    from dag_tools.dlt_dev import build_runnables_from_defs

    monkeypatch.setenv("DLT_DATA_DIR", (tmp_path / "dlt_home").as_posix())
    db = tmp_path / "source.db"
    con = sqlite3.connect(db)
    for table in ("widgets", "gadgets"):
        con.execute(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, name TEXT)")
        con.executemany(f"INSERT INTO {table} VALUES (?, 'x')", [(1,), (2,)])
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
        "      sources: [widgets, gadgets]\n"
        "      table_config:\n"
        "        widgets: {primary_key: id, cursor: id}\n"
        f"        gadgets: {{primary_key: id, cursor: id{extra}}}\n"
        "      heal:\n        missing_tables: true\n",
        encoding="utf-8",
    )
    return build_runnables_from_defs(
        str(path), pipeline="one", destination=(tmp_path / "w.duckdb").as_posix()
    )[0]


def test_the_dev_loop_heals_a_dropped_table_in_full(tmp_path, monkeypatch):
    runnable = _runnable(tmp_path, monkeypatch)
    runnable.run()
    runnable.run()
    con = duckdb.connect((tmp_path / "w.duckdb").as_posix())
    con.execute("drop table raw.widgets")
    con.close()
    runnable.run()
    con = duckdb.connect((tmp_path / "w.duckdb").as_posix())
    try:
        assert sorted(r[0] for r in con.execute("select id from raw.widgets").fetchall()) == [1, 2]
    finally:
        con.close()


def test_the_dev_loader_carries_the_opt_out_to_the_runnable(tmp_path, monkeypatch):
    runnable = _runnable(tmp_path, monkeypatch, extra=", heal: false")
    assert runnable.config.heal_excluded == ["gadgets"]


def test_the_restate_component_carries_the_opt_out_to_the_asset_group(monkeypatch):
    from dag_tools.components.restate_dlt_sync import component as restate

    seen = []
    real = restate.create_dlt_assets

    def spy(*a, **k):
        seen.append(k["config"])
        return real(*a, **k)

    monkeypatch.setattr(restate, "create_dlt_assets", spy)
    comp = restate.RestateDltSyncComponent(
        source_config={
            "type": "sql_database", "drivername": "sqlite", "credentials": "sqlite://",
            "database": "main", "schema": "main",
        },
        dest_config={"type": "duckdb", "credentials": "w.duckdb", "database": "w", "schema": "raw"},
        restate_endpoint="http://restate.invalid/ack/send",
        pipelines={"p": {
            "dest_schema": "raw", "sources": ["widgets", "gadgets"],
            "table_config": {
                "widgets": {"primary_key": "id"},
                "gadgets": {"primary_key": "id", "heal": False},
            },
            "heal": {"missing_tables": True},
        }},
    )
    comp.build_defs(None)
    assert seen[0].heal_excluded == ["gadgets"]


def test_an_opt_out_is_matched_to_the_resource_without_regard_to_case(tmp_path, monkeypatch):
    runnable = _runnable(tmp_path, monkeypatch)
    runnable.run()
    runnable.run()
    con = duckdb.connect((tmp_path / "w.duckdb").as_posix())
    con.execute("drop table raw.widgets")
    con.execute("drop table raw.gadgets")
    con.close()
    seen = []
    real = dlt_heal_run.existing_tables

    def watching(pipeline, tables):
        seen.extend(tables)
        return real(pipeline, tables)

    monkeypatch.setattr(dlt_heal_run, "existing_tables", watching)
    healed = dlt_heal_run.heal_before_run(
        runnable.pipeline, runnable.source.schema.name,
        list(runnable.source.selected_resources), runnable.config.heal, exclude=["GADGETS"],
    )
    assert healed == {"widgets": "missing"}
    assert "gadgets" not in seen and "widgets" in seen
