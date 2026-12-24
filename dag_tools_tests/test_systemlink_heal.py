"""Healing on the SystemLink backfill pipeline (``<name>_backfill``), over a real duckdb file.

The backfill pipeline records its progress as ``completed_parts``, not an incremental cursor, so
a table dropped or emptied outside the pipeline must reset that record or the parts are skipped.
"""
import logging

import pytest

pytest.importorskip("dlt")
pytest.importorskip("dagster_dlt")
pytest.importorskip("duckdb")

from dagster import DagsterInstance

from dag_tools.asset_wrappers import dlt_heal_run
from dag_tools_tests._systemlink_helpers import load_example, run_job, table
from dag_tools_tests.systemlink_fake import FakeSystemLink
from dag_tools_tests.test_systemlink_component import (  # noqa: F401  (fixture)
    BACKFILL, INGEST, RESULTS, dlt_home, metadata_of, world,
)

INCREMENTAL = "sl_example_incremental"
HEAL = {"missing_tables": True, "empty_tables": True}


def _sql(tmp_path, statement):
    import duckdb

    con = duckdb.connect((tmp_path / "w.duckdb").as_posix())
    try:
        con.execute(statement)
    finally:
        con.close()


def _count(tmp_path, name):
    return len(table(tmp_path, name))


def _tables(tmp_path):
    import duckdb

    con = duckdb.connect((tmp_path / "w.duckdb").as_posix(), read_only=True)
    try:
        return {r[0] for r in con.execute(
            "select table_name from information_schema.tables where table_schema='raw'").fetchall()}
    finally:
        con.close()


def _env(tmp_path, monkeypatch, fake, heal=HEAL, **overrides):
    pipeline = dict(overrides)
    if heal is not None:
        pipeline["heal"] = heal
    return load_example(tmp_path, monkeypatch, base_url=fake.base_url, pipeline_overrides=pipeline)


def _ingest_rows(tmp_path):
    return _count(tmp_path, "sl_ingest_runs")


def _data_requests(fake):
    return [r for r in fake.requests if not r["body"].get("returnCount")]


def test_a_dropped_table_is_reloaded_for_every_part_by_a_backfill(tmp_path, monkeypatch, dlt_home):
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake)
        inst = DagsterInstance.ephemeral()
        assert run_job(defs, BACKFILL, inst).success
        _sql(tmp_path, "drop table raw.sl_results cascade")
        again = run_job(defs, BACKFILL, inst)
        assert again.success
        assert _count(tmp_path, "sl_results") == 5
        meta = metadata_of(again, RESULTS)
        assert meta["parts_loaded"] == 2 and meta["parts_skipped"] == 0


def test_control_without_heal_the_completed_parts_are_skipped_as_today(tmp_path, monkeypatch, dlt_home):
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake, heal=None)
        inst = DagsterInstance.ephemeral()
        assert run_job(defs, BACKFILL, inst).success
        _sql(tmp_path, "drop table raw.sl_results cascade")
        again = run_job(defs, BACKFILL, inst)
        meta = metadata_of(again, RESULTS) if again.success else {}
        assert meta.get("parts_skipped") == 2 and meta.get("parts_loaded") == 0
        assert "sl_results" not in _tables(tmp_path) or _count(tmp_path, "sl_results") < 5


def test_an_emptied_table_with_backfill_only_history_is_healed(tmp_path, monkeypatch, dlt_home):
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake)
        inst = DagsterInstance.ephemeral()
        assert run_job(defs, BACKFILL, inst).success  # the main pipeline never runs
        _sql(tmp_path, "delete from raw.sl_results")
        assert _count(tmp_path, "sl_results") == 0
        again = run_job(defs, BACKFILL, inst)
        assert again.success
        assert _count(tmp_path, "sl_results") == 5
        assert metadata_of(again, RESULTS)["parts_loaded"] == 2


def test_control_emptied_table_with_empty_tables_off_stays_empty(tmp_path, monkeypatch, dlt_home):
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake, heal={"missing_tables": True})
        inst = DagsterInstance.ephemeral()
        assert run_job(defs, BACKFILL, inst).success
        _sql(tmp_path, "delete from raw.sl_results")
        again = run_job(defs, BACKFILL, inst)
        assert again.success and metadata_of(again, RESULTS)["parts_skipped"] == 2
        assert _count(tmp_path, "sl_results") == 0


def test_heal_then_incremental_then_backfill_reloads_every_part(tmp_path, monkeypatch, dlt_home):
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake)
        inst = DagsterInstance.ephemeral()
        assert run_job(defs, INCREMENTAL, inst).success
        assert run_job(defs, BACKFILL, inst).success
        _sql(tmp_path, "drop table raw.sl_results cascade")
        # The incremental run heals the main pipeline and, in the same run, the backfill record.
        assert run_job(defs, INCREMENTAL, inst).success
        assert _count(tmp_path, "sl_results") == 5  # the table is healthy again
        last = run_job(defs, BACKFILL, inst)
        assert last.success
        meta = metadata_of(last, RESULTS)
        assert meta["parts_loaded"] == 2 and meta["parts_skipped"] == 0
        assert _count(tmp_path, "sl_results") == 5


def _fresh_backfill_state(tmp_path):
    """The backfill pipeline's stored state as a worker with an empty working dir restores it."""
    import dlt

    fresh = dlt.pipeline(
        pipeline_name="sl_example_backfill", dataset_name="raw",
        destination=dlt.destinations.duckdb((tmp_path / "w.duckdb").as_posix()),
        pipelines_dir=(tmp_path / "fresh_dir").as_posix(),
    )
    fresh.sync_destination()
    stored = fresh.state.get("sources", {}).get("systemlink", {}).get("resources", {})
    return (stored.get("results") or {}).get("completed_parts")


def test_the_reset_of_completed_parts_is_stored_in_the_destination(tmp_path, monkeypatch, dlt_home):
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake)
        inst = DagsterInstance.ephemeral()
        assert run_job(defs, INCREMENTAL, inst).success
        assert run_job(defs, BACKFILL, inst).success
        assert _fresh_backfill_state(tmp_path)
        _sql(tmp_path, "drop table raw.sl_results cascade")
        assert run_job(defs, INCREMENTAL, inst).success  # heals the backfill record; loads nothing of its own
        assert not _fresh_backfill_state(tmp_path)


def _ignored(caplog):
    return "known_ignored" in caplog.text


def test_a_dropped_steps_table_resets_the_results_parts_and_reads_the_results_again(
    tmp_path, monkeypatch, dlt_home, caplog
):
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake)
        inst = DagsterInstance.ephemeral()
        assert run_job(defs, BACKFILL, inst).success
        _sql(tmp_path, "drop table raw.sl_steps cascade")
        with caplog.at_level(logging.INFO, logger="dag_tools.systemlink"):
            again = run_job(defs, BACKFILL, inst)
        assert again.success and metadata_of(again, RESULTS)["parts_loaded"] == 2
        assert _ignored(caplog) and "steps_missing" in caplog.text
        assert _count(tmp_path, "sl_steps") == 5 and _count(tmp_path, "sl_results") == 5


def _runner(tmp_path, monkeypatch, fake, dlt_home):
    """Return ``go(job, fresh)``. A fresh run wipes the working dir AND rebuilds the definitions,
    as a new process would: the old Pipeline objects must not outlive their directory."""
    import shutil

    inst = DagsterInstance.ephemeral()
    box = {"defs": _env(tmp_path, monkeypatch, fake)}

    def go(job, fresh=False):
        if fresh:
            shutil.rmtree(dlt_home / "pipelines", ignore_errors=True)
            box["defs"] = _env(tmp_path, monkeypatch, fake)
        return run_job(box["defs"], job, inst)

    return go


DAMAGE = ["drop table raw.sl_steps cascade", "delete from raw.sl_steps"]


@pytest.mark.parametrize("fresh", [False, True], ids=["warm", "fresh"])
@pytest.mark.parametrize("damage", DAMAGE)
def test_a_damaged_steps_table_leaves_the_healthy_results_table_alone(
    tmp_path, monkeypatch, dlt_home, damage, fresh, caplog
):
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        go = _runner(tmp_path, monkeypatch, fake, dlt_home)
        assert go(INCREMENTAL, fresh).success
        assert go(BACKFILL, fresh).success
        assert _count(tmp_path, "sl_results") == 5 and _fresh_backfill_state(tmp_path)
        _sql(tmp_path, damage)
        assert go(INCREMENTAL, fresh).success
        assert _count(tmp_path, "sl_results") == 5  # the healthy table kept every row
        assert not _fresh_backfill_state(tmp_path)  # state_only reset, stored in the destination
        with caplog.at_level(logging.INFO, logger="dag_tools.systemlink"):
            again = go(BACKFILL, fresh)
        assert again.success and metadata_of(again, RESULTS)["parts_loaded"] == 2
        assert "steps_missing" in caplog.text or "steps_empty" in caplog.text  # known ids were ignored
        assert _count(tmp_path, "sl_results") == 5  # re-read parts did not duplicate rows
        assert _count(tmp_path, "sl_steps") == 5
        # The schema name is shared with the main pipeline: it still runs from an empty working dir.
        assert go(INCREMENTAL, True).success
        assert _count(tmp_path, "sl_results") == 5 and _count(tmp_path, "sl_steps") == 5


@pytest.mark.parametrize("damage", DAMAGE)
def test_a_damaged_steps_table_is_healed_in_one_backfill_from_an_empty_working_dir(
    tmp_path, monkeypatch, dlt_home, damage
):
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        go = _runner(tmp_path, monkeypatch, fake, dlt_home)
        assert go(INCREMENTAL, True).success
        assert go(BACKFILL, True).success
        _sql(tmp_path, damage)
        again = go(BACKFILL, True)
        assert again.success and metadata_of(again, RESULTS)["parts_loaded"] == 2
        assert _count(tmp_path, "sl_results") == 5 and _count(tmp_path, "sl_steps") == 5


def test_the_main_pipeline_restores_after_the_heal_deleted_the_stored_schema_versions(
    tmp_path, monkeypatch, dlt_home
):
    """The heal deletes the stored versions of the shared schema name. A pipeline whose stored schema
    is gone falls back on restore (a warning, not an error), so the main pipeline still runs."""
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        go = _runner(tmp_path, monkeypatch, fake, dlt_home)
        assert go(INCREMENTAL, True).success
        assert go(BACKFILL, True).success
        _sql(tmp_path, "drop table raw.sl_steps cascade")
        assert go(INCREMENTAL, True).success  # heals the backfill record
        assert go(BACKFILL, True).success  # recreates the table; deletes stored versions on the way
        _sql(tmp_path, "delete from raw._dlt_version where schema_name = 'systemlink'")
        seen: list = []

        class Keep(logging.Handler):
            def emit(self, record):
                seen.append(record.getMessage())

        handler = Keep(logging.WARNING)
        dlt_logger = logging.getLogger("dlt")  # dlt's own logger; caplog does not see it once dlt configures it
        dlt_logger.addHandler(handler)
        try:
            last = go(INCREMENTAL, True)
        finally:
            dlt_logger.removeHandler(handler)
        assert last.success
        assert any("was not found in the destination" in m for m in seen)
        assert _count(tmp_path, "sl_results") == 5 and _count(tmp_path, "sl_steps") == 5


def _results_reads(fake):
    return [r for r in fake.requests if r["route"] == "query-results" and not r["body"].get("returnCount")]


def test_an_incremental_run_does_not_ignore_the_known_ids(tmp_path, monkeypatch, dlt_home, caplog):
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake)
        inst = DagsterInstance.ephemeral()
        assert run_job(defs, BACKFILL, inst).success
        _sql(tmp_path, "drop table raw.sl_steps cascade")
        with caplog.at_level(logging.INFO, logger="dag_tools.systemlink"):
            assert run_job(defs, INCREMENTAL, inst).success
        assert not _ignored(caplog)
        assert _count(tmp_path, "sl_results") == 5


@pytest.mark.parametrize("opted_out", [["steps"], ["results"]])
def test_a_resource_opted_out_of_healing_keeps_the_known_ids_in_a_backfill(
    tmp_path, monkeypatch, dlt_home, caplog, opted_out
):
    from dag_tools.components.dlt_pipeline import component

    monkeypatch.setattr(component, "heal_exclusions", lambda *a, **k: opted_out)
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake)
        inst = DagsterInstance.ephemeral()
        assert run_job(defs, BACKFILL, inst).success
        _sql(tmp_path, "drop table raw.sl_steps cascade")
        with caplog.at_level(logging.INFO, logger="dag_tools.systemlink"):
            assert run_job(defs, BACKFILL, inst).success
        assert not _ignored(caplog)


def test_with_heal_off_a_backfill_keeps_the_known_ids(tmp_path, monkeypatch, dlt_home, caplog):
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake, heal=None)
        inst = DagsterInstance.ephemeral()
        assert run_job(defs, BACKFILL, inst).success
        _sql(tmp_path, "drop table raw.sl_steps cascade")
        with caplog.at_level(logging.INFO, logger="dag_tools.systemlink"):
            assert run_job(defs, BACKFILL, inst).success
        assert not _ignored(caplog)


def test_a_healthy_steps_table_does_not_ignore_the_known_ids(tmp_path, monkeypatch, dlt_home, caplog):
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake)
        inst = DagsterInstance.ephemeral()
        assert run_job(defs, BACKFILL, inst).success
        with caplog.at_level(logging.INFO, logger="dag_tools.systemlink"):
            again = run_job(defs, BACKFILL, inst)
        assert again.success and not _ignored(caplog)
        assert metadata_of(again, RESULTS)["parts_skipped"] == 2


def test_a_resource_opted_out_of_healing_is_not_touched_on_the_backfill_pipeline(tmp_path, monkeypatch, dlt_home):
    # table_config cannot name a systemlink resource without a cursor (its row-count check keys on the
    # asset key tail), so the opt-out list the component derives is set directly.
    from dag_tools.components.dlt_pipeline import component

    monkeypatch.setattr(component, "heal_exclusions", lambda *a, **k: ["results"])
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake)
        inst = DagsterInstance.ephemeral()
        assert run_job(defs, BACKFILL, inst).success
        _sql(tmp_path, "delete from raw.sl_results")
        again = run_job(defs, BACKFILL, inst)
        assert again.success and metadata_of(again, RESULTS)["parts_skipped"] == 2
        assert _count(tmp_path, "sl_results") == 0


def test_an_undamaged_table_is_not_reloaded(tmp_path, monkeypatch, dlt_home):
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake)
        inst = DagsterInstance.ephemeral()
        assert run_job(defs, BACKFILL, inst).success
        again = run_job(defs, BACKFILL, inst)
        meta = metadata_of(again, RESULTS)
        assert meta["parts_skipped"] == 2 and meta["parts_loaded"] == 0


@pytest.mark.parametrize("job", [BACKFILL, INCREMENTAL])
def test_no_backfill_history_means_no_extra_effect(tmp_path, monkeypatch, dlt_home, job):
    rows, steps = world()
    drops = []
    real = dlt_heal_run.pipeline_drop
    monkeypatch.setattr(dlt_heal_run, "pipeline_drop",
                        lambda p, **k: (drops.append(p.pipeline_name), real(p, **k))[1])
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake)
        first = run_job(defs, job, DagsterInstance.ephemeral())
        assert first.success and drops == []
        assert _count(tmp_path, "sl_results") == 5


def test_progress_keys_default_to_the_incremental_cursor_only():
    class P:
        state = {"sources": {"s": {"resources": {
            "a": {"incremental": {"x": 1}}, "b": {"completed_parts": ["p"]}, "c": {}}}}}

    assert dlt_heal_run.resources_with_cursor(P(), "s", ["a", "b", "c"]) == {"a"}
    both = dlt_heal_run.resources_with_cursor(P(), "s", ["a", "b", "c"], ("incremental", "completed_parts"))
    assert both == {"a", "b"}


# --------------------------------------------------------------------------- fail closed


def _boom(*a, **k):
    raise ConnectionError("destination unreachable")


def _sync_boom(self, *a, **k):
    raise ConnectionError("state restore refused")


def _failure_text(result):
    return "".join(
        str(getattr(e.event_specific_data, "error", "") or "") for e in result.all_events
    ) + "".join(
        f"{c.message}" for e in result.all_events
        if getattr(e.event_specific_data, "error", None)
        for c in [e.event_specific_data.error]
    )


def _no_sql_client(self, *a, **k):
    raise NotImplementedError("no SQL client")


def _break_state_restore(monkeypatch):
    import dlt

    real = dlt.Pipeline.sync_destination

    def only_backfill(self, *a, **k):
        if self.pipeline_name.endswith("_backfill"):
            return _sync_boom(self)
        return real(self, *a, **k)

    monkeypatch.setattr(dlt.Pipeline, "sync_destination", only_backfill)


def _break_existence(monkeypatch):
    real = dlt_heal_run.existing_tables

    def only_backfill(pipeline, tables):
        if pipeline.pipeline_name.endswith("_backfill"):
            return _boom()
        return real(pipeline, tables)

    monkeypatch.setattr(dlt_heal_run, "existing_tables", only_backfill)


def _break_probe(monkeypatch):
    real = dlt_heal_run.empty_tables

    def only_backfill(pipeline, *a, **k):
        if pipeline.pipeline_name.endswith("_backfill"):
            return _boom()
        return real(pipeline, *a, **k)

    monkeypatch.setattr(dlt_heal_run, "empty_tables", only_backfill)


def _break_sql_client(monkeypatch):
    import dlt

    real = dlt.Pipeline.sql_client

    def only_backfill(self, *a, **k):
        if self.pipeline_name.endswith("_backfill"):
            raise NotImplementedError("destination has no SQL client")
        return real(self, *a, **k)

    monkeypatch.setattr(dlt.Pipeline, "sql_client", only_backfill)


@pytest.mark.parametrize("job", [BACKFILL, INCREMENTAL])
@pytest.mark.parametrize("breaker, stage", [
    (_break_state_restore, "restoring the pipeline state"),
    (_break_existence, "checking which tables exist"),
    (_break_probe, "checking which tables are empty"),
    (_break_sql_client, "checking which tables are empty"),
])
def test_a_failed_backfill_check_fails_the_run_before_any_load(
    tmp_path, monkeypatch, dlt_home, job, breaker, stage
):
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake)
        inst = DagsterInstance.ephemeral()
        assert run_job(defs, BACKFILL, inst).success
        results_before = table(tmp_path, "sl_results")
        ingest_before = _ingest_rows(tmp_path)
        requests_before = len(fake.requests)
        breaker(monkeypatch)
        result = run_job(defs, job, inst)
        assert not result.success
        text = _failure_text(result)
        for expected in (stage, "_backfill", "healing is on", "table_config.<table>.heal: false",
                         "remove the pipeline's `heal:` block"):
            assert expected in text
        assert table(tmp_path, "sl_results") == results_before
        assert _ingest_rows(tmp_path) == ingest_before  # no ingest row: that write is a load
        assert len(fake.requests) == requests_before  # not even the source was asked


def test_control_with_heal_off_a_broken_backfill_check_is_never_made(tmp_path, monkeypatch, dlt_home):
    rows, steps = world()
    with FakeSystemLink(rows, steps) as fake:
        defs = _env(tmp_path, monkeypatch, fake, heal=None)
        inst = DagsterInstance.ephemeral()
        assert run_job(defs, BACKFILL, inst).success
        monkeypatch.setattr(dlt_heal_run, "existing_tables", _boom)
        monkeypatch.setattr(dlt_heal_run, "empty_tables", _boom)
        assert run_job(defs, BACKFILL, inst).success
