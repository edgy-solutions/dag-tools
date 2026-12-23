"""Cursor cap, look-back and window replace for SQL-source dlt pipelines.

Synthetic data only. The source is a SQLite file read through dlt's own
``sql_database`` and the destination is DuckDB. No ClickHouse server is
involved: the ClickHouse statements are asserted as text.
"""
from __future__ import annotations

import datetime as dt
import sqlite3
from typing import Any, Dict, List

import dlt
import pytest
from dlt.sources.sql_database import sql_database

from dag_tools.asset_wrappers.dlt_assets_factory import (
    DltAssetGroupConfig,
    TableSpec,
    build_incremental_settings,
    build_table_hints,
)
from dag_tools.asset_wrappers.incremental_plan import plan_window
from dag_tools.asset_wrappers.window_load import (
    WindowLoadError,
    WindowTarget,
    _delete_window,
    window_adapter,
    parse_version,
    refuse_window_delete_elsewhere,
    require_lightweight_delete,
    window_delete_sql,
    window_run,
)

NOW = dt.datetime(2024, 6, 1, 12, 0, tzinfo=dt.timezone.utc)
UTC = dt.timezone.utc


# ---------------------------------------------------------------- the plan


def test_a_naive_now_is_read_as_utc_whatever_the_local_zone(monkeypatch):
    import time

    if not hasattr(time, "tzset"):
        pytest.skip("time.tzset does not exist on this platform")
    monkeypatch.setenv("TZ", "Asia/Kolkata")  # +05:30, no daylight saving
    time.tzset()
    try:
        assert dt.datetime(2024, 6, 1, 12).astimezone().utcoffset() == dt.timedelta(hours=5, minutes=30)
        naive_now = dt.datetime(2024, 6, 1, 12, 0)
        plan = plan_window(dt.datetime(2099, 1, 1), naive_now, cap_now=True)
        assert plan.clamped == dt.datetime(2024, 6, 1, 12, 0)
        aware = plan_window(dt.datetime(2099, 1, 1, tzinfo=UTC), naive_now, cap_now=True)
        assert aware.clamped == dt.datetime(2024, 6, 1, 12, 0, tzinfo=UTC)
    finally:
        monkeypatch.undo()
        time.tzset()


def test_plan_caps_a_future_date_to_today():
    plan = plan_window(dt.date(2099, 1, 1), NOW, cap_now=True)
    assert plan.clamped == dt.date(2024, 6, 1) and plan.was_clamped
    assert plan.window_start == plan.clamped


def test_plan_leaves_a_past_date_alone_when_capped():
    plan = plan_window(dt.date(2024, 5, 1), NOW, cap_now=True)
    assert plan.clamped == dt.date(2024, 5, 1) and not plan.was_clamped


def test_plan_caps_a_naive_datetime_as_utc_and_stays_naive():
    plan = plan_window(dt.datetime(2099, 1, 1), NOW, cap_now=True)
    assert plan.clamped == dt.datetime(2024, 6, 1, 12, 0) and plan.clamped.tzinfo is None


def test_plan_caps_an_aware_datetime_in_its_own_zone():
    zone = dt.timezone(dt.timedelta(hours=2))
    plan = plan_window(dt.datetime(2099, 1, 1, tzinfo=zone), NOW, cap_now=True)
    assert plan.clamped == NOW and plan.clamped.utcoffset() == dt.timedelta(hours=2)


def test_plan_without_the_cap_never_moves_the_value():
    plan = plan_window(dt.datetime(2099, 1, 1), NOW)
    assert plan.clamped == dt.datetime(2099, 1, 1) and not plan.was_clamped


def test_plan_subtracts_the_lookback_in_days():
    assert plan_window(dt.date(2024, 5, 10), NOW, 3).window_start == dt.date(2024, 5, 7)
    stored = dt.datetime(2024, 5, 10, 6)
    assert plan_window(stored, NOW, 2).window_start == dt.datetime(2024, 5, 8, 6)


def test_plan_lookback_applies_after_the_cap():
    plan = plan_window(dt.date(2099, 1, 1), NOW, 7, True)
    assert plan.window_start == dt.date(2024, 5, 25)


def test_plan_integer_cursor_passes_through_and_refuses_cap_and_lookback():
    assert plan_window(5, NOW).window_start == 5
    with pytest.raises(TypeError):
        plan_window(5, NOW, cap_now=True)
    with pytest.raises(TypeError):
        plan_window(5, NOW, lookback_days=1)


# ------------------------------------------------------- ClickHouse text


def test_mutation_statement_waits_for_the_mutation():
    sql = window_delete_sql("mutation", True, '"d"."t"', '"c"')
    assert sql == 'ALTER TABLE "d"."t" DELETE WHERE "c" >= %s SETTINGS mutations_sync = 2'


def test_mutation_is_the_default_style_on_clickhouse():
    assert window_delete_sql(None, True, "t", "c").startswith("ALTER TABLE t DELETE")


def test_lightweight_statement():
    assert window_delete_sql("lightweight", True, '"d"."t"', '"c"') == (
        'DELETE FROM "d"."t" WHERE "c" >= %s'
    )


def test_other_destinations_use_a_plain_delete():
    assert window_delete_sql(None, False, "t", "c") == "DELETE FROM t WHERE c >= %s"


def test_the_window_start_is_never_interpolated():
    assert "2024" not in window_delete_sql("mutation", True, "t", "c")


@pytest.mark.parametrize(
    "text,expected",
    [
        ("24.3.5.47", (24, 3, 5, 47)),
        ("23.8.1.2992-lts", (23, 8, 1, 2992)),
        ("23.3.1.2823", (23, 3, 1, 2823)),
        ("25.1", (25, 1)),
    ],
)
def test_version_parsing(text, expected):
    assert parse_version(text) == expected


def test_unparseable_version_is_an_error():
    with pytest.raises(WindowLoadError):
        parse_version("unknown")


class FakeClient:
    def __init__(self, version: str, sync: str = "2"):
        self.version, self.sync, self.statements = version, sync, []

    def execute_sql(self, sql: str, *args: Any):
        self.statements.append(sql)
        if "system.settings" in sql:
            return [(self.sync,)]
        return [(self.version,)]


def test_lightweight_is_refused_on_an_older_server_naming_both_versions():
    client = FakeClient("22.8.15.23")
    with pytest.raises(WindowLoadError) as error:
        require_lightweight_delete(client)
    text = str(error.value)
    assert "window_delete: lightweight" in text and "22.8.15.23" in text
    assert "23.3" in text and "window_delete: mutation" in text
    assert client.statements == ["SELECT version()"]  # nothing was deleted


@pytest.mark.parametrize("version", ["23.3.1.2823", "23.8.1.2992-lts", "24.3.5.47", "25.1.1.1"])
def test_lightweight_passes_on_the_minimum_and_newer(version):
    assert require_lightweight_delete(FakeClient(version)) == version


@pytest.mark.parametrize("version", ["23.3.1.2823", "24.3.5.47", "24.4.9.1"])
def test_before_24_5_no_setting_is_read(version):
    client = FakeClient(version, sync="0")  # would be refused if it were read
    assert require_lightweight_delete(client) == version
    assert client.statements == ["SELECT version()"]


@pytest.mark.parametrize("version", ["24.5.1.1763", "26.6.1.100"])
@pytest.mark.parametrize("sync", ["1", "2", "3"])
def test_from_24_5_a_waiting_setting_is_accepted(version, sync):
    client = FakeClient(version, sync=sync)
    assert require_lightweight_delete(client) == version
    assert len(client.statements) == 2 and "lightweight_deletes_sync" in client.statements[1]


def test_a_zero_setting_is_refused_naming_the_setting_and_both_ways_out():
    with pytest.raises(WindowLoadError) as error:
        require_lightweight_delete(FakeClient("26.6.1.100", sync="0"))
    text = str(error.value)
    assert "lightweight_deletes_sync" in text and "is 0" in text
    assert "1 or more" in text and "window_delete: mutation" in text


def test_the_mutation_sql_is_unchanged():
    assert window_delete_sql("mutation", True, "t", "c") == (
        "ALTER TABLE t DELETE WHERE c >= %s SETTINGS mutations_sync = 2"
    )
    assert window_delete_sql("lightweight", True, "t", "c") == "DELETE FROM t WHERE c >= %s"


# ------------------------------------------------------------- refusals


def _spec(**keys: Any) -> Dict[str, TableSpec]:
    return {"t": TableSpec(primary_key="id", **keys)}


@pytest.mark.parametrize("key,value", [("lookback_days", 3), ("cursor_cap", "now"), ("load", "window")])
def test_a_setting_that_acts_on_the_cursor_is_refused_without_one(key, value):
    with pytest.raises(ValueError) as error:
        build_table_hints(_spec(**{key: value}), {})
    assert "'t'" in str(error.value) and key in str(error.value)


def test_window_with_history_is_refused():
    with pytest.raises(ValueError) as error:
        build_table_hints(_spec(load="window", history="scd2"), {})
    assert "'t'" in str(error.value) and "load: window" in str(error.value)


def test_window_delete_without_window_is_refused():
    with pytest.raises(ValueError) as error:
        build_table_hints(_spec(cursor="d", window_delete="mutation"), {})
    assert "window_delete" in str(error.value) and "'t'" in str(error.value)


def test_window_delete_on_another_destination_is_refused():
    settings = build_incremental_settings(
        _spec(cursor="d", load="window", window_delete="lightweight")
    )
    with pytest.raises(ValueError) as error:
        refuse_window_delete_elsewhere(settings, "duckdb")
    assert "'t'" in str(error.value) and "window_delete" in str(error.value)
    refuse_window_delete_elsewhere(settings, "clickhouse")


def test_a_pipeline_with_none_of_the_settings_is_untouched():
    specs = _spec(cursor="d")
    assert build_incremental_settings(specs) == {}
    assert build_table_hints(specs, {}) == {
        "t": {"primary_key": "id", "incremental": {"cursor_path": "d"}}
    }


def test_window_hints_are_append():
    hints = build_table_hints(_spec(cursor="d", load="window"), {})["t"]
    assert hints["write_disposition"] == "append"
    assert hints["incremental"] == {"cursor_path": "d"}


def test_the_settings_travel_through_the_group_config():
    settings = build_incremental_settings(_spec(cursor="d", cursor_cap="now"), write_disposition="merge")
    config = DltAssetGroupConfig(name="p", incremental_settings=settings)
    assert config.incremental_settings["t"].cursor_cap == "now"


# --------------------------------------------- a real run, SQLite to DuckDB


class Harness:
    """A SQLite source table ``ev(id, d, ts)`` read into a DuckDB dataset."""

    def __init__(self, tmp_path, specs: Dict[str, TableSpec], rows: List[tuple]):
        self.src = tmp_path / "src.db"
        self.tmp = tmp_path
        self.specs = specs
        self.set_specs(specs)
        self.adapter = True  # False leaves dlt's own dedup on
        con = sqlite3.connect(self.src)
        con.execute("create table ev (id integer primary key, d date, ts timestamp, n integer)")
        con.executemany("insert into ev values (?,?,?,?)", rows)
        con.commit()
        con.close()
        self.destination = dlt.destinations.duckdb(str(tmp_path / "dst.duckdb"))
        self.pipeline = self.new_pipeline("pd")

    def set_specs(self, specs: Dict[str, TableSpec]) -> None:
        """Hints and settings as the components build them.

        A capped or look-back table merges when it has no window, because both
        re-read rows and an appending table is refused at load.
        """
        self.specs = specs
        hints = build_table_hints(specs, {})
        for table, spec in specs.items():
            if (spec.cursor_cap or spec.lookback_days) and spec.load != "window":
                hints[table]["write_disposition"] = "merge"
        self.hints = hints
        self.settings = build_incremental_settings(specs, hints)

    def new_pipeline(self, folder: str):
        return dlt.pipeline(
            "inc_window", destination=self.destination, dataset_name="ds",
            pipelines_dir=str(self.tmp / folder),
        )

    def sql(self, statement: str, *params: Any) -> None:
        con = sqlite3.connect(self.src)
        con.execute(statement, params)
        con.commit()
        con.close()

    def source(self):
        source = sql_database(
            credentials=f"sqlite:///{self.src}", table_names=["ev"], schema=None,
            defer_table_reflect=True, backend="sqlalchemy",
            **({"table_adapter_callback": window_adapter(self.settings)} if self.adapter else {}),
        )
        source.resources["ev"].apply_hints(**self.hints["ev"])
        return source

    def run(self, now: dt.datetime = NOW):
        source = self.source()
        with window_run(self.pipeline, source, self.settings, now=now):
            return self.pipeline.run(source)

    def ids(self) -> List[int]:
        with self.pipeline.sql_client() as client:
            return sorted(r[0] for r in client.execute_sql("select id from ds.ev"))

    def stored(self, pipeline=None, cursor: str = "ts"):
        state = (pipeline or self.pipeline).state
        return state["sources"]["sql_database"]["resources"]["ev"]["incremental"][cursor]


def _ts(day: int, hour: int = 0) -> str:
    return f"2024-05-{day:02d} {hour:02d}:00:00.000000"


def _rows():
    # (id, d, ts, n): three past rows and one dated far in the future.
    return [
        (1, "2024-05-01", _ts(1), 0), (2, "2024-05-02", _ts(2), 0),
        (3, "2024-05-03", _ts(3), 0), (4, "2099-01-01", "2099-01-01 00:00:00.000000", 0),
    ]


def test_without_the_cap_a_future_row_hides_later_rows(tmp_path):
    h = Harness(tmp_path, {"ev": TableSpec(primary_key="id", cursor="ts")}, _rows())
    h.run()
    h.sql("insert into ev values (5, '2024-05-20', '2024-05-20 00:00:00.000000', 0)")
    h.run()
    assert h.ids() == [1, 2, 3, 4]  # row 5 is behind the stored 2099 cursor


def test_with_the_cap_a_future_row_no_longer_hides_later_rows(tmp_path):
    spec = TableSpec(primary_key="id", cursor="ts", cursor_cap="now", lookback_days=2)
    h = Harness(tmp_path, {"ev": spec}, _rows())
    h.run(now=dt.datetime(2024, 5, 4, tzinfo=UTC))
    assert h.stored()["last_value"].year == 2099
    h.sql("insert into ev values (5, '2024-05-06', '2024-05-06 12:00:00.000000', 0)")
    h.run(now=dt.datetime(2024, 5, 7, tzinfo=UTC))
    assert 5 in h.ids()


def test_the_clamped_value_is_what_the_query_used_and_what_is_persisted(tmp_path):
    spec = TableSpec(primary_key="id", cursor="ts", cursor_cap="now")
    h = Harness(tmp_path, {"ev": spec}, _rows())
    h.run(now=dt.datetime(2024, 5, 10, 8, tzinfo=UTC))
    assert h.stored()["last_value"].year == 2099
    # The future row leaves the source, so the clamped read finds nothing and the
    # stored value is whatever the run started from.
    h.sql("delete from ev where id = 4")
    h.run(now=dt.datetime(2024, 5, 12, tzinfo=UTC))
    assert h.stored()["last_value"] == dt.datetime(2024, 5, 10, 8)
    # Persisted with the load: a fresh working directory restores it from the destination.
    fresh = h.new_pipeline("pd_fresh")
    fresh.sync_destination()
    assert h.stored(fresh)["last_value"] == dt.datetime(2024, 5, 10, 8)


def test_a_fresh_worker_restores_the_stored_cursor_without_a_hand_made_sync(tmp_path):
    """The run restores state itself (restore on, not dev mode); nothing here calls sync_destination."""
    spec = TableSpec(primary_key="id", cursor="ts", load="window", lookback_days=1)
    h = Harness(tmp_path, {"ev": spec}, _rows()[:3])
    h.run()
    stored = h.stored()["last_value"]
    fresh = h.new_pipeline("pd_fresh")
    assert fresh.config.restore_from_destination and not fresh.dev_mode
    assert "sources" not in fresh.state  # a new working dir holds no state
    with window_run(fresh, h.source(), h.settings, now=NOW) as targets:
        pass
    assert [t.table for t in targets] == ["ev"]
    assert targets[0].window_start == stored - dt.timedelta(days=1)


def test_the_boundary_hashes_are_cleared_when_clamped(tmp_path):
    spec = TableSpec(primary_key="id", cursor="ts", cursor_cap="now")
    h = Harness(tmp_path, {"ev": spec}, _rows())
    h.run()
    assert h.stored()["unique_hashes"]
    h.sql("delete from ev where id = 4")
    h.run(now=dt.datetime(2024, 5, 10, tzinfo=UTC))
    assert h.stored()["unique_hashes"] == []


T1 = dt.datetime(2024, 5, 4, tzinfo=UTC)
T2 = dt.datetime(2024, 5, 7, tzinfo=UTC)
_BETWEEN = "insert into ev values (5, '2024-05-06', '2024-05-06 12:00:00.000000', 0)"


def _resource_state(pipeline) -> Dict[str, Any]:
    return pipeline.state["sources"]["sql_database"]["resources"]["ev"]


def test_rows_created_between_two_runs_are_loaded_with_no_lookback(tmp_path):
    h = Harness(tmp_path, {"ev": TableSpec(primary_key="id", cursor="ts", cursor_cap="now")}, _rows())
    h.run(now=T1)
    h.sql(_BETWEEN)
    h.run(now=T2)
    # The future row is read again (a plain append keeps both copies); row 5 is the point.
    assert sorted(set(h.ids())) == [1, 2, 3, 4, 5]


def test_control_clamping_to_the_next_runs_now_loses_those_rows(tmp_path):
    h = Harness(tmp_path, {"ev": TableSpec(primary_key="id", cursor="ts", cursor_cap="now")}, _rows())
    h.run(now=T1)
    h.sql(_BETWEEN)
    # No recorded extraction time (a pipeline that just turned the cap on):
    # the clamp falls back to the current time, which is the old behaviour.
    with h.pipeline.managed_state() as state:
        state["sources"]["sql_database"]["resources"]["ev"].pop("extract_started_at")
    h.run(now=T2)
    assert sorted(set(h.ids())) == [1, 2, 3, 4]


def test_the_first_capped_run_has_no_extraction_time_and_records_one(tmp_path):
    h = Harness(tmp_path, {"ev": TableSpec(primary_key="id", cursor="ts", cursor_cap="now")}, _rows())
    assert "extract_started_at" not in h.pipeline.state.get("sources", {})
    h.run(now=T1)
    assert _resource_state(h.pipeline)["extract_started_at"] == T1.isoformat()


def test_the_load_carries_the_value_and_its_extraction_time_together(tmp_path):
    h = Harness(tmp_path, {"ev": TableSpec(primary_key="id", cursor="ts", cursor_cap="now")}, _rows())
    h.run(now=T1)
    fresh = h.new_pipeline("pd_fresh")
    fresh.sync_destination()
    assert h.stored(fresh)["last_value"].year == 2099
    assert _resource_state(fresh)["extract_started_at"] == T1.isoformat()


def test_a_failed_extract_keeps_the_old_pair(tmp_path):
    h = Harness(tmp_path, {"ev": TableSpec(primary_key="id", cursor="ts", cursor_cap="now")}, _rows())
    h.run(now=T1)

    def boom(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("extract failed")

    h.pipeline.extract = boom
    with pytest.raises(RuntimeError):
        h.run(now=T2)
    h.pipeline.__dict__.pop("extract", None)
    assert _resource_state(h.pipeline)["extract_started_at"] == T1.isoformat()
    fresh = h.new_pipeline("pd_fresh")
    fresh.sync_destination()
    assert _resource_state(fresh)["extract_started_at"] == T1.isoformat()
    assert h.stored(fresh)["last_value"].year == 2099


def test_a_pending_package_is_loaded_with_its_own_pair(tmp_path):
    h = Harness(tmp_path, {"ev": TableSpec(primary_key="id", cursor="ts", cursor_cap="now")}, _rows())

    def boom(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("load failed")

    h.pipeline.load = boom
    with pytest.raises(RuntimeError):
        h.run(now=T1)
    h.pipeline.__dict__.pop("load", None)
    h.pipeline.load()  # the pending package, outside any later run
    fresh = h.new_pipeline("pd_fresh")
    fresh.sync_destination()
    assert _resource_state(fresh)["extract_started_at"] == T1.isoformat()
    assert h.stored(fresh)["last_value"].year == 2099


def _key_columns(pipeline) -> List[str]:
    columns = pipeline.default_schema.tables["ev"]["columns"]
    return [name for name, hint in columns.items() if hint.get("primary_key")]


def test_a_new_window_table_keeps_its_key_hint_in_the_schema(tmp_path):
    h = Harness(tmp_path, {"ev": _window_spec()}, _rows()[:3])
    h.run()
    assert _key_columns(h.pipeline) == ["id"]


def test_switching_an_existing_table_to_window_changes_no_schema_hint(tmp_path):
    h = Harness(tmp_path, {"ev": TableSpec(primary_key="id", cursor="ts")}, _rows()[:3])
    h.run()
    version = h.pipeline.default_schema.version
    h.set_specs({"ev": _window_spec()})
    h.run()
    assert _key_columns(h.pipeline) == ["id"]
    assert h.pipeline.default_schema.version == version


def test_the_window_start_is_the_lower_bound_the_query_used(tmp_path):
    import sqlalchemy as sa

    spec = _window_spec(cursor_cap="now", lookback_days=2)
    h = Harness(tmp_path, {"ev": spec}, _rows())
    h.run(now=T1)
    h.sql(_BETWEEN)
    seen: Dict[str, Any] = {}
    import dag_tools.asset_wrappers.window_load as wl

    real = wl._delete_window

    def record(pipeline, source, targets):
        seen["start"] = targets[0].window_start
        return real(pipeline, source, targets)

    queries: List[Any] = []

    def capture(conn, cursor, statement, parameters, context, executemany):
        if "FROM ev" in statement.upper().replace("\n", " ").replace('"', "") or "ev" in statement:
            queries.append(parameters)

    wl._delete_window = record
    sa.event.listen(sa.engine.Engine, "before_cursor_execute", capture)
    try:
        h.run(now=T2)
    finally:
        wl._delete_window = real
        sa.event.remove(sa.engine.Engine, "before_cursor_execute", capture)
    # Extraction time T1 (May 4) minus two days.
    assert seen["start"].replace(tzinfo=None) == dt.datetime(2024, 5, 2)
    assert any("2024-05-02 00:00:00" in str(p) for p in queries)
    assert h.ids() == [1, 2, 3, 4, 5]


def _window_spec(**extra: Any) -> TableSpec:
    return TableSpec(primary_key="id", cursor="ts", load="window", **extra)


def test_window_removes_a_row_deleted_at_the_source_and_keeps_earlier_rows(tmp_path):
    rows = [(i, f"2024-05-{i:02d}", _ts(i), 0) for i in (1, 2, 3, 4, 5)]
    h = Harness(tmp_path, {"ev": _window_spec(lookback_days=2)}, rows)
    h.run()
    assert h.ids() == [1, 2, 3, 4, 5]
    # Window starts two days before the stored cursor (May 5): May 3.
    h.sql("delete from ev where id in (1, 4)")
    h.sql("insert into ev values (6, '2024-05-06', '2024-05-06 00:00:00.000000', 0)")
    h.run()
    # id 4 was inside the window and is gone; id 1 was before it and stays.
    assert h.ids() == [1, 2, 3, 5, 6]


def test_window_does_not_duplicate_the_rows_it_rereads(tmp_path):
    h = Harness(tmp_path, {"ev": _window_spec(lookback_days=2)}, _rows()[:3])
    h.run()
    h.run()
    h.run()
    assert h.ids() == [1, 2, 3]


def test_with_dedup_on_the_boundary_rows_are_lost(tmp_path):
    """The control: the same replace with dlt's own dedup left on."""
    rows = [(i, f"2024-05-{i:02d}", _ts(i), 0) for i in (1, 2, 3)]
    h = Harness(tmp_path, {"ev": _window_spec()}, rows)
    h.adapter = False  # dedup left on
    h.run()
    h.run()
    # The delete removed the boundary row; dlt then dropped it as already loaded.
    assert h.ids() == [1, 2]


def test_window_dedup_off_keeps_the_boundary_row(tmp_path):
    rows = [(i, f"2024-05-{i:02d}", _ts(i), 0) for i in (1, 2, 3)]
    h = Harness(tmp_path, {"ev": _window_spec()}, rows)
    h.run()
    h.run()
    assert h.ids() == [1, 2, 3]


def test_the_delete_sits_between_normalize_and_load(tmp_path):
    rows = [(i, f"2024-05-{i:02d}", _ts(i), 0) for i in (1, 2, 3)]
    h = Harness(tmp_path, {"ev": _window_spec()}, rows)
    h.run()
    events: List[str] = []
    source = h.source()
    pipeline = h.pipeline
    real_normalize, real_load = pipeline.normalize, pipeline.load
    pipeline.normalize = lambda *a, **k: (events.append("normalize"), real_normalize(*a, **k))[1]
    pipeline.load = lambda *a, **k: (events.append("load"), real_load(*a, **k))[1]
    import dag_tools.asset_wrappers.window_load as wl

    real_delete = wl._delete_window
    wl._delete_window = lambda *a, **k: (events.append("delete"), real_delete(*a, **k))[1]
    try:
        with window_run(pipeline, source, h.settings, now=NOW):
            pipeline.run(source)
    finally:
        wl._delete_window = real_delete
        pipeline.__dict__.pop("normalize", None)
        pipeline.__dict__.pop("load", None)
    assert events.index("normalize") < events.index("delete") < events.index("load")


def test_a_failed_extract_deletes_nothing_and_the_hooks_are_removed(tmp_path):
    rows = [(i, f"2024-05-{i:02d}", _ts(i), 0) for i in (1, 2, 3)]
    h = Harness(tmp_path, {"ev": _window_spec()}, rows)
    h.run()
    h.sql("drop table ev")
    with pytest.raises(Exception):
        h.run()
    assert h.ids() == [1, 2, 3]
    assert "extract" not in h.pipeline.__dict__ and "load" not in h.pipeline.__dict__


def test_the_delete_is_skipped_when_the_table_does_not_exist(tmp_path):
    h = Harness(tmp_path, {"ev": _window_spec()}, _rows()[:3])
    target = WindowTarget("ev", "ts", dt.datetime(2024, 1, 1), None)
    h.pipeline.run([{"x": 1}], table_name="other")  # a dataset, but no table ev
    _delete_window(h.pipeline, h.source(), [target])  # must not raise


def test_a_second_run_on_the_pipeline_does_not_delete(tmp_path):
    """A run record written by the same pipeline object after the data run."""
    rows = [(i, f"2024-05-{i:02d}", _ts(i), 0) for i in (1, 2, 3)]
    h = Harness(tmp_path, {"ev": _window_spec()}, rows)
    h.run()
    source = h.source()
    with window_run(h.pipeline, source, h.settings, now=NOW):
        h.pipeline.run(source)
        h.sql("delete from ev where id = 3")
        h.pipeline.run([{"run": 1}], table_name="runs")
    assert h.ids() == [1, 2, 3]


# ------------------------------------------------------------ the look-back


def _count(h: Harness) -> int:
    with h.pipeline.sql_client() as client:
        return client.execute_sql("select count(*) from ds.ev")[0][0]


def _read_on_last_run(h: Harness) -> int:
    """Rows the last run extracted, which is what the look-back re-read."""
    return h.pipeline.last_trace.last_normalize_info.row_counts["ev"]


def test_lookback_rereads_rows_on_a_datetime_cursor(tmp_path):
    spec = TableSpec(primary_key="id", cursor="ts", lookback_days=1)
    h = Harness(tmp_path, {"ev": spec}, _rows()[:3])
    h.run()
    h.run()
    # Rows in the last day (May 2 and 3) are read again and merged on the key.
    assert _read_on_last_run(h) == 2
    assert _count(h) == 3


def test_lookback_rereads_rows_on_a_date_cursor(tmp_path):
    spec = TableSpec(primary_key="id", cursor="d", lookback_days=1)
    h = Harness(tmp_path, {"ev": spec}, _rows()[:3])
    h.run()
    h.run()
    assert _read_on_last_run(h) == 2
    assert _count(h) == 3


def test_lookback_on_an_integer_cursor_is_refused_naming_table_and_column(tmp_path):
    spec = TableSpec(primary_key="id", cursor="n", lookback_days=1)
    h = Harness(tmp_path, {"ev": spec}, _rows()[:3])
    with pytest.raises(Exception) as error:
        h.run()
    chain, text = error.value, ""
    while chain is not None:
        text += str(chain)
        chain = chain.__cause__
    assert "lookback_days" in text and "'ev'" in text and "'n'" in text


def test_a_fractional_look_back_on_a_date_column_is_refused_naming_table_and_column(tmp_path):
    spec = TableSpec(primary_key="id", cursor="d", lookback_days=1.5)
    h = Harness(tmp_path, {"ev": spec}, _rows()[:3])
    with pytest.raises(Exception) as error:
        h.run()
    chain, text = error.value, ""
    while chain is not None:
        text += str(chain)
        chain = chain.__cause__
    assert "'ev'" in text and "'d'" in text and "whole number" in text


def test_a_whole_float_look_back_on_a_date_column_is_accepted(tmp_path):
    h = Harness(tmp_path, {"ev": TableSpec(primary_key="id", cursor="d", lookback_days=1.0)}, _rows()[:3])
    h.run()
    h.run()
    assert _read_on_last_run(h) == 2
    assert _count(h) == 3


def test_a_fractional_look_back_on_a_datetime_column_is_accepted(tmp_path):
    h = Harness(tmp_path, {"ev": TableSpec(primary_key="id", cursor="ts", lookback_days=1.5)}, _rows()[:3])
    h.run()
    h.run()
    assert _read_on_last_run(h) == 2  # the start is May 1 12:00, so May 2 and 3 are read again
    assert _count(h) == 3


REREADS = [({"cursor_cap": "now"}, "cursor_cap"), ({"lookback_days": 1}, "lookback_days")]


@pytest.mark.parametrize("setting,key", REREADS, ids=["cursor_cap", "lookback_days"])
@pytest.mark.parametrize("hints,pipeline_wd", [
    ({}, None),
    ({"t": {"write_disposition": "append"}}, "merge"),
    ({}, "append"),
])
def test_a_setting_that_rereads_rows_on_an_appending_table_is_refused(setting, key, hints, pipeline_wd):
    specs = {"t": TableSpec(primary_key="id", cursor="ts", **setting)}
    with pytest.raises(ValueError, match=rf"'t'.*{key}.*loaded twice.*merge.*load: window"):
        build_incremental_settings(specs, hints, pipeline_wd)


def test_the_cap_and_a_look_back_together_on_an_appending_table_are_refused():
    specs = {"t": TableSpec(primary_key="id", cursor="ts", cursor_cap="now", lookback_days=1)}
    with pytest.raises(ValueError, match=r"'t'.*cursor_cap.*merge.*load: window"):
        build_incremental_settings(specs, {}, None)


@pytest.mark.parametrize("hints,pipeline_wd,load", [
    ({"t": {"write_disposition": "merge"}}, None, None),
    ({"t": {"write_disposition": {"disposition": "merge", "strategy": "delete-insert"}}}, None, None),
    ({}, "merge", None),
    ({}, None, "window"),
])
@pytest.mark.parametrize("setting,key", REREADS, ids=["cursor_cap", "lookback_days"])
def test_a_setting_that_rereads_rows_is_accepted_with_a_merge_or_a_window(setting, key, hints, pipeline_wd, load):
    specs = {"t": TableSpec(primary_key="id", cursor="ts", load=load, **setting)}
    assert "t" in build_incremental_settings(specs, hints, pipeline_wd)


# ----------------------------------------- a load that fails after the delete


@pytest.mark.parametrize("fresh_pipeline", [True, False], ids=["fresh-object", "same-object"])
def test_a_load_that_fails_after_the_delete_is_repaired_by_the_next_run(tmp_path, fresh_pipeline):
    import dag_tools.asset_wrappers.window_load as wl

    rows = [(i, f"2024-05-{i:02d}", _ts(i), 0) for i in (1, 2, 3, 4, 5)]
    h = Harness(tmp_path, {"ev": _window_spec(lookback_days=2)}, rows)
    h.run()
    assert h.ids() == [1, 2, 3, 4, 5]
    h.sql("insert into ev values (6, '2024-05-06', '2024-05-06 00:00:00.000000', 0)")

    events: List[str] = []
    real_delete = wl._delete_window
    wl._delete_window = lambda *a, **k: (events.append("delete"), real_delete(*a, **k))[1]

    def failing_load(*args: Any, **kwargs: Any) -> None:
        events.append("load-failed")
        raise RuntimeError("load failed")

    try:
        # Run 1: extract succeeds, the delete fires, then the load raises.
        h.pipeline.load = failing_load
        with pytest.raises(RuntimeError, match="load failed"):
            h.run()
        assert events == ["delete", "load-failed"]
        # The window (May 3 on) is deleted and nothing replaced it.
        assert h.ids() == [1, 2]

        # Run 2: loads the pending package only, with no delete and no new extract.
        events.clear()
        real_load = dlt.Pipeline.load

        def recording_load(self, *args: Any, **kwargs: Any) -> Any:
            events.append("load")
            return real_load(self, *args, **kwargs)

        dlt.Pipeline.load = recording_load
        try:
            if fresh_pipeline:
                h.pipeline = h.new_pipeline("pd")  # same working folder, so same pending package
            h.run()
        finally:
            dlt.Pipeline.load = real_load
    finally:
        wl._delete_window = real_delete
    # dlt's run() loads a pending package INSTEAD of extracting what it was given, so
    # run 2 is a plain load of run 1's package: no delete (its extract never armed one),
    # no new extract, and run 1's rows (the window and row 6) arrive exactly once.
    assert events == ["load"]
    assert h.ids() == [1, 2, 3, 4, 5, 6]
    assert _count(h) == 6

    # Run 3 is the first run that reads the source again: its window is deleted and
    # re-read as usual, and the table equals the source with no duplicates.
    h.sql("delete from ev where id = 4")
    events.clear()
    wl._delete_window = lambda *a, **k: (events.append("delete"), real_delete(*a, **k))[1]
    try:
        h.run()
    finally:
        wl._delete_window = real_delete
    assert events == ["delete"]
    assert h.ids() == [1, 2, 3, 5, 6]
    assert _count(h) == 5
