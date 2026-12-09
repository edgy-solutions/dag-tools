"""The ``lance`` dlt source kind, on the depot document-tables example.

The depot component writes ``<uri>/<table>.lance`` datasets; a lance pipeline reads them back
and lands them through dlt (DuckDB here). Upstream mode needs Dagster 1.12.3+ (a load context
that builds another component); the refusal on older versions is tested on every version.
"""
from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any, Dict, List, Optional

import pytest

pytest.importorskip("lance")
pytest.importorskip("dlt")
pytest.importorskip("duckdb")
pytest.importorskip("yaml")

import dagster as dg  # noqa: E402
import yaml  # noqa: E402

from dag_tools.asset_wrappers.sources import lance as lance_kind  # noqa: E402
from dag_tools.asset_wrappers.source_kinds import LEGACY, resolve_source_kind  # noqa: E402
from dag_tools_tests import documents_synthetic as syn  # noqa: E402
from dag_tools_tests._lance_source_helpers import HAS_BUILD_DEFS, Depot, chain_text  # noqa: E402

needs_build_defs = pytest.mark.skipif(not HAS_BUILD_DEFS, reason="needs Dagster 1.12.3 or newer")
UP = {"type": "lance", "upstream": {"component": "doc"}}
ALL = ["loads", "parcels", "scans", "photos"]
# no initial_value: dlt cannot coerce a string start value to an arrow timestamp column
CURSOR = {"incremental": {"cursor_path": "ingested_at"}}
OPEN_CURSOR = {"incremental": {"cursor_path": "ingested_at", "range_start": "open"}}


@pytest.fixture
def depot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Depot:
    return Depot(tmp_path, monkeypatch)


def _upstream(depot: Depot, pipelines: Dict[str, Any], doc: Optional[Dict[str, Any]] = None) -> Depot:
    depot.write_doc(**(doc or {}))
    depot.write_lance(dict(UP), {"p": pipelines})
    return depot


def _load_failure(depot: Depot) -> str:
    with pytest.raises(Exception) as caught:
        depot.load()
    return chain_text(caught.value)


def _run_failure_text(result: Any) -> str:
    return " ".join(e.event_specific_data.error.to_string() for e in result.get_step_failure_events())


def _materializations(result: Any) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    for event in result.get_asset_materialization_events():
        m = event.step_materialization_data.materialization
        out[m.asset_key.path[-1]] = {k: v.value for k, v in m.metadata.items()}
    return out


@pytest.fixture
def spy(monkeypatch: pytest.MonkeyPatch) -> List[int]:
    """Rows the scanner yielded: ``_scan_batches`` is the single iteration point of the kind."""
    seen: List[int] = []
    original = lance_kind._scan_batches

    def counting(scanner: Any) -> Any:
        for batch in original(scanner):
            seen.append(batch.num_rows)
            yield batch

    monkeypatch.setattr(lance_kind, "_scan_batches", counting)
    return seen


# ------------------------------------------------------------------ the happy path
@needs_build_defs
def test_the_depot_loads_with_counts_and_values_and_metadata(depot: Depot) -> None:
    depot.add_bundle("2026-03_depot-a")
    _upstream(depot, {"sources": ALL})
    defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    result = depot.load_lance(defs)
    assert result.success
    counts = {t: depot.query(f"select count(*) from raw.{t}")[0][0] for t in ALL}
    assert counts == {"loads": 2, "parcels": 3, "scans": 5, "photos": 3}
    assert depot.query("select manifest_id from raw.loads order by 1") == [("M1",), ("M2",)]
    assert depot.query("select weight from raw.parcels where parcel_id='P1'") == [(2.5,)]
    meta = _materializations(result)
    assert meta["scans"]["lance/rows_read"] == 5
    assert isinstance(meta["scans"]["lance/version"], int)


@needs_build_defs
def test_the_lane_column_arrives_as_an_integer_and_nested_columns_as_json(depot: Depot) -> None:
    depot.add_bundle("2026-03_depot-a")
    _upstream(depot, {"sources": ["scans"]})
    defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    depot.load_lance(defs)
    types = dict(depot.query(
        "select column_name, data_type from information_schema.columns "
        "where table_schema='raw' and table_name='scans'"
    ))
    assert types["lane"] == "INTEGER"
    assert types["readings"] == "JSON" and types["item_skus"] == "JSON"
    (readings,) = depot.query("select readings from raw.scans where scan_id='S1' and parcel_id='P1'")
    assert [r["kind"] for r in json.loads(readings[0])] == ["temp", "humidity"]


# ------------------------------------------------------------------ incremental
@needs_build_defs
def test_a_second_run_reads_no_rows_and_a_new_bundle_loads_only_its_rows(
    depot: Depot, spy: List[int]
) -> None:
    depot.add_bundle("2026-03_depot-a")
    depot.add_bundle("2026-04_depot-b")
    _upstream(depot, {"sources": ["loads", "scans"], "hints": {"loads": OPEN_CURSOR, "scans": OPEN_CURSOR}})
    defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    depot.load_lance(defs)
    assert sum(spy) == 7
    spy.clear()
    depot.load_lance(defs)
    assert sum(spy) == 0, "the cursor is in the scanner filter: a second run reads nothing"
    assert depot.query("select count(*) from raw.scans") == [(5,)]
    depot.ingest(defs, "2026-04_depot-b")
    spy.clear()
    depot.load_lance(defs)
    assert sum(spy) == 7
    assert depot.query("select count(*) from raw.scans") == [(10,)]
    assert depot.query("select count(distinct source_bundle) from raw.loads") == [(2,)]


@needs_build_defs
def test_a_reingested_bundle_replaces_its_rows_with_a_merge_on_source_bundle(depot: Depot) -> None:
    folder = depot.add_bundle("2026-03_depot-a")
    _upstream(depot, {"sources": ["loads"], "hints": {
        "loads": {"write_disposition": "merge", "merge_key": ["source_bundle"]},
    }})
    defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    depot.load_lance(defs)
    assert depot.query("select count(*) from raw.loads") == [(2,)]
    (folder / "manifest_m2.xml").unlink()
    depot.ingest(defs, "2026-03_depot-a")
    depot.load_lance(defs)
    assert depot.query("select manifest_id from raw.loads") == [("M1",)]


# ------------------------------------------------------------------ blobs
@needs_build_defs
def test_blobs_are_left_out_by_default_and_the_run_says_so(
    depot: Depot, caplog: pytest.LogCaptureFixture
) -> None:
    depot.add_bundle("2026-03_depot-a")
    _upstream(depot, {"sources": ["photos"]})
    defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    with caplog.at_level(logging.INFO):
        depot.load_lance(defs)
    cols = [r[0] for r in depot.query(
        "select column_name from information_schema.columns where table_schema='raw' and table_name='photos'")]
    assert "image" not in cols
    assert any("image" in r.getMessage() and "photos" in r.getMessage() for r in caplog.records)


@needs_build_defs
def test_include_blobs_loads_the_written_bytes(depot: Depot) -> None:
    depot.add_bundle("2026-03_depot-a")
    _upstream(depot, {"sources": ["photos"], "include_blobs": {"photos": ["image"]}})
    defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    assert depot.load_lance(defs).success
    stored = [bytes(r[0]) for r in depot.query("select image from raw.photos where image is not null")]
    written = {v for k, v in syn.bundle_files().items() if k.endswith(".png")}
    assert stored and all(b in written for b in stored)


# ------------------------------------------------------------------ shared dataset
@needs_build_defs
def test_an_into_dataset_shared_by_two_tables_is_read_under_its_own_name(depot: Depot) -> None:
    depot.add_bundle("2026-03_depot-a")
    mapping = json.loads(json.dumps(syn.MAPPING))
    mapping["tables"]["scans_late"] = {**mapping["tables"]["scans"], "into": "scans"}
    depot.write_doc(mapping=mapping)
    depot.write_lance(dict(UP), {"p": {"sources": ["scans"]}})
    defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    assert depot.load_lance(defs).success
    assert depot.query("select count(*) from raw.scans")[0][0] >= 5


# ------------------------------------------------------------------ the tree
@needs_build_defs
def test_the_assets_depend_on_the_document_assets_and_run_in_their_write_pool(depot: Depot) -> None:
    from dag_tools.components.document_tables.component import pool_for, resolve_destination

    depot.add_bundle("2026-03_depot-a")
    _upstream(depot, {"sources": ["loads", "scans"]})
    defs = depot.load()
    uri, _ = resolve_destination({"uri": "../../../out"}, str(depot.components / "doc"))
    lance = depot.lance_assets(defs)
    assert lance
    doc_keys = {k for a in defs.assets if isinstance(a, dg.AssetsDefinition) and a not in lance for k in a.keys}
    for a in lance:
        for key, deps in a.asset_deps.items():
            assert deps and set(deps) <= doc_keys, (key, deps)
        assert getattr(a.op, "pool", None) == pool_for(uri)
        assert all(s.automation_condition is None for s in a.specs)


def test_lance_carries_no_automation_condition_and_sql_stays_eager() -> None:
    import inspect

    from dag_tools.asset_wrappers.dlt_assets_factory import CustomDagsterDltTranslator

    assert inspect.signature(CustomDagsterDltTranslator.__init__).parameters["automation"].default is True
    assert resolve_source_kind({"type": "lance"}).eager_automation is False
    assert LEGACY.eager_automation is True


@needs_build_defs
def test_a_pipeline_schedule_and_a_schedule_component_select_lance_assets(depot: Depot) -> None:
    from dag_tools.components.schedule import ScheduleComponent

    depot.add_bundle("2026-03_depot-a")
    _upstream(depot, {"sources": ["loads"], "schedule": {"cron": "0 * * * *"}})
    defs = depot.load()
    assert "p_schedule" in {s.name for s in defs.schedules or []}
    key = next(iter(depot.lance_assets(defs)[0].keys))
    built = ScheduleComponent(
        timezone="UTC",
        schedules=[{"name": "nightly", "cron": "0 3 * * *", "select": {"keys": [key.to_user_string()]}}]
    ).build_defs(None)
    assert [s.name for s in built.schedules] == ["nightly_schedule"]


# ------------------------------------------------------------------ refusals
@needs_build_defs
@pytest.mark.parametrize("field,value", [("uri", "somewhere"), ("storage_options", {"a": "b"})])
def test_a_login_beside_upstream_is_refused(depot: Depot, field: str, value: Any) -> None:
    depot.write_doc()
    depot.write_lance({**UP, field: value}, {"p": {"sources": ["loads"]}})
    assert field in _load_failure(depot)


@needs_build_defs
@pytest.mark.parametrize("extra", [{"pool": "mine"}, {"source_keys": ["a/b"]}])
def test_pool_and_source_keys_beside_upstream_are_refused(depot: Depot, extra: Dict[str, Any]) -> None:
    depot.write_doc()
    depot.write_lance(dict(UP), {"p": {"sources": ["loads"], **extra}})
    assert next(iter(extra)) in _load_failure(depot)


@needs_build_defs
def test_an_upstream_that_is_not_a_document_tables_component_is_refused(depot: Depot) -> None:
    depot.write_doc()
    depot.write_lance({"type": "lance", "upstream": {"component": "wh2"}}, {"p": {"sources": ["loads"]}})
    depot.write("wh2", {"type": "dag_tools.components.dlt_pipeline.DltPipelineComponent", "attributes": {
        "source_config": {"type": "lance", "uri": str(depot.out)}, "dest_config": depot.dest_config(),
        "pipelines": {"q": {"sources": ["loads"]}}}})
    assert "DocumentTablesComponent" in _load_failure(depot)


@needs_build_defs
def test_a_dataset_the_upstream_did_not_write_is_refused(depot: Depot) -> None:
    _upstream(depot, {"sources": ["nope"]})
    text = _load_failure(depot)
    assert "nope" in text and "did not write" in text


@needs_build_defs
def test_the_upstream_shape_is_component_only(depot: Depot) -> None:
    depot.write_doc()
    depot.write_lance({"type": "lance", "upstream": {"component": "doc", "table": "x"}},
                      {"p": {"sources": ["loads"]}})
    assert "upstream" in _load_failure(depot)


@needs_build_defs
def test_write_concurrency_above_one_with_a_cursor_is_refused_and_without_one_loads(depot: Depot) -> None:
    depot.add_bundle("2026-03_depot-a")
    _upstream(depot, {"sources": ["loads"], "hints": {"loads": CURSOR}}, doc={"write_concurrency": 2})
    text = _load_failure(depot)
    assert "write_concurrency" in text and "cursor" in text
    depot.write_lance(dict(UP), {"p": {"sources": ["loads"]}})
    defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    assert depot.load_lance(defs).success
    assert depot.query("select count(*) from raw.loads") == [(2,)]


@pytest.mark.parametrize("key,value", [("row_filters", {"loads": "x"}), ("query_callback", "a.b:c")])
def test_row_filters_and_the_query_callback_are_refused_for_lance(depot: Depot, key: str, value: Any) -> None:
    depot.write_lance({"type": "lance", "uri": str(depot.out)}, {"p": {"sources": ["loads"], key: value}})
    assert key in _load_failure(depot)


def test_include_blobs_on_another_kind_is_refused(depot: Depot) -> None:
    depot.write("wh", {"type": "dag_tools.components.dlt_pipeline.DltPipelineComponent", "attributes": {
        "source_config": {"type": "filesystem", "uri": str(depot.out)},
        "dest_config": depot.dest_config(),
        "pipelines": {"p": {"sources": ["x"], "include_blobs": {"x": ["c"]}}}}})
    assert "include_blobs" in _load_failure(depot)


def test_an_unknown_source_key_and_table_prefix_are_refused(depot: Depot) -> None:
    depot.write_lance({"type": "lance", "uri": str(depot.out), "bogus": 1}, {"p": {"sources": ["loads"]}})
    assert "bogus" in _load_failure(depot)
    depot.write_lance({"type": "lance", "uri": str(depot.out)}, {"p": {"sources": ["loads"], "table_prefix": "x_"}})
    assert "table_prefix" in _load_failure(depot)


def test_a_missing_uri_is_refused(depot: Depot) -> None:
    depot.write_lance({"type": "lance"}, {"p": {"sources": ["loads"]}})
    assert "uri" in _load_failure(depot)


@needs_build_defs
def test_include_blobs_naming_a_non_blob_column_fails_the_run(depot: Depot) -> None:
    depot.add_bundle("2026-03_depot-a")
    _upstream(depot, {"sources": ["photos"], "include_blobs": {"photos": ["parcel_id"]}})
    try:
        defs = depot.load()
    except Exception as exc:  # the early check on a dataset that already exists
        assert "parcel_id" in chain_text(exc)
        return
    depot.ingest(defs, "2026-03_depot-a")
    result = depot.load_lance(defs, raise_on_error=False)
    assert not result.success and "parcel_id" in _run_failure_text(result)


def test_a_missing_dataset_fails_the_run_naming_the_path_and_the_key(depot: Depot) -> None:
    depot.write_lance({"type": "lance", "uri": str(depot.out)}, {"p": {"sources": ["loads"]}})
    defs = depot.load()
    result = depot.load_lance(defs, raise_on_error=False)
    assert not result.success
    text = _run_failure_text(result)
    assert "loads.lance" in text and "source_config.uri" in text


def test_a_missing_pylance_names_the_lance_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    import builtins

    real = builtins.__import__

    def refuse(name: str, *a: Any, **k: Any) -> Any:
        if name == "lance":
            raise ImportError("no lance")
        return real(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", refuse)
    with pytest.raises(ValueError) as caught:
        lance_kind._lance()
    # The distribution is edgy-dag-tools and the extra is lance; "dag-tools[documents]" sent readers astray.
    assert 'pip install "edgy-dag-tools[lance]"' in str(caught.value)
    assert "documents" not in str(caught.value)


@pytest.mark.skipif(HAS_BUILD_DEFS, reason="older Dagster only")
def test_upstream_is_refused_by_name_on_a_dagster_without_build_defs(depot: Depot) -> None:
    depot.write_doc()
    depot.write_lance(dict(UP), {"p": {"sources": ["loads"]}})
    assert "1.12.3" in _load_failure(depot)


# ------------------------------------------------------------------ literals
def test_literals_render_by_type_and_refuse_the_rest() -> None:
    import datetime as dt

    import pyarrow as pa

    utc = pa.timestamp("us", tz="UTC")
    when = dt.datetime(2026, 3, 1, 8, 0, tzinfo=dt.timezone.utc)
    assert lance_kind.literal("c", utc, when).startswith("timestamp '2026-03-01")
    assert lance_kind.literal("c", pa.int32(), 7) == "7"
    assert lance_kind.literal("c", pa.string(), "it's") == "'it''s'"
    assert lance_kind.literal("c", pa.date32(), dt.date(2026, 3, 1)).startswith("date '2026-03-01")
    for bad in (pa.timestamp("us", tz="Europe/Paris"), pa.date64(), pa.float64(), pa.bool_()):
        with pytest.raises(ValueError, match="'c'"):
            lance_kind.literal("c", bad, when)


# ------------------------------------------------------------------ dagtools dlt run
def _cli_defs(depot: Depot, upstream: bool) -> Path:
    root = depot.tmp / "defs"
    (root / "doc").mkdir(parents=True)
    (root / "wh").mkdir(parents=True)
    doc = {"type": "dag_tools.DocumentTablesComponent",
           "attributes": depot.doc_attrs(destination={"uri": str(depot.out)})}
    (root / "doc" / "defs.yaml").write_text(yaml.safe_dump(doc))
    source = dict(UP) if upstream else {"type": "lance", "uri": str(depot.out)}
    wh = {"type": "dag_tools.components.dlt_pipeline.DltPipelineComponent", "attributes": {
        "source_config": source, "dest_config": depot.dest_config(),
        "pipelines": {"p": {"sources": ["loads", "scans"]}}}}
    (root / "wh" / "defs.yaml").write_text(yaml.safe_dump(wh))
    return root


@pytest.mark.parametrize("upstream", [False, pytest.param(True, marks=needs_build_defs)])
def test_dagtools_dlt_run_loads_lance_into_a_local_duckdb(depot: Depot, upstream: bool) -> None:
    pytest.importorskip("typer")
    from typer.testing import CliRunner

    from dag_tools.qual.cli import app

    depot.add_bundle("2026-03_depot-a")
    depot.write_doc(destination={"uri": str(depot.out)})
    defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    root = _cli_defs(depot, upstream)
    target = depot.tmp / "dev.duckdb"
    result = CliRunner().invoke(app, [
        "dlt", "run", "--defs", str(root / "wh" / "defs.yaml"), "--defs-root", str(root),
        "--destination", str(target)])
    assert result.exit_code == 0, result.output
    import duckdb

    con = duckdb.connect(str(target), read_only=True)
    try:
        names = {r[0] for r in con.execute(
            "select table_name from information_schema.tables where table_schema='raw' and table_name in ('loads','scans')").fetchall()}
        assert names == {"loads", "scans"}
        assert con.execute("select count(*) from raw.scans").fetchone()[0] == 5
    finally:
        con.close()


def test_the_cursor_filter_mirrors_the_range_and_honours_the_initial_and_end_values() -> None:
    import datetime as dt
    from types import SimpleNamespace as NS

    import pyarrow as pa

    utc = pa.timestamp("us", tz="UTC")
    start = dt.datetime(2026, 3, 1, tzinfo=dt.timezone.utc)
    end = dt.datetime(2026, 4, 1, tzinfo=dt.timezone.utc)
    cursor = NS(start_value=start, end_value=end, range_start="open", range_end="open")
    text = lance_kind.cursor_filter("ingested_at", utc, cursor)
    assert "ingested_at > timestamp '2026-03-01" in text and "ingested_at < timestamp '2026-04-01" in text
    closed = NS(start_value=start, end_value=end, range_start="closed", range_end="closed")
    text = lance_kind.cursor_filter("ingested_at", utc, closed)
    assert ">= timestamp" in text and "<= timestamp" in text
    assert lance_kind.cursor_filter("ingested_at", utc, NS(start_value=None, end_value=None)) is None


# ------------------------------------------------------------------ the cursor index
def _maintain(defs: Any) -> None:
    with dg.instance_for_test() as instance:
        assert defs.get_job_def("depot_maintenance").execute_in_process(instance=instance).success


def _cursor_run(depot: Depot, hint: Dict[str, Any], caplog: pytest.LogCaptureFixture) -> Dict[str, Any]:
    with caplog.at_level(logging.INFO):
        result = depot.load_lance(depot.defs)
    return _materializations(result)["scans"]


@pytest.mark.parametrize("hint", [OPEN_CURSOR, CURSOR], ids=["range_start_open", "range_start_default_open"])
@needs_build_defs
def test_the_cursor_filter_says_whether_it_used_the_scalar_index(
    depot: Depot, hint: Dict[str, Any], caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    depot.add_bundle("2026-03_depot-a")
    depot.add_bundle("2026-04_depot-b")
    _upstream(
        depot, {"sources": ["scans"], "hints": {"scans": hint}},
        doc={"maintenance": {"index_columns": ["ingested_at"], "cron": "0 3 * * *"}},
    )
    defs = depot.defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    first = _cursor_run(depot, hint, caplog)
    assert "lance/cursor_index" not in first, "no bound yet, so no filter was pushed down"
    caplog.clear()
    second = _cursor_run(depot, hint, caplog)
    assert second["lance/cursor_index"] == "not used"
    text = caplog.text
    assert "lance table 'scans': cursor filter on 'ingested_at' did not use a scalar index" in text
    assert "maintenance.index_columns" in text

    _maintain(defs)
    depot.ingest(defs, "2026-04_depot-b")
    plans: List[str] = []
    from lance.dataset import LanceScanner

    real = LanceScanner.explain_plan

    def recording(self: Any, *a: Any, **kw: Any) -> str:
        plans.append(real(self, *a, **kw))
        return plans[-1]

    monkeypatch.setattr(LanceScanner, "explain_plan", recording)
    caplog.clear()
    third = _cursor_run(depot, hint, caplog)
    assert third["lance/cursor_index"] == "used"
    assert "lance table 'scans': cursor filter on 'ingested_at' used the scalar index" in caplog.text
    assert plans and all("ScalarIndexQuery" in p for p in plans)


@needs_build_defs
def test_a_plan_that_cannot_be_read_is_unknown_and_the_rows_still_load(
    depot: Depot, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    from lance.dataset import LanceScanner

    depot.add_bundle("2026-03_depot-a")
    depot.add_bundle("2026-04_depot-b")
    _upstream(depot, {"sources": ["scans"], "hints": {"scans": OPEN_CURSOR}})
    defs = depot.defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    depot.load_lance(defs)

    def refuse(self: Any, *a: Any, **kw: Any) -> str:
        raise RuntimeError("no plan")

    monkeypatch.setattr(LanceScanner, "explain_plan", refuse)
    depot.ingest(defs, "2026-04_depot-b")
    meta = _cursor_run(depot, OPEN_CURSOR, caplog)
    assert meta["lance/cursor_index"] == "unknown"
    assert depot.query("select count(*) from raw.scans") == [(10,)]


# ------------------------------------------------------------------ load warnings for a cursor read
@needs_build_defs
def test_a_cursor_column_the_upstream_does_not_index_and_no_cron_are_warned_not_refused(
    depot: Depot, caplog: pytest.LogCaptureFixture
) -> None:
    depot.add_bundle("2026-03_depot-a")
    _upstream(depot, {"sources": ["scans"], "hints": {"scans": CURSOR}})
    with caplog.at_level(logging.WARNING):
        depot.load()
    text = caplog.text
    assert "'ingested_at'" in text and "maintenance.index_columns: [ingested_at]" in text
    assert "pipeline 'p'" in text and "'doc'" in text
    assert "maintenance.cron" in text


@needs_build_defs
def test_an_indexed_cursor_and_a_scheduled_upstream_load_without_warnings(
    depot: Depot, caplog: pytest.LogCaptureFixture
) -> None:
    depot.add_bundle("2026-03_depot-a")
    _upstream(
        depot, {"sources": ["scans"], "hints": {"scans": CURSOR}},
        doc={"maintenance": {"index_columns": ["ingested_at"], "cron": "0 3 * * *"}},
    )
    with caplog.at_level(logging.WARNING):
        depot.load()
    assert "index_columns" not in caplog.text and "maintenance.cron" not in caplog.text


@needs_build_defs
def test_a_pipeline_without_a_cursor_gets_no_index_warning(depot: Depot, caplog: pytest.LogCaptureFixture) -> None:
    depot.add_bundle("2026-03_depot-a")
    _upstream(depot, {"sources": ["scans"]})
    with caplog.at_level(logging.WARNING):
        depot.load()
    assert "index_columns" not in caplog.text and "maintenance.cron" not in caplog.text


# ------------------------------------------------------------------ range_start on the bundle stamp
def _hash_counts(depot: Depot) -> List[int]:
    """Every ``unique_hashes`` list found in the saved pipeline state, as lengths."""
    found: List[int] = []

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            for key, value in node.items():
                if key == "unique_hashes":
                    found.append(len(value))
                else:
                    walk(value)

    for path in (depot.tmp / "dlt_data").rglob("state.json"):
        walk(json.loads(path.read_text()))
    return found


def _stamp_run_twice(depot: Depot, spy: List[int], hint: Dict[str, Any], standalone: bool = False) -> int:
    depot.add_bundle("2026-03_depot-a")
    if standalone:
        depot.write_doc(destination={"uri": str(depot.out)})
        depot.write_lance({"type": "lance", "uri": str(depot.out)}, {"p": {"sources": ["scans"], "hints": {"scans": hint}}})
    else:
        _upstream(depot, {"sources": ["scans"], "hints": {"scans": hint}})
    defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    depot.load_lance(defs)
    spy.clear()
    depot.load_lance(defs)
    assert depot.query("select count(*) from raw.scans") == [(5,)]
    return sum(spy)


@needs_build_defs
def test_a_cursor_on_the_stamp_with_an_upstream_defaults_to_open_and_keeps_no_hashes(
    depot: Depot, spy: List[int], caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.INFO):
        again = _stamp_run_twice(depot, spy, CURSOR)
    assert again == 0, "open: a run with no new data reads nothing"
    assert "pipeline 'p'" in caplog.text and "hints.scans.incremental.range_start" in caplog.text
    assert not any(_hash_counts(depot)), "no row hashes are kept for the resource"


def test_the_stamp_cursor_default_is_written_into_the_hint_and_leaves_other_columns_alone() -> None:
    from dag_tools.components.dlt_pipeline.lance_upstream import _open_on_the_stamp

    got = _open_on_the_stamp("p", {"hints": {"scans": CURSOR, "loads": {"incremental": {"cursor_path": "row_id"}}}})
    assert got["hints"]["scans"]["incremental"] == {"cursor_path": "ingested_at", "range_start": "open"}
    assert got["hints"]["loads"] == {"incremental": {"cursor_path": "row_id"}}
    assert CURSOR == {"incremental": {"cursor_path": "ingested_at"}}, "the input is not changed"
    explicit = {"hints": {"scans": OPEN_CURSOR}}
    assert _open_on_the_stamp("p", explicit)["hints"] == explicit["hints"]


@needs_build_defs
def test_a_table_config_cursor_on_the_stamp_with_an_upstream_defaults_to_open(
    depot: Depot, spy: List[int], caplog: pytest.LogCaptureFixture
) -> None:
    depot.add_bundle("2026-03_depot-a")
    _upstream(depot, {"sources": ["scans"], "table_config": {"scans": {"primary_key": "row_id", "cursor": "ingested_at"}}})
    defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    with caplog.at_level(logging.INFO):
        depot.load_lance(defs)
        spy.clear()
        depot.load_lance(defs)
    assert depot.query("select count(*) from raw.scans") == [(5,)]
    assert sum(spy) == 0, "open: a run with no new data reads nothing"
    assert "pipeline 'p'" in caplog.text and "table_config.scans.cursor" in caplog.text
    assert not any(_hash_counts(depot)), "no boundary keys are kept for the resource"


def test_the_table_config_spelling_is_written_as_an_explicit_open_hint() -> None:
    from dag_tools.components.dlt_pipeline.lance_upstream import _open_on_the_stamp

    attrs = {
        "table_config": {
            "scans": {"primary_key": "row_id", "cursor": "ingested_at", "initial_value": "2026-01-01T00:00:00Z"},
            "loads": {"primary_key": "row_id", "cursor": "row_id"},
            "flags": {"primary_key": "row_id", "cursor": "ingested_at"},
        },
        "hints": {"flags": OPEN_CURSOR, "loads": {"columns": {"row_id": {"nullable": False}}}},
    }
    got = _open_on_the_stamp("p", attrs)
    assert got["hints"]["scans"] == {
        "incremental": {"cursor_path": "ingested_at", "range_start": "open", "initial_value": "2026-01-01T00:00:00Z"}
    }
    assert got["hints"]["flags"] == OPEN_CURSOR, "an explicit hint wins over the table_config cursor"
    assert got["hints"]["loads"] == attrs["hints"]["loads"], "another cursor column is left alone"
    assert got["table_config"] == attrs["table_config"]
    assert "scans" not in attrs["hints"], "the input is not changed"
    closed = {**attrs, "hints": {"flags": {"incremental": {"cursor_path": "ingested_at", "range_start": "closed"}}}}
    with pytest.raises(ValueError, match=r"hints\.flags\.incremental\.range_start"):
        _open_on_the_stamp("p", closed)


@needs_build_defs
def test_an_explicit_closed_on_the_stamp_is_refused_at_load(depot: Depot) -> None:
    depot.add_bundle("2026-03_depot-a")
    closed = {"incremental": {"cursor_path": "ingested_at", "range_start": "closed"}}
    _upstream(depot, {"sources": ["scans"], "hints": {"scans": closed}})
    text = _load_failure(depot)
    assert "pipeline 'p'" in text and "hints.scans.incremental.range_start" in text
    assert "shares" in text and "open" in text and "pipeline state" in text


@needs_build_defs
def test_an_explicit_open_on_the_stamp_is_accepted(depot: Depot, spy: List[int]) -> None:
    assert _stamp_run_twice(depot, spy, OPEN_CURSOR) == 0


@needs_build_defs
def test_a_cursor_on_another_column_with_an_upstream_stays_closed(depot: Depot, spy: List[int]) -> None:
    other = {"incremental": {"cursor_path": "row_id"}}
    assert _stamp_run_twice(depot, spy, other) > 0, "closed re-reads the boundary row"


@needs_build_defs
def test_a_standalone_source_keeps_dlts_closed_default(depot: Depot, spy: List[int]) -> None:
    assert _stamp_run_twice(depot, spy, CURSOR, standalone=True) == 5, "the whole last bundle is read again"
    assert any(_hash_counts(depot))
