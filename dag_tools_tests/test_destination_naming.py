"""One destination-naming rule for every source kind.

The SQL kind and the lance kind take a table's origin from its asset key
(``.../<database>/<schema>/<table>``) and hand it to ``apply_destination_naming``; the
translator turns the written name into the asset key with ``destination_asset_key``. The
parity tests build both kinds over the same key for every destination ``get_destination``
builds and compare what each would write and how each keys it. No destination is
contacted: dlt builds destinations and sources lazily.

The end-to-end tests run the depot through DuckDB: the placeholder refusal, the origin on
the document-tables assets, and the cursor that would carry over a table rename.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Tuple

import pytest

pytest.importorskip("dlt")
pytest.importorskip("lance")
pytest.importorskip("duckdb")

import dagster as dg  # noqa: E402

from dag_tools.asset_wrappers import dlt_assets_factory  # noqa: E402
from dag_tools.asset_wrappers.dlt_assets_factory import (  # noqa: E402
    DltAssetGroupConfig,
    destination_table_name,
)
from dag_tools.asset_wrappers.dlt_assets_parsing import build_dlt_runnables, create_dlt_assets  # noqa: E402
from dag_tools.asset_wrappers.sources import lance as lance_kind  # noqa: E402
from dag_tools_tests._lance_source_helpers import HAS_BUILD_DEFS, PREFIX, Depot, chain_text  # noqa: E402

needs_build_defs = pytest.mark.skipif(not HAS_BUILD_DEFS, reason="needs Dagster 1.12.3 or newer")

KEY = dg.AssetKey(["src", "warehouse", "sales", "scans"])
LOGIN = {"host": "h", "username": "u", "password": "p"}
#: Every destination ``get_destination`` builds, by drivername.
DESTINATIONS: Dict[str, Dict[str, Any]] = {
    "postgresql": {"drivername": "postgresql", "port": 5432, "database": "w", **LOGIN},
    "snowflake": {"drivername": "snowflake", "database": "w", "schema": "raw", **LOGIN},
    "clickhouse": {"drivername": "clickhouse", "port": 9000, "database": "w", **LOGIN},
    "databricks": {
        "drivername": "databricks", "server_hostname": "bench01.example.net",
        "http_path": "/sql/1", "access_token": "t", "catalog": "w",
    },
    "filesystem": {"drivername": "filesystem", "bucket_url": "file:///landing"},
    "duckdb": {"drivername": "duckdb", "database": "out.duckdb"},
}
SQL_SOURCE = {"drivername": "postgresql", "port": 5432, "database": "warehouse", "schema": "sales", **LOGIN}
LANCE_SOURCE = {"type": "lance", "uri": "lance_root"}


@pytest.fixture(autouse=True)
def _own_dlt_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt_data"))
    monkeypatch.chdir(tmp_path)


def _written_and_key(source_config: Dict[str, Any], dest: Dict[str, Any]) -> Tuple[str, List[str]]:
    """What the kind would write ``scans`` to, and the asset key it gives that table."""
    cfg = DltAssetGroupConfig(name="p", dest_schema="landing")
    (runnable,) = build_dlt_runnables([KEY], dict(source_config), dict(dest), cfg)
    written = runnable.source.resources["scans"].table_name
    assets = create_dlt_assets(
        [KEY], dict(source_config), dict(dest), DltAssetGroupConfig(name="p", dest_schema="landing")
    )
    keys = [k for a in assets if isinstance(a, dg.AssetsDefinition) for k in a.keys]
    assert len(keys) == 1, keys
    return written, list(keys[0].path)


@pytest.mark.parametrize("driver", sorted(DESTINATIONS))
def test_sql_and_lance_write_the_same_table_under_the_same_key(driver: str) -> None:
    sql = _written_and_key(SQL_SOURCE, DESTINATIONS[driver])
    lance = _written_and_key(LANCE_SOURCE, DESTINATIONS[driver])
    assert lance == sql


def test_the_rule_is_applied_not_merely_shared() -> None:
    """Parity alone would pass if both kinds ignored the rule; pin what each destination gets."""
    written, key = _written_and_key(LANCE_SOURCE, DESTINATIONS["snowflake"])
    assert (written, key) == ("warehouse__sales__scans", ["dlt", "w", "landing", "warehouse__sales__scans"])
    written, key = _written_and_key(LANCE_SOURCE, DESTINATIONS["clickhouse"])
    assert (written, key) == ("scans", ["dlt", "w", "landing___scans"])
    written, key = _written_and_key(LANCE_SOURCE, DESTINATIONS["postgresql"])
    assert (written, key) == ("scans", ["dlt", "w", "landing", "scans"])
    written, key = _written_and_key(LANCE_SOURCE, DESTINATIONS["duckdb"])
    assert (written, key) == ("scans", ["dlt", "out.duckdb", "landing", "scans"])


def test_control_a_lance_kind_without_the_rule_breaks_snowflake_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    """The lance kind reaches the rule through the factory module; take it away and parity fails."""
    monkeypatch.setattr(dlt_assets_factory, "apply_destination_naming", lambda *a, **k: None)
    sql = _written_and_key(SQL_SOURCE, DESTINATIONS["snowflake"])
    lance = _written_and_key(LANCE_SOURCE, DESTINATIONS["snowflake"])
    assert sql[0] == "warehouse__sales__scans" and lance[0] == "scans"


@pytest.mark.parametrize(
    "driver, database, schema, expected",
    [
        ("snowflake", "warehouse", "sales", "warehouse__sales__t"),
        ("snowflake", "my.warehouse", "sales", "my_warehouse__sales__t"),
        ("snowflake", "ignored", "warehouse__sales", "warehouse__sales__t"),
        ("clickhouse", "warehouse", "sales", "t"),
        ("postgresql", "warehouse", "sales", "t"),
        (None, "warehouse", "sales", "t"),
    ],
)
def test_the_rule_is_the_one_the_sql_path_applied(driver: Any, database: str, schema: str, expected: str) -> None:
    """The cases of the inline rule it replaced: dotted database, a schema already carrying it."""
    assert destination_table_name(driver, database, schema, "t") == expected


@pytest.mark.parametrize("driver", ["snowflake", "clickhouse", "postgresql"])
def test_the_lance_metadata_finds_its_table_under_a_renamed_key(driver: str) -> None:
    """``lance/version`` and friends are attached by key; a renamed table must still be found."""
    cfg = DltAssetGroupConfig(name="p", dest_schema="landing")
    (runnable,) = build_dlt_runnables([KEY], dict(LANCE_SOURCE), dict(DESTINATIONS[driver]), cfg)
    _, key = _written_and_key(LANCE_SOURCE, DESTINATIONS[driver])
    base = {"tables": ["scans"], "dest": _dest_of(driver)}
    found = lance_kind.keys_by_dataset(base, runnable.source, cfg, [dg.AssetKey(key)])
    assert found == {dg.AssetKey(key): "scans"}
    if driver != "postgresql":
        assert key[-1] != "scans", "the control: matching on the dataset name would miss this key"


def _dest_of(driver: str) -> Dict[str, Any]:
    return {"driver": driver, "database": "w", "schema": "landing"}


# --------------------------------------------------------------------------- the depot, end to end


@pytest.fixture
def depot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Depot:
    return Depot(tmp_path, monkeypatch)


UP = {"type": "lance", "upstream": {"component": "doc"}}
CURSOR = {"incremental": {"cursor_path": "ingested_at", "range_start": "open"}}


def _load_failure(depot: Depot) -> str:
    with pytest.raises(Exception) as caught:
        depot.load()
    return chain_text(caught.value)


@needs_build_defs
def test_an_upstream_key_with_no_database_is_refused_naming_both_fixes(depot: Depot) -> None:
    depot.write_doc(asset_key_prefix=None)  # the default prefix, [<name>]: two-segment keys
    depot.write_lance(dict(UP), {"p": {"sources": ["loads"]}})
    text = _load_failure(depot)
    assert "depot/loads" in text and "'lance'" in text
    assert "asset_key_prefix" in text and "source_config.database" in text


@needs_build_defs
def test_an_explicit_database_still_reads_a_two_segment_upstream(depot: Depot) -> None:
    depot.write_doc(asset_key_prefix=None)
    depot.write_lance({**UP, "database": "depot_db"}, {"p": {"sources": ["loads"]}})
    assert depot.lance_assets(depot.load())


@needs_build_defs
def test_a_two_part_prefix_gives_the_lance_pipeline_its_database_and_schema(depot: Depot) -> None:
    depot.write_doc()
    depot.write_lance(dict(UP), {"p": {"sources": ["loads"]}})
    defs = depot.load()
    (asset,) = depot.lance_assets(defs)
    deps = {d for k in asset.keys for d in asset.asset_deps[k]}
    assert deps == {dg.AssetKey([*PREFIX, "loads"])}


def test_a_standalone_source_with_dataset_names_keeps_the_placeholder() -> None:
    """Only an upstream is refused: names read from a uri have no key to carry an origin."""
    cfg = DltAssetGroupConfig(name="p", dest_schema="landing")
    (runnable,) = build_dlt_runnables(["scans"], dict(LANCE_SOURCE), dict(DESTINATIONS["snowflake"]), cfg)
    assert runnable.source.resources["scans"].table_name == "lance__lance__scans"


@needs_build_defs
def test_the_document_tables_assets_and_materializations_carry_their_origin(depot: Depot) -> None:
    depot.add_bundle("2026-03_depot-a")
    depot.write_doc()
    defs = depot.load()
    origin = {"origin/database": "depot_db", "origin/schema": "depot"}
    doc_asset = next(a for a in defs.assets if isinstance(a, dg.AssetsDefinition) and a.op.name == "depot_tables")
    for key in doc_asset.keys:
        md = doc_asset.specs_by_key[key].metadata
        assert {k: md[k] for k in origin} == origin, key
    with dg.instance_for_test() as instance:
        instance.add_dynamic_partitions("depot_bundles", ["2026-03_depot-a"])
        result = defs.get_job_def("depot_ingest").execute_in_process(
            instance=instance, partition_key="2026-03_depot-a"
        )
        events = result.get_asset_materialization_events()
    assert events
    for event in events:
        md = event.materialization.metadata
        assert {k: md[k].value for k in origin} == origin, event.asset_key


@needs_build_defs
def test_a_cursor_that_would_carry_over_a_table_rename_refuses_the_run_until_a_refresh(depot: Depot) -> None:
    """dlt keys a cursor by resource, so a renamed table would get only rows after it.

    Run 1 writes ``scans`` as ``scans_v1`` (a ``table_name`` hint stands in for a naming
    change on DuckDB, where the rule renames nothing). Run 2 writes it as ``scans``: refused.
    Run 3 carries the refresh tag: the old table is dropped and every row reloads. Run 4 is
    an ordinary run again and reads nothing new.
    """
    depot.add_bundle("2026-03_depot-a")
    depot.write_doc()
    depot.write_lance(dict(UP), {"p": {"sources": ["scans"], "hints": {"scans": {**CURSOR, "table_name": "scans_v1"}}}})
    defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    depot.load_lance(defs)
    assert depot.query("select count(*) from raw.scans_v1") == [(5,)]

    depot.write_lance(dict(UP), {"p": {"sources": ["scans"], "hints": {"scans": dict(CURSOR)}}})
    defs = depot.load()
    result = depot.load_lance(defs, raise_on_error=False)
    assert not result.success
    text = " ".join(e.event_specific_data.error.to_string() for e in result.get_step_failure_events())
    assert "scans_v1" in text and lance_kind.REFRESH_TAG in text and lance_kind.REFRESH_MODE in text
    tables = {r[0] for r in depot.query("select table_name from information_schema.tables where table_schema='raw'")}
    assert "scans" not in tables, "the refusal comes before anything is written"

    result = dg.materialize(
        depot.lance_assets(defs), resources=defs.resources,
        tags={lance_kind.REFRESH_TAG: lance_kind.REFRESH_MODE},
    )
    assert result.success
    assert depot.query("select count(*) from raw.scans") == [(5,)]
    tables = {r[0] for r in depot.query("select table_name from information_schema.tables where table_schema='raw'")}
    assert "scans_v1" not in tables, "drop_resources drops the table under its old name too"

    depot.load_lance(defs)
    assert depot.query("select count(*) from raw.scans") == [(5,)]


@needs_build_defs
def test_a_table_written_under_a_double_underscore_name_is_not_called_moved(depot: Depot) -> None:
    """The Snowflake rule writes ``<database>__<schema>__<table>``; later runs must not be refused.

    A ``table_name`` hint with ``__`` stands in for the rule on DuckDB. dlt keeps the
    ``__`` when it writes, so run 2 finds the table where run 1 put it and goes on with
    its cursor: it loads only the new bundle's rows.
    """
    depot.add_bundle("2026-03_depot-a")
    depot.add_bundle("2026-04_depot-b")
    depot.write_doc()
    depot.write_lance(dict(UP), {"p": {"sources": ["scans"], "hints": {"scans": {**CURSOR, "table_name": "db__sch__scans"}}}})
    defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    depot.load_lance(defs)
    assert "db__sch__scans" in _raw_tables(depot)
    assert depot.query("select count(*) from raw.db__sch__scans") == [(5,)]

    depot.ingest(defs, "2026-04_depot-b")
    result = depot.load_lance(defs, raise_on_error=False)
    assert result.success, " ".join(e.event_specific_data.error.to_string() for e in result.get_step_failure_events())
    assert depot.query("select count(*) from raw.db__sch__scans") == [(10,)]
    assert "db_sch_scans" not in _raw_tables(depot)


def _moved_cursor_fixture(stored: str, wanted: str) -> Tuple[Any, Any]:
    """A pipeline whose stored schema has resource ``scans`` in ``stored``, with a cursor, and a source that now wants ``wanted``."""
    import types

    from dlt.common.schema import Schema

    schema = Schema("src")
    schema.update_table({"name": schema.naming.normalize_tables_path(stored), "resource": "scans", "columns": {}})
    state = {"sources": {"src": {"resources": {"scans": {"incremental": {"ingested_at": {"last_value": 1}}}}}}}
    pipeline = types.SimpleNamespace(sync_destination=lambda: None, schemas={"src": schema}, state=state)
    source = types.SimpleNamespace(name="src", resources={"scans": types.SimpleNamespace(table_name=wanted)})
    return pipeline, source


def test_the_moved_cursor_check_compares_the_name_dlt_writes() -> None:
    """A table already under its ``__`` name passes; a real move is refused and named as dlt writes it."""
    pipeline, source = _moved_cursor_fixture("db__sch__scans", "db__sch__scans")
    lance_kind.refuse_a_moved_cursor(pipeline, source, ["scans"], "p")

    # A wanted name that normalization changes: it is compared as dlt stores it.
    pipeline, source = _moved_cursor_fixture("DB__Sch__Scans", "DB__Sch__Scans")
    assert list(pipeline.schemas["src"].data_tables(include_incomplete=True))[0]["name"] == "db__sch__scans"
    lance_kind.refuse_a_moved_cursor(pipeline, source, ["scans"], "p")

    pipeline, source = _moved_cursor_fixture("scans", "db__sch__scans")
    with pytest.raises(ValueError) as refused:
        lance_kind.refuse_a_moved_cursor(pipeline, source, ["scans"], "p")
    assert "now loads into 'db__sch__scans'" in str(refused.value)
    assert "db_sch_scans" not in str(refused.value)


@needs_build_defs
def test_control_without_the_refusal_the_renamed_table_misses_the_history(
    depot: Depot, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What the refusal prevents, measured: the cursor carries over and the new table is empty."""
    monkeypatch.setattr(lance_kind, "refuse_a_moved_cursor", lambda *a, **k: None)
    depot.add_bundle("2026-03_depot-a")
    depot.write_doc()
    depot.write_lance(dict(UP), {"p": {"sources": ["scans"], "hints": {"scans": {**CURSOR, "table_name": "scans_v1"}}}})
    defs = depot.load()
    depot.ingest(defs, "2026-03_depot-a")
    depot.load_lance(defs)
    depot.write_lance(dict(UP), {"p": {"sources": ["scans"], "hints": {"scans": dict(CURSOR)}}})
    defs = depot.load()
    assert depot.load_lance(defs).success
    tables = {r[0] for r in depot.query("select table_name from information_schema.tables where table_schema='raw'")}
    rows = depot.query("select count(*) from raw.scans")[0][0] if "scans" in tables else 0
    assert rows == 0, "the cursor carried over: the five rows already loaded never reach the new table"


def test_an_unknown_refresh_tag_value_is_refused() -> None:
    class _Run:
        tags = {lance_kind.REFRESH_TAG: "drop_sources"}

    class _Ctx:
        run = _Run()

    with pytest.raises(ValueError, match="drop_resources"):
        lance_kind.refresh_requested(_Ctx())


# --- the dev loop: `dagtools dlt run` / DltRunnable.run --------------------------


def _dev_runnable(depot: Depot) -> Any:
    from dag_tools.dlt_dev import build_runnables_from_defs

    # The dev loop reads defs.yaml; the depot writes component.yaml for Dagster.
    for name in ("doc", "wh"):
        folder = depot.components / name
        (folder / "defs.yaml").write_text((folder / "component.yaml").read_text())
    (runnable,) = build_runnables_from_defs(
        str(depot.components / "wh" / "defs.yaml"), pipeline="p",
        destination=f"duckdb:///{depot.warehouse.as_posix()}", defs_root=str(depot.components),
    )
    return runnable


def _raw_tables(depot: Depot) -> set:
    return {r[0] for r in depot.query("select table_name from information_schema.tables where table_schema='raw'")}


@needs_build_defs
def test_the_dev_loop_refuses_a_moved_cursor_until_refresh(depot: Depot) -> None:
    """The asset test above, through ``build_runnables_from_defs`` -- what ``dagtools dlt run`` builds."""
    depot.add_bundle("2026-03_depot-a")
    depot.write_doc()
    depot.write_lance(dict(UP), {"p": {"sources": ["scans"], "hints": {"scans": {**CURSOR, "table_name": "scans_v1"}}}})
    depot.ingest(depot.load(), "2026-03_depot-a")
    _dev_runnable(depot).run()
    assert depot.query("select count(*) from raw.scans_v1") == [(5,)]

    depot.write_lance(dict(UP), {"p": {"sources": ["scans"], "hints": {"scans": dict(CURSOR)}}})
    with pytest.raises(ValueError, match="scans_v1") as refused:
        _dev_runnable(depot).run()
    assert lance_kind.REFRESH_TAG in str(refused.value)
    assert "scans" not in _raw_tables(depot), "the refusal comes before anything is written"

    _dev_runnable(depot).run(refresh=True)
    assert depot.query("select count(*) from raw.scans") == [(5,)]
    assert "scans_v1" not in _raw_tables(depot), "drop_resources drops the table under its old name too"

    _dev_runnable(depot).run()
    assert depot.query("select count(*) from raw.scans") == [(5,)]


@needs_build_defs
def test_control_without_the_hook_the_dev_loop_misses_the_history(
    depot: Depot, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What the dev loop did before it consulted the kind: the cursor carries over silently."""
    monkeypatch.setattr(lance_kind, "refuse_a_moved_cursor", lambda *a, **k: None)
    depot.add_bundle("2026-03_depot-a")
    depot.write_doc()
    depot.write_lance(dict(UP), {"p": {"sources": ["scans"], "hints": {"scans": {**CURSOR, "table_name": "scans_v1"}}}})
    depot.ingest(depot.load(), "2026-03_depot-a")
    _dev_runnable(depot).run()
    depot.write_lance(dict(UP), {"p": {"sources": ["scans"], "hints": {"scans": dict(CURSOR)}}})
    _dev_runnable(depot).run()
    rows = depot.query("select count(*) from raw.scans")[0][0] if "scans" in _raw_tables(depot) else 0
    assert rows == 0, "the cursor carried over: the five rows already loaded never reach the new table"


def test_a_refresh_on_a_kind_without_one_is_refused() -> None:
    from dag_tools.asset_wrappers.source_kinds import SourceKind

    with pytest.raises(ValueError, match="only for the lance source kind"):
        SourceKind().local_run_kwargs(
            pipeline=None, source=None, tables=["t"],
            config=DltAssetGroupConfig(name="p", dest_schema="raw"), refresh=True,
        )
    assert SourceKind().local_run_kwargs(
        pipeline=None, source=None, tables=["t"], config=None, refresh=False,
    ) == {}


def test_the_cli_refuses_refresh_with_extract_only(tmp_path: Path) -> None:
    pytest.importorskip("typer")
    from typer.testing import CliRunner

    from dag_tools.qual.cli import app

    result = CliRunner().invoke(
        app, ["dlt", "run", "--defs", str(tmp_path / "defs.yaml"), "--refresh", "--extract-only"]
    )
    assert result.exit_code == 2
    assert "--refresh" in result.output and "--extract-only" in result.output


@needs_build_defs
def test_the_command_refuses_a_moved_cursor_until_refresh(depot: Depot) -> None:
    """The dev-loop test above, through the ``dagtools dlt run`` command and its ``--refresh`` flag."""
    pytest.importorskip("typer")
    from typer.testing import CliRunner

    from dag_tools.qual.cli import app

    def dlt_run(*extra: str) -> Any:
        for name in ("doc", "wh"):
            folder = depot.components / name
            (folder / "defs.yaml").write_text((folder / "component.yaml").read_text())
        return CliRunner().invoke(app, [
            "dlt", "run", "--defs", str(depot.components / "wh" / "defs.yaml"), "--pipeline", "p",
            "--destination", f"duckdb:///{depot.warehouse.as_posix()}",
            "--defs-root", str(depot.components), *extra,
        ])

    depot.add_bundle("2026-03_depot-a")
    depot.write_doc()
    depot.write_lance(dict(UP), {"p": {"sources": ["scans"], "hints": {"scans": {**CURSOR, "table_name": "scans_v1"}}}})
    depot.ingest(depot.load(), "2026-03_depot-a")
    first = dlt_run()
    assert first.exit_code == 0, first.output
    assert depot.query("select count(*) from raw.scans_v1") == [(5,)]

    depot.write_lance(dict(UP), {"p": {"sources": ["scans"], "hints": {"scans": dict(CURSOR)}}})
    refused = dlt_run()
    assert refused.exit_code != 0
    assert isinstance(refused.exception, ValueError), refused.output
    assert "scans_v1" in str(refused.exception) and lance_kind.REFRESH_TAG in str(refused.exception)
    assert "scans" not in _raw_tables(depot), "the refusal comes before anything is written"

    reset = dlt_run("--refresh")
    assert reset.exit_code == 0, reset.output
    assert depot.query("select count(*) from raw.scans") == [(5,)]
    assert "scans_v1" not in _raw_tables(depot), "drop_resources drops the table under its old name too"

    after = dlt_run()
    assert after.exit_code == 0, after.output
    assert depot.query("select count(*) from raw.scans") == [(5,)]


@needs_build_defs
def test_a_dashed_early_prefix_part_reaches_the_lance_pipeline_unchanged(depot: Depot) -> None:
    """Only the last two parts name anything downstream: a dashed part ahead of them changes the
    dependency's key and nothing the lance pipeline derives."""
    depot.write_doc()
    depot.write_lance(dict(UP), {"p": {"sources": ["loads"]}})
    (plain,) = depot.lance_assets(depot.load())

    dashed = ["dlt", "object-store", *PREFIX]
    depot.write_doc(asset_key_prefix=dashed)
    (asset,) = depot.lance_assets(depot.load())
    assert {d for k in asset.keys for d in asset.asset_deps[k]} == {dg.AssetKey([*dashed, "loads"])}
    assert set(asset.keys) == set(plain.keys)
