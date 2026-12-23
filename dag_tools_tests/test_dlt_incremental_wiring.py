"""Every entry point that loads a dlt pipeline hands it the incremental settings.

The window logic is tested in ``test_dlt_incremental_window.py``. These tests pin
the wiring: each entry point enters ``window_run`` (with the selected tables on a
subset run), calls ``refuse_window_delete_elsewhere``, and carries
``incremental_settings`` from ``table_config`` into the config it runs. A recording
fake stands in for ``window_run`` at the place each entry point looks it up, so a
dropped call shows as a missing record, not as a run that merely loads rows.
Synthetic data only; SQLite source, DuckDB destination.
"""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from typing import Any, Dict, List

import pytest

pytest.importorskip("dlt")
pytest.importorskip("dagster_dlt")
pytest.importorskip("duckdb")

import dagster as dg
import dlt

from dag_tools.asset_wrappers import dlt_assets_parsing as parsing
from dag_tools.asset_wrappers import window_load
from dag_tools.asset_wrappers.dlt_assets_factory import (
    DltAssetGroupConfig,
    TableSpec,
    build_incremental_settings,
)
from dag_tools_tests._dlt_component_helpers import load_component, make_source_db

BOTH = ("widgets", "gadgets")
CAPPED = {"primary_key": "id", "cursor": "id", "cursor_cap": "now"}


class Recorder:
    """Stands in for ``window_run`` and ``refuse_window_delete_elsewhere``."""

    def __init__(self, monkeypatch, run_modules=()):
        self.entered: List[Dict[str, Any]] = []
        self.refused: List[Any] = []
        real_refuse = parsing.refuse_window_delete_elsewhere

        @contextmanager
        def fake_window_run(pipeline, source, settings, names=None, now=None):
            self.entered.append({"settings": settings, "names": names})
            yield []

        def refuse(settings, dest_driver):
            self.refused.append((settings, dest_driver))
            return real_refuse(settings, dest_driver)

        monkeypatch.setattr(parsing, "refuse_window_delete_elsewhere", refuse)
        for module in run_modules:
            monkeypatch.setattr(module, "window_run", fake_window_run)

    def assert_wired(self, tables, names=None):
        assert len(self.entered) == 1
        assert set(self.entered[0]["settings"]) == set(tables)
        assert self.entered[0]["names"] == names
        assert self.refused and set(self.refused[0][0]) == set(tables)
        assert self.refused[0][1] == "duckdb"


def _settings(*tables: str) -> Dict[str, TableSpec]:
    specs = {t: TableSpec(**CAPPED) for t in tables}
    return build_incremental_settings(specs, {}, "merge")


def _config(tables=("widgets",)) -> DltAssetGroupConfig:
    return DltAssetGroupConfig(
        name="wired", dest_schema="raw",
        hints={t: {"primary_key": "id"} for t in tables},
        pipeline_kwargs={"write_disposition": "merge"},
        incremental_settings=_settings(*tables),
    )


def _configs(tmp_path):
    db = make_source_db(tmp_path, BOTH)
    return (
        {"type": "sql_database", "drivername": "sqlite", "credentials": f"sqlite:///{db.as_posix()}",
         "database": "main", "schema": "main"},
        {"type": "duckdb", "drivername": "duckdb", "credentials": (tmp_path / "w.duckdb").as_posix(),
         "database": "warehouse", "schema": "raw"},
    )


@pytest.fixture(autouse=True)
def _duckdb_destination(tmp_path, monkeypatch):
    """Asset runs land in a local DuckDB file; dlt's state stays under tmp_path."""
    monkeypatch.setenv("DLT_DATA_DIR", (tmp_path / "dlt_home").as_posix())
    dest = dlt.destinations.duckdb((tmp_path / "w.duckdb").as_posix())
    monkeypatch.setattr(parsing, "get_destination", lambda *a, **k: dest)


def _materialize(assets, selection=None):
    from dagster_dlt import DagsterDltResource

    result = dg.materialize(
        [a for a in assets if isinstance(a, dg.AssetsDefinition)],
        resources={"dlt": DagsterDltResource()},
        selection=selection, raise_on_error=False,
    )
    assert result.success
    return result


def _key(assets, table):
    return next(k for a in assets if isinstance(a, dg.AssetsDefinition)
                for k in a.keys if k.path[-1] == table)


def test_the_runnable_enters_the_window_and_refuses_delete_elsewhere(tmp_path, monkeypatch):
    rec = Recorder(monkeypatch, run_modules=[parsing])
    source_config, dest_config = _configs(tmp_path)
    runnable = parsing.build_dlt_runnables(
        ["widgets"], source_config, dest_config, _config(),
        destination_override=dlt.destinations.duckdb(str(tmp_path / "dev.duckdb")),
    )[0]
    assert set(runnable.config.incremental_settings) == {"widgets"}
    runnable.run()
    rec.assert_wired(["widgets"])


def test_a_window_delete_style_for_another_destination_is_refused_when_the_runnable_is_built(
    tmp_path, monkeypatch
):
    rec = Recorder(monkeypatch)
    source_config, dest_config = _configs(tmp_path)
    config = _config()
    config.incremental_settings["widgets"] = TableSpec(
        primary_key="id", cursor="id", load="window", window_delete="mutation"
    )
    with pytest.raises(ValueError, match="window_delete"):
        parsing.build_dlt_runnables(
            ["widgets"], source_config, dest_config, config,
            destination_override=dlt.destinations.duckdb(str(tmp_path / "dev.duckdb")),
        )
    assert rec.refused


def test_the_asset_path_windows_a_subset_run_on_the_selected_tables_only(tmp_path, monkeypatch):
    rec = Recorder(monkeypatch, run_modules=[window_load])
    source_config, dest_config = _configs(tmp_path)
    assets = parsing.create_dlt_assets(list(BOTH), source_config, dest_config, _config(BOTH))
    _materialize(assets, selection=[_key(assets, "gadgets")])
    rec.assert_wired(BOTH, names=["gadgets"])


def test_the_asset_path_windows_a_full_run_with_no_names(tmp_path, monkeypatch):
    rec = Recorder(monkeypatch, run_modules=[window_load])
    source_config, dest_config = _configs(tmp_path)
    assets = parsing.create_dlt_assets(list(BOTH), source_config, dest_config, _config(BOTH))
    _materialize(assets)
    rec.assert_wired(BOTH, names=None)


def test_the_dlt_pipeline_component_carries_table_config_into_the_run(tmp_path, monkeypatch):
    import dag_tools.components.dlt_pipeline.component as comp_module

    rec = Recorder(monkeypatch, run_modules=[window_load])
    seen = []
    real = comp_module.create_dlt_assets
    monkeypatch.setattr(comp_module, "create_dlt_assets", lambda **kw: (seen.append(kw), real(**kw))[1])
    defs = load_component(tmp_path, monkeypatch, tables=BOTH, pipelines={"p": {
        "name": "alpha", "dest_schema": "raw", "sources": list(BOTH),
        "pipeline_kwargs": {"write_disposition": "merge"},
        "table_config": {"widgets": CAPPED, "gadgets": {"primary_key": "id"}},
    }})
    assert set(seen[-1]["config"].incremental_settings) == {"widgets"}
    result = dg.materialize(list(defs.assets), resources=defs.resources, raise_on_error=False)
    assert result.success
    rec.assert_wired(["widgets"])


@pytest.mark.parametrize("key,value", [("transport", "arrow"), ("window_days", 30), ("horizon_days", 5)])
def test_the_restate_component_refuses_the_bulk_keys_naming_pipeline_table_and_key(tmp_path, key, value):
    from dag_tools.components.restate_dlt_sync import component as restate

    source_config, dest_config = _configs(tmp_path)
    sync = restate.RestateDltSyncComponent(
        source_config=source_config, dest_config=dest_config,
        restate_endpoint="http://restate.invalid/ack/send",
        pipelines={"p": {
            "dest_schema": "raw", "sources": list(BOTH),
            "table_config": {"widgets": {"primary_key": "id", "cursor": "id", key: value},
                             "gadgets": {"primary_key": "id"}},
        }},
    )
    with pytest.raises(ValueError) as caught:
        sync.build_defs(None)
    text = str(caught.value)
    assert "'p'" in text and "widgets" in text and key in text


def test_the_restate_component_refuses_a_snowflake_bulk_source_naming_the_way_out(tmp_path):
    from dag_tools.components.restate_dlt_sync import component as restate

    _, dest_config = _configs(tmp_path)
    sync = restate.RestateDltSyncComponent(
        source_config={"type": "snowflake_bulk", "database": "src_db", "schema": "sales",
                       "credentials": {"account": "acct", "user": "u", "password": "x"}},
        dest_config=dest_config,
        restate_endpoint="http://restate.invalid/ack/send",
        pipelines={"p": {"dest_schema": "raw", "sources": ["orders"]}},
    )
    with pytest.raises(ValueError) as caught:
        sync.build_defs(None)
    text = str(caught.value)
    assert "RestateDltSyncComponent" in text and "snowflake_bulk" in text and "DltPipelineComponent" in text


def test_the_restate_component_carries_table_config_into_the_run(tmp_path, monkeypatch):
    from dag_tools.components.restate_dlt_sync import component as restate

    rec = Recorder(monkeypatch, run_modules=[window_load])
    source_config, dest_config = _configs(tmp_path)
    built: List[Any] = []
    seen = []
    real = restate.create_dlt_assets

    def spy(*a, **k):
        seen.append(k["config"])
        built.extend(real(*a, **k))
        return built

    monkeypatch.setattr(restate, "create_dlt_assets", spy)
    restate.RestateDltSyncComponent(
        source_config=source_config, dest_config=dest_config,
        restate_endpoint="http://restate.invalid/ack/send",
        pipelines={"p": {
            "dest_schema": "raw", "sources": list(BOTH),
            "pipeline_kwargs": {"write_disposition": "merge"},
            "table_config": {"widgets": CAPPED, "gadgets": {"primary_key": "id"}},
        }},
    ).build_defs(None)
    assert set(seen[-1].incremental_settings) == {"widgets"}
    _materialize(built)
    rec.assert_wired(["widgets"])


def test_the_dev_loader_carries_table_config_into_the_runnable(tmp_path, monkeypatch):
    pytest.importorskip("yaml")
    from dag_tools.dlt_dev import build_runnables_from_defs

    rec = Recorder(monkeypatch, run_modules=[parsing])
    db = tmp_path / "source.db"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE widgets (id INTEGER PRIMARY KEY, name TEXT)")
    con.commit()
    con.close()
    path = tmp_path / "defs.yaml"
    path.write_text(
        "type: dag_tools.DltPipelineComponent\nattributes:\n  source_config:\n"
        f"    drivername: sqlite\n    credentials: sqlite:///{db.as_posix()}\n"
        "    database: main\n    schema: main\n  dest_config:\n"
        f"    drivername: duckdb\n    credentials: {(tmp_path / 'w.duckdb').as_posix()}\n"
        "    database: warehouse\n    schema: raw\n  pipelines:\n    one:\n"
        "      sources: [widgets]\n      pipeline_kwargs: {write_disposition: merge}\n"
        "      table_config:\n        widgets: {primary_key: id, cursor: id, cursor_cap: now}\n",
        encoding="utf-8",
    )
    runnable = build_runnables_from_defs(str(path), pipeline="one")[0]
    assert set(runnable.config.incremental_settings) == {"widgets"}
    runnable.run()
    rec.assert_wired(["widgets"])


def _chain_text(error: BaseException) -> str:
    text, seen = "", error
    while seen is not None:
        text += str(seen)
        seen = seen.__cause__ or seen.__context__
    return text


@pytest.mark.parametrize("pipeline_kwargs", [{}, {"write_disposition": "append"}], ids=["default", "append"])
def test_a_look_back_on_an_appending_table_is_refused_when_the_yaml_loads(tmp_path, monkeypatch, pipeline_kwargs):
    with pytest.raises(Exception) as error:
        load_component(tmp_path, monkeypatch, pipelines={"p": {
            "name": "alpha", "dest_schema": "raw", "sources": ["widgets"],
            "pipeline_kwargs": pipeline_kwargs,
            "table_config": {"widgets": {"primary_key": "id", "cursor": "id", "lookback_days": 1}},
        }})
    text = _chain_text(error.value)
    assert "'widgets'" in text and "lookback_days" in text and "load: window" in text


@pytest.mark.parametrize("pipeline_kwargs,load", [({"write_disposition": "merge"}, None), ({}, "window")],
                         ids=["merge", "window"])
def test_a_look_back_loads_from_yaml_with_a_merge_or_a_window(tmp_path, monkeypatch, pipeline_kwargs, load):
    spec = {"primary_key": "id", "cursor": "id", "lookback_days": 1, **({"load": load} if load else {})}
    defs = load_component(tmp_path, monkeypatch, pipelines={"p": {
        "name": "alpha", "dest_schema": "raw", "sources": ["widgets"],
        "pipeline_kwargs": pipeline_kwargs, "table_config": {"widgets": spec},
    }})
    assert list(defs.assets)
