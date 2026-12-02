"""``source_keys`` on a ``DltPipelineComponent`` pipeline, and settings kept as written.

Everything runs against sqlite (source) and duckdb (destination). Names are invented.
"""
import json
import sqlite3
from pathlib import Path
from typing import Any, Dict

import pytest

pytest.importorskip("dlt")
pytest.importorskip("dagster_dlt")
pytest.importorskip("duckdb")

import dagster as dg
import dlt
import duckdb
import yaml
from dagster.components import Component, Resolvable
from dagster.components.resolved.model import Model

import dag_tools.components.dlt_pipeline.component as comp_module
from dag_tools.asset_wrappers.dlt_assets_parsing import build_dlt_runnables, create_dlt_assets
from dag_tools.components.dlt_pipeline import DltPipelineComponent
from dag_tools.components.dlt_pipeline.source_keys import pipeline_sources
from dag_tools.dlt_dev import DefsError, build_runnables_from_defs
from dag_tools_tests._dlt_component_helpers import load_component

KEYS = ["dlt/main/main/orders", "dlt/main/main/customers"]
AS_KEYS = [dg.AssetKey(["dlt", "main", "main", "orders"]), dg.AssetKey(["dlt", "main", "main", "customers"])]


def _pipe(**kw: Any) -> Dict[str, Any]:
    return {"name": "alpha", "dest_schema": "raw", "source_keys": list(KEYS), **kw}


class _Spy:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.calls: list = []
        real = comp_module.create_dlt_assets

        def spy(**kw: Any) -> Any:
            self.calls.append(kw)
            return real(**kw)

        monkeypatch.setattr(comp_module, "create_dlt_assets", spy)

    @property
    def last(self) -> Dict[str, Any]:
        return self.calls[-1]


def _load(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pipelines: Dict[str, Any], **kw: Any):
    spy = _Spy(monkeypatch)
    defs = load_component(
        tmp_path, monkeypatch, pipelines=pipelines, tables=("orders", "customers"), **kw
    )
    return defs, spy


def _refusal(fn: Any) -> str:
    with pytest.raises(Exception) as err:
        fn()
    chain, exc = [], err.value
    while exc is not None and exc not in chain:
        chain.append(exc)
        exc = exc.__cause__ or exc.__context__
    return " | ".join(str(e) for e in chain)


def _assets(defs: dg.Definitions) -> list:
    return [a for a in defs.assets if isinstance(a, dg.AssetsDefinition)]


# --- 1. the asset equals the Python call --------------------------------------------
def test_source_keys_build_the_asset_the_python_call_builds(tmp_path, monkeypatch):
    defs, spy = _load(tmp_path, monkeypatch, {"p": _pipe()})
    assert spy.last["sources"] == AS_KEYS
    python_assets = create_dlt_assets(
        sources=AS_KEYS,
        source_config=spy.last["source_config"],
        dest_config=spy.last["dest_config"],
        config=spy.last["config"],
        query_callback=spy.last["query_callback"],
    )
    ours = _assets(defs)
    assert ours and len(ours) == len(python_assets)
    assert sorted(k for a in ours for k in a.keys) == sorted(k for a in python_assets for k in a.keys)
    assert {d.asset_key for a in ours for s in a.specs for d in s.deps} == set(AS_KEYS)
    assert {
        s.key: {d.asset_key for d in s.deps} for a in ours for s in a.specs
    } == {
        s.key: {d.asset_key for d in s.deps} for a in python_assets for s in a.specs
    }


# --- 2. refusals ----------------------------------------------------------------------
@pytest.mark.parametrize("entry", [3, "", "   ", None, ["a", "b", "c"]])
def test_a_key_that_is_not_a_non_empty_string_is_refused(tmp_path, monkeypatch, entry):
    text = _refusal(lambda: _load(tmp_path, monkeypatch, {"p": _pipe(source_keys=[entry])}))
    assert "pipeline 'p'" in text and repr(entry) in text


def test_a_key_with_fewer_than_three_segments_is_refused(tmp_path, monkeypatch):
    text = _refusal(lambda: _load(tmp_path, monkeypatch, {"p": _pipe(source_keys=["staging/orders"])}))
    assert "pipeline 'p'" in text and "'staging/orders'" in text and "segment" in text


def test_source_keys_with_sources_is_refused(tmp_path, monkeypatch):
    text = _refusal(lambda: _load(tmp_path, monkeypatch, {"p": _pipe(sources=["orders"])}))
    assert "pipeline 'p'" in text and "use one" in text


def test_source_keys_with_upstream_is_refused(tmp_path, monkeypatch):
    text = _refusal(lambda: _load(
        tmp_path, monkeypatch, {"p": _pipe()},
        extra_attrs={"source_config": {
            "upstream": {"component": "elsewhere", "pipeline": "x"},
        }},
    ))
    assert "pipeline 'p'" in text and "upstream" in text and "use one" in text


def test_two_keys_naming_one_table_are_refused_naming_both(tmp_path, monkeypatch):
    keys = ["dlt/main/main/orders", "dlt/other/main/Orders"]
    text = _refusal(lambda: _load(tmp_path, monkeypatch, {"p": _pipe(source_keys=keys)}))
    assert "pipeline 'p'" in text and keys[0] in text and keys[1] in text


def test_table_config_naming_a_table_outside_the_keys_is_refused(tmp_path, monkeypatch):
    text = _refusal(lambda: _load(tmp_path, monkeypatch, {"p": _pipe(
        table_config={"gadgets": {"primary_key": "id"}})}))
    assert "pipeline 'p'" in text and "gadgets" in text


def test_row_filters_naming_a_table_outside_the_keys_is_refused(tmp_path, monkeypatch):
    text = _refusal(lambda: _load(tmp_path, monkeypatch, {"p": _pipe(
        row_filters={"gadgets": [{"column": "id", "op": "not_null"}]})}))
    assert "pipeline 'p'" in text and "gadgets" in text


def test_table_config_matches_the_keys_table_names(tmp_path, monkeypatch):
    _, spy = _load(tmp_path, monkeypatch, {"p": _pipe(
        source_keys=["dlt/main/main/Orders"],
        table_config={"orders": {"primary_key": "id", "cursor": "id", "initial_value": 0}})})
    assert spy.last["config"].hints["orders"]["primary_key"] == "id"


def test_the_pipeline_sources_function_refuses_alone():
    with pytest.raises(ValueError, match="pipeline 'q'"):
        pipeline_sources("q", {"source_keys": "dlt/a/b/c"})


# --- 3. row_filters on a keyed pipeline ---------------------------------------------
def test_row_filters_filter_the_table_a_key_names(tmp_path, monkeypatch):
    spy = _Spy(monkeypatch)
    load_component(tmp_path, monkeypatch, tables=("unused",), pipelines={"p": {
        "name": "alpha", "dest_schema": "raw", "source_keys": ["dlt/main/main/items"],
        "row_filters": {"items": [{"column": "tag", "op": "=", "value": "keep"}]},
    }})
    db = tmp_path / "source.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, tag TEXT)")
    conn.executemany("INSERT INTO items VALUES (?, ?)", [(1, "keep"), (2, "drop")])
    conn.commit()
    conn.close()

    call = spy.last
    assert call["query_callback"] is not None
    source_config = {
        "type": "sql_database", "drivername": "sqlite",
        "credentials": f"sqlite:///{db.as_posix()}", "database": "main", "schema": "main",
    }
    dest_config = {
        "type": "duckdb", "drivername": "duckdb", "credentials": str(tmp_path / "x.duckdb"),
        "database": "warehouse", "schema": "raw",
    }
    wh = tmp_path / "out.duckdb"
    runnable = build_dlt_runnables(
        call["sources"], source_config, dest_config, call["config"],
        query_callback=call["query_callback"],
        destination_override=dlt.destinations.duckdb(str(wh)),
    )[0]
    runnable.run()
    con = duckdb.connect(str(wh), read_only=True)
    try:
        assert sorted(r[0] for r in con.execute("SELECT id FROM raw.items").fetchall()) == [1]
    finally:
        con.close()


# --- 4. the dev loader -------------------------------------------------------------
def _defs_file(tmp_path: Path, pipeline: Dict[str, Any]) -> str:
    doc = {
        "type": "dag_tools.DltPipelineComponent",
        "attributes": {
            "source_config": {
                "type": "sql_database", "drivername": "sqlite",
                "credentials": f"sqlite:///{(tmp_path / 's.db').as_posix()}",
                "database": "main", "schema": "main",
            },
            "dest_config": {
                "type": "duckdb", "drivername": "duckdb",
                "credentials": (tmp_path / "w.duckdb").as_posix(),
                "database": "warehouse", "schema": "raw",
            },
            "pipelines": {"p": pipeline},
        },
    }
    path = tmp_path / "defs.yaml"
    path.write_text(yaml.safe_dump(doc), encoding="utf-8")
    return str(path)


def test_the_dev_loader_reads_the_same_tables_as_the_component(tmp_path, monkeypatch):
    defs, _ = _load(tmp_path / "c", monkeypatch, {"p": _pipe()})
    component_tables = {k.path[-1] for a in _assets(defs) for k in a.keys}
    runnables = build_runnables_from_defs(_defs_file(tmp_path, _pipe()), pipeline="p")
    assert {t for r in runnables for t in r.tables} == component_tables == {"orders", "customers"}


def test_tables_narrow_a_keyed_pipeline(tmp_path):
    runnables = build_runnables_from_defs(
        _defs_file(tmp_path, _pipe()), pipeline="p", tables=["orders"]
    )
    assert sorted(t for r in runnables for t in r.tables) == ["orders"]


def test_a_table_matching_no_key_is_refused(tmp_path):
    with pytest.raises(DefsError, match="gadgets"):
        build_runnables_from_defs(_defs_file(tmp_path, _pipe()), pipeline="p", tables=["gadgets"])


def test_the_dev_loader_refuses_what_the_component_refuses(tmp_path):
    with pytest.raises(DefsError, match="pipeline 'p'"):
        build_runnables_from_defs(
            _defs_file(tmp_path, _pipe(sources=["orders"])), pipeline="p"
        )


# --- 5. settings keep strings as written -------------------------------------------
class _Old(Component, Resolvable, Model):
    """What ``dest_config`` was typed as before: it reads quoted digits as numbers."""

    dest_config: Dict[str, Any]

    def build_defs(self, context: Any) -> dg.Definitions:
        return dg.Definitions()


def test_a_quoted_digit_value_stays_a_string():
    component = DltPipelineComponent.resolve_from_yaml(json.dumps({
        "source_config": {"drivername": "sqlite"},
        "dest_config": {"bucket_url": "s3://b", "prefix": "2024"},
    }))
    assert component.dest_config["prefix"] == "2024"
    assert isinstance(component.dest_config["prefix"], str)


def test_control_the_old_field_type_made_it_a_number():
    old = _Old.resolve_from_yaml(
        json.dumps({"dest_config": {"bucket_url": "s3://b", "prefix": "2024"}})
    )
    assert old.dest_config["prefix"] == 2024


def test_staging_config_keeps_strings_and_defaults_to_none():
    component = DltPipelineComponent.resolve_from_yaml(json.dumps({
        "source_config": {"drivername": "sqlite"}, "dest_config": {"drivername": "duckdb"},
        "staging_config": {"prefix": "2024"},
    }))
    assert component.staging_config == {"prefix": "2024"}
    bare = DltPipelineComponent.resolve_from_yaml(json.dumps({
        "source_config": {"drivername": "sqlite"}, "dest_config": {"drivername": "duckdb"},
    }))
    assert bare.staging_config is None


# --- 6. templates still render -----------------------------------------------------
def test_a_templated_port_still_resolves_to_an_int(monkeypatch):
    monkeypatch.setenv("X_PORT", "5432")
    component = DltPipelineComponent.resolve_from_yaml(json.dumps({
        "source_config": {"drivername": "postgresql", "port": "{{ env('X_PORT') }}"},
        "dest_config": {"drivername": "duckdb", "port": "{{ env('X_PORT') }}"},
        "staging_config": {"port": "{{ env('X_PORT') }}"},
    }))
    assert component.source_config["port"] == 5432
    assert isinstance(component.source_config["port"], int)
    assert component.dest_config["port"] == 5432
    assert component.staging_config["port"] == 5432


def test_references_and_env_mappings_pass_through_unchanged():
    component = DltPipelineComponent.resolve_from_yaml(json.dumps({
        "source_config": {"connection": {"component": "c", "name": "n"}, "password": {"env": "PW"}},
        "dest_config": {"io_manager": {"component": "c", "name": "n"}},
    }))
    assert component.source_config["connection"] == {"component": "c", "name": "n"}
    assert component.source_config["password"] == {"env": "PW"}
    assert component.dest_config["io_manager"] == {"component": "c", "name": "n"}
