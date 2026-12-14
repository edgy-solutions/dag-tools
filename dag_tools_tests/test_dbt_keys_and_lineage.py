"""Asset keys and lineage of `CustomDbtProjectComponent`, against a parsed dbt project.

`dbt parse` opens no connection, so no database is needed.
"""
from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path
from typing import Any, Dict, Iterator, Set

import dagster as dg
import pytest

pytest.importorskip("dagster_dbt")
pytest.importorskip("dbt.adapters.postgres")

from dagster_dbt import DbtProject, DbtProjectComponent  # noqa: E402

from dag_tools.components.dbt_project import (  # noqa: E402
    CustomDbtProjectComponent,
    build_dbt_component,
    build_dbt_defs,
)
from dag_tools.utils.translation_registry import AssetNormalizationRegistry  # noqa: E402

FILES = {
    "dbt_project.yml": """
name: shop
version: "1.0.0"
config-version: 2
profile: shop
model-paths: ["models"]
""",
    "profiles.yml": """
shop:
  target: dev
  outputs:
    dev: {type: postgres, host: localhost, port: 5432, user: u, password: p, dbname: lake, schema: marts, threads: 1}
""",
    "models/sources.yml": """
version: 2
sources:
  - name: airbyte_shop
    schema: landing
    tables: [{name: _airbyte_raw_shop_orders}, {name: _airbyte_raw_items}]
  - name: dlt_plant
    database: ingress
    schema: plant
    tables: [{name: history}]
""",
    "models/stg.sql": """
select 1 as id from {{ source('airbyte_shop', '_airbyte_raw_shop_orders') }}
union all select 1 from {{ source('airbyte_shop', '_airbyte_raw_items') }}
union all select 1 from {{ source('dlt_plant', 'history') }}
""",
    "models/passthrough.sql": "{{ config(materialized='ephemeral') }} select * from {{ ref('stg') }}",
    "models/mart.sql": "select * from {{ ref('passthrough') }}",
}


@pytest.fixture(scope="module")
def project_dir(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    # `python -m pytest` does not put the venv's own scripts on PATH.
    path = os.environ.get("PATH", "")
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("PATH", f"{Path(sys.executable).parent}{os.pathsep}{path}")
        if not shutil.which("dbt"):
            pytest.skip("the dbt CLI is not installed next to this interpreter")
        root = tmp_path_factory.mktemp("dbt") / "shop"
        for name, text in FILES.items():
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            (root / name).write_text(text)
        project = DbtProject(root, profiles_dir=root)
        project.preparer.prepare(project)
        yield root


@pytest.fixture(autouse=True)
def _own_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(AssetNormalizationRegistry, "_TABLES", {})


def attributes(project_dir: Path, **extra: Any) -> Dict[str, Any]:
    return {
        "project": {"project_dir": str(project_dir), "profiles_dir": str(project_dir)},
        "prepare_if_dev": False,
        **extra,
    }


def only_asset(defs: dg.Definitions) -> dg.AssetsDefinition:
    (assets,) = defs.assets or []
    assert isinstance(assets, dg.AssetsDefinition)
    return assets


def lineage(defs: dg.Definitions) -> Dict[str, Set[str]]:
    return {
        s.key.to_user_string(): {d.asset_key.to_user_string() for d in s.deps}
        for s in only_asset(defs).specs
    }


def test_upstreams_are_named_the_way_the_assets_are(project_dir):
    """A key is what lineage joins on: a model has to be the same asset seen from below."""
    assert lineage(build_dbt_defs(attributes(project_dir))) == {
        "dbt/lake/marts/stg": {
            "airbyte/raw/lake/landing/shop_orders",
            "airbyte/raw/lake/landing/items",
            "dlt/ingress/plant/history",
        },
        "dbt/lake/marts/mart": {"dbt/lake/marts/stg"},  # through the ephemeral model
    }


def test_a_registered_table_names_the_source(project_dir):
    key = ["airbyte", "raw", "lake", "landing", "shop_", "orders"]
    AssetNormalizationRegistry.register_table("lake", "landing", "_airbyte_raw_shop_orders", key)
    upstream = lineage(build_dbt_defs(attributes(project_dir)))["dbt/lake/marts/stg"]
    assert "airbyte/raw/lake/landing/shop_/orders" in upstream
    assert "airbyte/raw/lake/landing/shop_orders" not in upstream
    assert "airbyte/raw/lake/landing/items" in upstream


def test_the_io_manager_is_set_per_project(project_dir):
    defs = build_dbt_defs(attributes(project_dir, io_manager_key="warehouse"))
    assert {s.metadata["dagster/io_manager_key"] for s in only_asset(defs).specs} == {"warehouse"}
    plain = build_dbt_defs(attributes(project_dir))
    assert all("dagster/io_manager_key" not in s.metadata for s in only_asset(plain).specs)


def test_a_python_asset_reads_a_model_through_the_projects_io_manager(project_dir):
    asked = []

    class Reader(dg.IOManager):
        def handle_output(self, context, obj):
            pass

        def load_input(self, context):
            asked.append(context.asset_key.to_user_string())
            return 5

    @dg.asset(ins={"mart": dg.AssetIn(key=dg.AssetKey(["dbt", "lake", "marts", "mart"]))}, io_manager_key="out")
    def consumer(mart):
        assert mart == 5

    defs = dg.Definitions.merge(
        build_dbt_defs(attributes(project_dir, io_manager_key="warehouse")),
        dg.Definitions(
            assets=[consumer],
            resources={"warehouse": Reader(), "out": dg.mem_io_manager},
            jobs=[dg.define_asset_job("j", selection="consumer")],
        ),
    )
    assert defs.get_job_def("j").execute_in_process().success
    assert asked == ["dbt/lake/marts/mart"]


def test_relative_paths_are_taken_from_the_base_dir(project_dir, monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    name = project_dir.name
    relative = {"project": {"project_dir": name, "profiles_dir": name}, "prepare_if_dev": False}
    assert lineage(build_dbt_defs(relative, project_dir.parent)) == lineage(
        build_dbt_defs(attributes(project_dir))
    )


def test_a_run_resolves_cli_args_without_a_component_tree(project_dir, monkeypatch):
    """The args are resolved inside the run, from a context `build_defs(None)` has to supply."""
    if not hasattr(DbtProjectComponent, "get_cli_args"):
        pytest.skip("this dagster-dbt has no cli_args")
    monkeypatch.setenv("SHOP_TARGET", "prod")
    seen = []

    def execute(self, context, dbt):
        seen.extend(self.get_cli_args(context))
        return iter(())

    monkeypatch.setattr(CustomDbtProjectComponent, "execute", execute)
    args = ["build", "--target", "{{ env('SHOP_TARGET') }}"]
    defs = build_dbt_defs(attributes(project_dir, cli_args=args))
    dg.materialize([only_asset(defs)], raise_on_error=False)
    assert seen == ["build", "--target", "prod"]


def test_cli_args_have_a_default_where_dagster_dbt_has_none(project_dir):
    if hasattr(DbtProjectComponent, "get_cli_args"):
        pytest.skip("the base class resolves them")
    assert build_dbt_component(attributes(project_dir)).get_cli_args(None) == ["build"]


# -- the registry -----------------------------------------------------------


def source(**node: Any) -> Dict[str, Any]:
    return {"resource_type": "source", "source_name": "s", "database": "lake", "schema": "landing", **node}


def test_naming_one_node_does_not_change_the_rules_for_the_next():
    rules = {k: list(v) for k, v in AssetNormalizationRegistry.PREFIX_MAPPING.items()}
    first = AssetNormalizationRegistry.apply(source(identifier="_airbyte_raw_a"))
    second = AssetNormalizationRegistry.apply(source(identifier="_airbyte_raw_b"))
    assert list(first.path) == ["airbyte", "raw", "lake", "landing", "a"]
    assert list(second.path) == ["airbyte", "raw", "lake", "landing", "b"]
    assert AssetNormalizationRegistry.PREFIX_MAPPING == rules


def test_a_registered_table_is_found_whatever_case_the_warehouse_uses():
    AssetNormalizationRegistry.register_table("lake", "landing", "orders", ["k"])
    node = source(database="LAKE", schema="LANDING", identifier="ORDERS")
    assert list(AssetNormalizationRegistry.apply(node).path) == ["k"]


def test_tables_that_differ_only_by_case_are_never_confused():
    AssetNormalizationRegistry.register_table("lake", "landing", "orders", ["lower"])
    AssetNormalizationRegistry.register_table("lake", "landing", "Orders", ["title"])
    apply = AssetNormalizationRegistry.apply
    assert list(apply(source(identifier="orders")).path) == ["lower"]
    assert list(apply(source(identifier="Orders")).path) == ["title"]
    assert list(apply(source(identifier="ORDERS")).path) == ["lake", "landing", "ORDERS"]


def test_a_model_is_never_named_by_a_registered_table():
    AssetNormalizationRegistry.register_table("lake", "landing", "orders", ["k"])
    model = {"resource_type": "model", "name": "orders", "database": "lake", "schema": "landing"}
    assert list(AssetNormalizationRegistry.apply(model).path) == ["dbt", "lake", "landing", "orders"]


def _materialize_like_dagster_dbt(defs: dg.Definitions, warehouse: dg.IOManager) -> dg.ExecuteInProcessResult:
    """Run the project's specs the way a dbt build reports them, without running dbt.

    dagster-dbt yields `Output(value=None)` for each model it built: dbt wrote the table, so
    there is no value. The specs, and so the output types, are the component's own.
    """
    specs = list(only_asset(defs).specs)
    keys = {s.key for s in specs}
    ordered: list = []
    while len(ordered) < len(specs):  # upstream first, as dbt builds them
        done = {s.key for s in ordered}
        ordered += [s for s in specs if s not in ordered and {d.asset_key for d in s.deps} & keys <= done]

    @dg.multi_asset(specs=specs, name="dbt_like")
    def dbt_like():
        for spec in ordered:
            yield dg.Output(None, output_name=spec.key.to_python_identifier())

    return dg.materialize([dbt_like], resources={"warehouse": warehouse}, raise_on_error=False)


def test_a_dbt_build_does_not_hand_its_models_to_the_projects_io_manager(project_dir):
    """The IO manager is for READING a model: dbt writes the table itself.

    A SQL IO manager (Dagster's `DbIOManager`, and the DataHub plugin's subclass of it)
    refuses a `None` output, and a dbt model's output is always `None`. A spec with an IO
    manager and no type gets the type `Any`, so the IO manager was called and every dbt
    run failed with "Unexpected 'None' output value".
    """
    written = []

    class SqlLike(dg.IOManager):
        def handle_output(self, context, obj):
            if obj is None:
                raise dg.DagsterInvariantViolationError("Unexpected 'None' output value.")
            written.append(context.asset_key)

        def load_input(self, context):
            raise AssertionError("nothing reads here")

    result = _materialize_like_dagster_dbt(
        build_dbt_defs(attributes(project_dir, io_manager_key="warehouse")), SqlLike()
    )
    assert result.success, [e.message for e in result.all_events if e.is_failure]
    assert written == []
    assert {e.asset_key.to_user_string() for e in result.get_asset_materialization_events()} == {
        "dbt/lake/marts/stg", "dbt/lake/marts/mart",
    }


def test_the_dbt_asset_declares_its_models_as_nothing_and_keeps_the_io_manager(project_dir):
    """The same property on the asset dagster-dbt builds, not on a copy of its specs."""
    outs = only_asset(build_dbt_defs(attributes(project_dir, io_manager_key="warehouse"))).node_def.output_defs
    assert {(o.dagster_type.is_nothing, o.io_manager_key) for o in outs} == {(True, "warehouse")}


def test_control_without_an_io_manager_the_build_never_reached_one(project_dir):
    """Control: with no `io_manager_key` the outputs were always `Nothing`."""
    class Never(dg.IOManager):
        def handle_output(self, context, obj):
            raise AssertionError("called")

        def load_input(self, context):
            raise AssertionError("called")

    result = _materialize_like_dagster_dbt(build_dbt_defs(attributes(project_dir)), Never())
    assert result.success
