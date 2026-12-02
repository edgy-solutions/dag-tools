"""The synthetic versioned amounts, as a consumer of the asset would see them.

The shape is read back from parquet, because a WBS number such as ``1.1`` is
what an inferring reader turns into a float. The figures are not pinned, except
that the set keeps the gaps between versions a reader has to survive.
"""
from __future__ import annotations

import types

import pytest

pytest.importorskip("pyarrow")
pytest.importorskip("polars")
pytest.importorskip("pandas")   # arrow.py imports pandas at module level
pytest.importorskip("s3fs")     # ...and s3fs

import polars as pl
from dagster import materialize

from dag_tools.domain_broker.main import physical_urn_for
from dag_tools.io_managers.arrow import ConfigurableArrowIOManager, LocalFSConfig
from dag_tools.user_deployment.mesh_demo_assets import (
    EV_VERSIONS_CSV,
    build_demo_defs,
    ev_versions,
)

GRAIN = ["control_account", "version", "period"]
WBS = ["wbs_2", "wbs_3", "wbs_4", "wbs_5"]


@pytest.fixture(scope="module")
def frame(tmp_path_factory) -> pl.DataFrame:
    root = tmp_path_factory.mktemp("ev_versions")
    iom = ConfigurableArrowIOManager(fs=LocalFSConfig(), uri_base=str(root))
    assert materialize([ev_versions], resources={"mesh_demo_io": iom}).success
    written = list(root.rglob("*.parquet"))
    assert written, "the asset produced no parquet"
    return pl.read_parquet(written)


def test_the_types_a_reader_gets(frame):
    assert dict(frame.schema) == {
        **{c: pl.String for c in ["program_id", *WBS, *GRAIN]},
        "amount": pl.Float64,
    }


def test_no_value_is_null_or_non_finite(frame):
    assert frame.null_count().sum_horizontal().item() == 0
    assert frame["amount"].is_finite().all()


def test_the_grain_is_unique(frame):
    assert frame.height > 1
    assert frame.select("program_id", *GRAIN).is_duplicated().sum() == 0


def test_the_grain_is_not_unique_without_the_version(frame):
    """The control: the version is what makes a row one row."""
    without = [c for c in GRAIN if c != "version"]
    assert frame.select("program_id", *without).is_duplicated().any()


def test_there_is_one_program_and_three_versions(frame):
    assert frame["program_id"].n_unique() == 1
    assert frame["version"].n_unique() == 3


def test_the_versions_do_not_cover_the_same_accounts(frame):
    """Some pair of versions each has an account the other lacks."""
    accounts = [
        set(frame.filter(pl.col("version") == v)["control_account"])
        for v in frame["version"].unique()
    ]
    assert any(a - b and b - a for a in accounts for b in accounts)


def test_a_control_account_has_one_wbs_path(frame):
    paths = frame.group_by("control_account").agg(pl.struct(*WBS).n_unique().alias("paths"))
    assert paths["paths"].to_list() == [1] * paths.height


def test_some_accounts_take_more_than_one_row_in_a_version(frame):
    rows = frame.group_by("control_account", "version").len()
    assert rows["len"].max() > 1


def test_the_csv_ships_inside_the_package():
    parts = EV_VERSIONS_CSV.parts
    assert "dag_tools" in parts and EV_VERSIONS_CSV.is_file()


def test_the_demo_definitions_carry_it_beside_the_others():
    graph = build_demo_defs().resolve_asset_graph()
    keys = {key.to_user_string() for key in graph.get_all_asset_keys()}
    assert {"ev_versions", "ev_fixture", "mesh_demo_customers"} <= keys


def test_a_deployment_with_demo_mode_off_does_not_have_it(monkeypatch):
    from dag_tools.user_deployment import definitions

    monkeypatch.delenv("DAG_TOOLS_GRIST_CONFIG", raising=False)
    monkeypatch.delenv("DATAHUB_SERVER", raising=False)

    def keys() -> set[str]:
        graph = definitions._build_combined_defs().resolve_asset_graph()
        return {key.to_user_string() for key in graph.get_all_asset_keys()}

    monkeypatch.setenv("DAG_TOOLS_DEMO_MODE", "true")
    assert "ev_versions" in keys()  # the control
    monkeypatch.delenv("DAG_TOOLS_DEMO_MODE")
    assert "ev_versions" not in keys()


def test_the_broker_names_it_as_the_grant_must(monkeypatch):
    monkeypatch.setenv("DAG_TOOLS_DEMO_S3_BUCKET", "a-bucket")
    monkeypatch.setenv("MESH_DEMO_PREFIX", "a-prefix")
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://object-store:9000")
    record = types.SimpleNamespace(
        asset_key=["ev_versions"], io_manager_key="mesh_demo_io"
    )
    urn = physical_urn_for(record, build_demo_defs().resources["mesh_demo_io"])
    assert urn == "urn:li:dataset:(urn:li:dataPlatform:s3,ev_versions,PROD)"
