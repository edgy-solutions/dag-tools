"""Records a known gap: with ``env:`` set, the broker and the catalog name one asset differently.

ADR-0002 says the broker's routing key is the URN the catalog gives the asset, derived
the same way (``physical_urn_for``). ``DatahubLineageComponent`` later gained ``env``
(default unset): when it is set, every URN the sensor builds carries that environment.
``physical_urn_for`` has no component configuration, so it never sees ``env`` and still
derives the environment from the key, which is PROD when the key names none.

Unset, the two agree (``test_broker_physical_urn_identity.py``). Set, they differ in the
environment segment only. This file records that difference as it is today. Wiring
``env`` (and ``platform_mappings``) into the broker is URN code, which is frozen; when a
ruled fix lands, this test is expected to fail, and should then be turned into an
agreement pin.
"""

from __future__ import annotations

import types

import pytest

from dag_tools.domain_broker.main import physical_urn_for

HARBOUR_KEY = ["quay-svc", "harbour-lake", "manifests", "berth_log"]


def _record(asset_key):
    return types.SimpleNamespace(
        asset_key=list(asset_key), urn=None, tags={},
        io_manager_key="io_manager", io_manager_family="s3_parquet",
        io_manager_class="DuckDBIOManager",
    )


def _io_manager(source_type="s3_parquet", uri="s3://harbour-lake/manifests/berth_log/"):
    return types.SimpleNamespace(
        physical_coordinates=lambda key: {
            "source_type": source_type, "physical_uri": uri, "credentials": {},
        }
    )


def _catalog_urn(env):
    """The URN the sensor builds, the way ``DatahubLineageComponent.build_defs`` binds it."""
    component = pytest.importorskip(
        "dag_tools.components.datahub_lineage.component",
        reason="datahub plugin absent: the converter under test cannot be imported",
    )
    from dag_tools.components.datahub_lineage.platforms import (
        FILESYSTEM_PLATFORMS,
        resolve_platform,
    )

    return component.asset_keys_to_dataset_urn_converter(
        HARBOUR_KEY,
        platform=resolve_platform("s3_parquet"),
        filesystem_platforms=list(FILESYSTEM_PLATFORMS),
        env=component._fixed_env(env),
    ).urn()


def test_unset_env_broker_and_catalog_agree():
    assert physical_urn_for(_record(HARBOUR_KEY), _io_manager()) == _catalog_urn(None)


def test_set_env_broker_still_derives_prod_while_the_catalog_uses_it():
    """The gap, recorded: the catalog says DEV, the broker still says PROD."""
    catalog = _catalog_urn("dev")
    broker = physical_urn_for(_record(HARBOUR_KEY), _io_manager())

    assert catalog == "urn:li:dataset:(urn:li:dataPlatform:s3,quay-svc.harbour-lake/manifests/berth_log,DEV)"
    assert broker == "urn:li:dataset:(urn:li:dataPlatform:s3,quay-svc.harbour-lake/manifests/berth_log,PROD)"
    # Only the environment segment differs: the platform and the name agree.
    assert broker.rsplit(",", 1)[0] == catalog.rsplit(",", 1)[0]
