"""The DataHub lineage component's opt-in fixed ``env``.

Unset (the default), URNs take their environment from the asset key, else prod, exactly
as before. Set, every URN the sensor builds carries it: datasets named from asset keys,
and the plugin's own dagster-platform datasets and jobs.
"""
from __future__ import annotations

from typing import Any, Dict, Optional

import pytest

from dag_tools.components.datahub_lineage import component
from dag_tools.components.datahub_lineage.component import (
    DatahubLineageComponent,
    _fixed_env,
    asset_keys_to_dataset_urn_converter,
)

SERVER = {"server": "http://datahub-gms:8080"}


def _config(monkeypatch: pytest.MonkeyPatch, env: Optional[str] = None) -> Any:
    """The plugin config the component hands to the sensor factory."""
    captured: Dict[str, Any] = {}
    real = component._make_datahub_sensor

    def capture(**kwargs: Any) -> Any:
        captured["config"] = kwargs["config"]
        return real(**kwargs)

    monkeypatch.setattr(component, "_make_datahub_sensor", capture)
    fields: Dict[str, Any] = {"datahub_config": SERVER}
    if env is not None:
        fields["env"] = env
    DatahubLineageComponent(**fields).build_defs(None)
    return captured["config"]


def test_the_converter_reads_the_environment_from_the_key_when_none_is_fixed() -> None:
    assert asset_keys_to_dataset_urn_converter(["clickhouse", "wh", "crates"]).urn() == \
        "urn:li:dataset:(urn:li:dataPlatform:clickhouse,wh.crates,PROD)"
    assert asset_keys_to_dataset_urn_converter(["dev", "harbor", "crates"]).urn() == \
        "urn:li:dataset:(urn:li:dataPlatform:unknown,dev.harbor.crates,DEV)"


def test_a_fixed_environment_replaces_the_key_s_and_keeps_the_name() -> None:
    assert asset_keys_to_dataset_urn_converter(["dev", "harbor", "crates"], env="PROD").urn() == \
        "urn:li:dataset:(urn:li:dataPlatform:unknown,dev.harbor.crates,PROD)"
    assert asset_keys_to_dataset_urn_converter(["clickhouse", "wh", "crates"], env="QA").urn() == \
        "urn:li:dataset:(urn:li:dataPlatform:clickhouse,wh.crates,QA)"


def test_the_fixed_environment_is_checked_and_upper_cased() -> None:
    assert _fixed_env(None) is None
    assert _fixed_env("") is None
    assert _fixed_env(" prod ") == "PROD"
    with pytest.raises(ValueError, match="env must be one of"):
        _fixed_env("harbourside")


def test_by_default_the_component_leaves_every_environment_as_it_was(monkeypatch: pytest.MonkeyPatch) -> None:
    config = _config(monkeypatch)
    assert DatahubLineageComponent(datahub_config=SERVER).env is None
    assert config.env == "PROD"  # the plugin's own default
    assert config.asset_keys_to_dataset_urn_converter(["dev", "harbor", "crates"]).urn() == \
        "urn:li:dataset:(urn:li:dataPlatform:unknown,dev.harbor.crates,DEV)"


def test_a_fixed_environment_reaches_the_converter_and_the_plugin(monkeypatch: pytest.MonkeyPatch) -> None:
    config = _config(monkeypatch, env="dev")
    assert config.env == "DEV"
    assert config.asset_keys_to_dataset_urn_converter(["clickhouse", "wh", "crates"]).urn() == \
        "urn:li:dataset:(urn:li:dataPlatform:clickhouse,wh.crates,DEV)"
    assert config.asset_keys_to_dataset_urn_converter(["prod", "harbor", "crates"]).urn() == \
        "urn:li:dataset:(urn:li:dataPlatform:unknown,prod.harbor.crates,DEV)"


def test_a_mistyped_environment_fails_when_definitions_load(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValueError, match="env must be one of"):
        _config(monkeypatch, env="harbourside")
