"""The lineage sensor and upstream URNs an asset declares on its definition.

The dlt translator puts `datahub.inputs` (each source with its real platform) on the
asset's definition metadata. These tests run the sensor's own lineage extractor over a
real materialization and check what it publishes as the asset's upstreams.
"""
from typing import Any, Dict, List, Optional

import dagster as dg
import pytest

pytest.importorskip("datahub_dagster_plugin")

SOURCE_KEY = ["char_src", "harbor", "crates"]
TABLE_KEY = ["dlt", "char_wh", "landing___crates"]
POSTGRES = "urn:li:dataset:(urn:li:dataPlatform:postgres,char_src.harbor.crates,PROD)"
DAGSTER_FALLBACK = "urn:li:dataset:(urn:li:dataPlatform:dagster,char_src.harbor.crates,PROD)"
TABLE = "urn:li:dataset:(urn:li:dataPlatform:clickhouse,char_wh.landing___crates,PROD)"


class _Log:
    def __init__(self) -> None:
        self.warnings: List[str] = []

    def info(self, *a: Any, **k: Any) -> None: ...

    def warning(self, msg: Any, *a: Any, **k: Any) -> None:
        self.warnings.append(str(msg))

    def error(self, *a: Any, **k: Any) -> None: ...


class _GraphThatCannotRead:
    """An asset graph whose lookups fail, as for a key the graph does not hold."""

    def get(self, key: Any) -> Any:
        raise KeyError(key)


class _RepositoryThatCannotRead:
    def __init__(self, real: Any) -> None:
        self._real = real
        self.asset_graph = _GraphThatCannotRead()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)


class _Generator:
    """Stands in for the plugin's DagsterGenerator: the parts the extractor calls."""

    class config:
        materialize_dependencies = False

    @staticmethod
    def dataset_urn_from_asset(path: List[str]) -> Any:
        from datahub.utilities.urns.dataset_urn import DatasetUrn

        return DatasetUrn(platform="dagster", name=".".join(path), env="PROD")

    def emit_asset(self, *a: Any, **k: Any) -> None: ...


class _Graph:
    def __init__(self) -> None:
        self.mcps: List[Any] = []

    def emit_mcp(self, mcp: Any) -> None:
        self.mcps.append(mcp)


def _extractor(monkeypatch: pytest.MonkeyPatch, **fields: Any) -> Any:
    """The component's own asset_lineage_extractor, as it hands it to the plugin."""
    import dag_tools.components.datahub_lineage.component as component

    captured: Dict[str, Any] = {}
    real = component._make_datahub_sensor

    def capture(**kwargs: Any) -> Any:
        captured["config"] = kwargs["config"]
        return real(**kwargs)

    monkeypatch.setattr(component, "_make_datahub_sensor", capture)
    component.DatahubLineageComponent(
        datahub_config={"server": "http://datahub-gms:8080"}, **fields
    ).build_defs(None)
    return captured["config"].asset_lineage_extractor


def _run(monkeypatch: pytest.MonkeyPatch, definition_metadata: Dict[str, Any],
         materialization_metadata: Dict[str, Any], *, source_key: List[str] = SOURCE_KEY,
         fields: Optional[Dict[str, Any]] = None, graph_cannot_read: bool = False,
         table_urn: str = TABLE) -> Dict[str, Any]:
    source = dg.AssetSpec(key=source_key)

    @dg.asset(key=TABLE_KEY, deps=[source], metadata=definition_metadata)
    def table() -> dg.MaterializeResult:
        return dg.MaterializeResult(metadata={"destination_name": "clickhouse", **materialization_metadata})

    defs = dg.Definitions(assets=[source, table])
    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize([table], instance=instance)
    assert result.success

    repository_def = defs.get_repository_def()
    log = _Log()

    class Ctx:
        dagster_run = result.dagster_run

    Ctx.repository_def = _RepositoryThatCannotRead(repository_def) if graph_cannot_read else repository_def
    Ctx.log = log
    Ctx.instance = instance
    graph = _Graph()
    lineage = _extractor(monkeypatch, **(fields or {}))(Ctx(), _Generator(), graph)
    upstream_aspects = [m.aspect for m in graph.mcps
                        if m.entityUrn == table_urn and type(m.aspect).__name__ == "UpstreamLineageClass"]
    return {
        "inputs": sorted(u.urn() for v in lineage.values() for u in v.inputs),
        "outputs": sorted(u.urn() for v in lineage.values() for u in v.outputs),
        "upstream_lineage": sorted(u.dataset for a in upstream_aspects for u in a.upstreams),
        "warnings": log.warnings,
    }


def test_upstream_declared_on_the_definition_is_published_without_a_dagster_twin(monkeypatch):
    """What the dlt translator does: the source's real-platform URN is on the definition
    only. It must be the asset's upstream, with no dagster-platform URN for that parent."""
    seen = _run(monkeypatch, {"datahub.inputs": [POSTGRES]}, {})
    assert seen["outputs"] == [TABLE]
    assert seen["inputs"] == [POSTGRES]
    assert seen["upstream_lineage"] == [POSTGRES]


def test_upstream_declared_on_the_materialization_still_counts(monkeypatch):
    seen = _run(monkeypatch, {}, {"datahub.inputs": [POSTGRES]})
    assert seen["inputs"] == [POSTGRES]
    assert seen["upstream_lineage"] == [POSTGRES]


def test_a_parent_with_no_declared_urn_keeps_the_dagster_fallback(monkeypatch):
    seen = _run(monkeypatch, {}, {})
    assert seen["inputs"] == [DAGSTER_FALLBACK]
    assert seen["upstream_lineage"] == [DAGSTER_FALLBACK]


def test_a_declared_urn_for_another_dataset_leaves_the_parent_fallback_in_place(monkeypatch):
    other = "urn:li:dataset:(urn:li:dataPlatform:postgres,char_src.harbor.manifests,PROD)"
    seen = _run(monkeypatch, {"datahub.inputs": [other]}, {})
    assert seen["inputs"] == sorted([other, DAGSTER_FALLBACK])


def test_a_urn_declared_in_both_places_is_published_once(monkeypatch):
    seen = _run(monkeypatch, {"datahub.inputs": [POSTGRES]}, {"datahub.inputs": [POSTGRES]})
    assert seen["inputs"] == [POSTGRES]
    assert seen["upstream_lineage"] == [POSTGRES]


def test_a_definition_that_cannot_be_read_leaves_the_materialization_urns(monkeypatch):
    """A failing read of the definition is logged and skipped: an exception in the
    extractor would end the whole emit, with no flow, no job and no lineage."""
    seen = _run(monkeypatch, {}, {"datahub.inputs": [POSTGRES]}, graph_cannot_read=True)
    assert seen["outputs"] == [TABLE]
    assert seen["inputs"] == [POSTGRES]
    assert seen["upstream_lineage"] == [POSTGRES]
    assert any("Could not read declared upstreams" in w for w in seen["warnings"])


def test_a_urn_that_does_not_parse_does_not_end_the_scan():
    from dag_tools.components.datahub_lineage.component import (
        _declares_parent, asset_keys_to_dataset_urn_converter,
    )

    assert _declares_parent(SOURCE_KEY, ["not-a-urn", POSTGRES], (asset_keys_to_dataset_urn_converter,))


def test_a_converter_that_raises_does_not_end_the_scan():
    from dag_tools.components.datahub_lineage.component import (
        _declares_parent, asset_keys_to_dataset_urn_converter,
    )

    def raises(path: Any, platform: Any) -> Any:
        raise ValueError("cannot convert")

    assert _declares_parent(SOURCE_KEY, [POSTGRES], (raises, asset_keys_to_dataset_urn_converter))


# Both converters can make the URN a parent is declared with. The dlt translator
# declares with the default converter (get_datahub_metadata); an asset whose author
# writes datahub.inputs by hand gets the component's configured one. Each case below
# is a URN that only one of them makes.

def test_a_declared_urn_only_the_default_converter_makes_suppresses_the_twin(monkeypatch):
    """The component's platform list leaves out postgres, so its own converter names the
    parent postgres.harbor.crates; the declared URN is the default converter's."""
    key = ["postgres", "harbor", "crates"]
    declared = "urn:li:dataset:(urn:li:dataPlatform:postgres,harbor.crates,PROD)"
    seen = _run(monkeypatch, {"datahub.inputs": [declared]}, {}, source_key=key,
                fields={"platforms": ["clickhouse"]})
    assert seen["inputs"] == [declared]
    assert seen["upstream_lineage"] == [declared]


def test_a_declared_urn_only_the_bound_converter_makes_suppresses_the_twin(monkeypatch):
    """The component adds oracle to its platform list, so only its own converter strips
    the platform word; the default converter names the parent oracle.harbor.crates."""
    key = ["oracle", "harbor", "crates"]
    declared = "urn:li:dataset:(urn:li:dataPlatform:oracle,harbor.crates,PROD)"
    seen = _run(monkeypatch, {"datahub.inputs": [declared]}, {}, source_key=key,
                fields={"platforms": ["clickhouse", "snowflake", "postgres", "oracle"]})
    assert seen["inputs"] == [declared]
    assert seen["upstream_lineage"] == [declared]


def test_a_fixed_env_leaves_a_declared_upstream_as_declared(monkeypatch):
    """Recorded, not a target. The dlt translator declares its sources when definitions are
    built, with the default converter, so they keep PROD; the component's env reaches the
    URNs the sensor builds. The declared URN still stands in for the parent: no dagster twin."""
    table_dev = TABLE.replace(",PROD)", ",DEV)")
    seen = _run(monkeypatch, {"datahub.inputs": [POSTGRES]}, {}, fields={"env": "DEV"}, table_urn=table_dev)
    assert seen["outputs"] == [table_dev]
    assert seen["inputs"] == [POSTGRES]
    assert seen["upstream_lineage"] == [POSTGRES]
