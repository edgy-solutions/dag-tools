"""The lineage sensor and upstream URNs an asset declares on its definition.

The dlt translator puts `datahub.inputs` (each source with its real platform) on the
asset's definition metadata. These tests run the sensor's own lineage extractor over a
real materialization and check what it publishes as the asset's upstreams.
"""
from typing import Any, Dict, List

import dagster as dg
import pytest

pytest.importorskip("datahub_dagster_plugin")

SOURCE_KEY = ["char_src", "harbor", "crates"]
TABLE_KEY = ["dlt", "char_wh", "landing___crates"]
POSTGRES = "urn:li:dataset:(urn:li:dataPlatform:postgres,char_src.harbor.crates,PROD)"
DAGSTER_FALLBACK = "urn:li:dataset:(urn:li:dataPlatform:dagster,char_src.harbor.crates,PROD)"
TABLE = "urn:li:dataset:(urn:li:dataPlatform:clickhouse,char_wh.landing___crates,PROD)"


class _Log:
    def info(self, *a: Any, **k: Any) -> None: ...
    def warning(self, *a: Any, **k: Any) -> None: ...
    def error(self, *a: Any, **k: Any) -> None: ...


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


def _extractor(monkeypatch: pytest.MonkeyPatch) -> Any:
    """The component's own asset_lineage_extractor, as it hands it to the plugin."""
    import dag_tools.components.datahub_lineage.component as component

    captured: Dict[str, Any] = {}
    real = component._make_datahub_sensor

    def capture(**kwargs: Any) -> Any:
        captured["config"] = kwargs["config"]
        return real(**kwargs)

    monkeypatch.setattr(component, "_make_datahub_sensor", capture)
    component.DatahubLineageComponent(datahub_config={"server": "http://datahub-gms:8080"}).build_defs(None)
    return captured["config"].asset_lineage_extractor


def _run(monkeypatch: pytest.MonkeyPatch, definition_metadata: Dict[str, Any],
         materialization_metadata: Dict[str, Any]) -> Dict[str, Any]:
    source = dg.AssetSpec(key=SOURCE_KEY)

    @dg.asset(key=TABLE_KEY, deps=[source], metadata=definition_metadata)
    def table() -> dg.MaterializeResult:
        return dg.MaterializeResult(metadata={"destination_name": "clickhouse", **materialization_metadata})

    defs = dg.Definitions(assets=[source, table])
    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize([table], instance=instance)
    assert result.success

    class Ctx:
        repository_def = defs.get_repository_def()
        dagster_run = result.dagster_run
        log = _Log()

    Ctx.instance = instance
    graph = _Graph()
    lineage = _extractor(monkeypatch)(Ctx(), _Generator(), graph)
    upstream_aspects = [m.aspect for m in graph.mcps
                        if m.entityUrn == TABLE and type(m.aspect).__name__ == "UpstreamLineageClass"]
    return {
        "inputs": sorted(u.urn() for v in lineage.values() for u in v.inputs),
        "outputs": sorted(u.urn() for v in lineage.values() for u in v.outputs),
        "upstream_lineage": sorted(u.dataset for a in upstream_aspects for u in a.upstreams),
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
