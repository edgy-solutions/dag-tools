from typing import Any, Callable, Mapping, Optional

from dagster import AssetKey, AssetSpec
from dagster_dbt import DagsterDbtTranslator

from dag_tools.utils.translation_registry import AssetNormalizationRegistry


class NormalizingDbtTranslator(DagsterDbtTranslator):
    """Names every dbt node, and every upstream of one, through ``AssetNormalizationRegistry``."""

    def __init__(
        self,
        settings: Any = None,
        io_manager_key: Optional[str] = None,
        translation: Optional[Callable[[AssetSpec, Mapping[str, Any]], AssetSpec]] = None,
    ) -> None:
        super().__init__(settings)
        self._io_manager_key = io_manager_key
        self._translation = translation

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> AssetKey:
        return AssetNormalizationRegistry.apply(dbt_resource_props)

    def get_asset_spec(self, manifest: Mapping[str, Any], unique_id: str, project: Any) -> AssetSpec:
        spec = super().get_asset_spec(manifest, unique_id, project)
        if self._io_manager_key and not unique_id.startswith("source."):
            spec = spec.with_io_manager_key(self._io_manager_key)
        if self._translation is not None:
            spec = self._translation(spec, self.get_resource_props(manifest, unique_id))
        return spec
