from typing import Any, Callable, Mapping, Optional

from dagster import AssetKey, AssetSpec, Nothing
from dagster_dbt import DagsterDbtTranslator

from dag_tools.utils.translation_registry import AssetNormalizationRegistry

#: Dagster's `SYSTEM_METADATA_KEY_DAGSTER_TYPE`, which is not exported: the output type of a spec.
_DAGSTER_TYPE = "dagster/dagster_type"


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
            # The key is for READING the model; dbt writes the table itself and dagster-dbt
            # yields `Output(None)`. Without a declared type a spec with an IO manager gets
            # `Any`, and the IO manager is handed that None (a SQL one refuses it). `Nothing`
            # keeps the key for loading and never calls `handle_output`.
            spec = spec.with_io_manager_key(self._io_manager_key).merge_attributes(
                metadata={_DAGSTER_TYPE: Nothing}
            )
        if self._translation is not None:
            spec = self._translation(spec, self.get_resource_props(manifest, unique_id))
        return spec
