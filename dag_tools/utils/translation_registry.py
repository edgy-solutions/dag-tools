from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from dagster import AssetKey

class AssetNormalizationRegistry:
    """Centralized registry for stripping connector prefixes and injecting lineage paths.
    
    This abstracts source-specific normalization (e.g., Airbyte, DLT) out of the DBT component 
    so that downstream consumers do not get polluted with ad-hoc logic.
    """
    
    # Generic mappings for standard ingestion tools
    PREFIX_MAPPING: Dict[str, List[str]] = {
        "_airbyte_raw_": ["airbyte", "raw"],
        "airbyte_": ["airbyte"],
        "dlt_": ["dlt"]
    }

    # Physical (database, schema, table) -> the key of the asset that fills it,
    # grouped by the case-folded name.
    _TABLES: Dict[Tuple[str, ...], Dict[Tuple[str, ...], AssetKey]] = {}

    @classmethod
    def register_prefix(cls, prefix: str, lineage: List[str]) -> None:
        """Allows external systems (like Airbyte or DLT components) to dynamically inject normalizations."""
        cls.PREFIX_MAPPING[prefix] = lineage

    @classmethod
    def register_table(
        cls, database: Optional[str], schema: Optional[str], table: str, key: Sequence[str]
    ) -> None:
        """Names the asset that fills a physical table, for tables a prefix rule cannot place.

        The latest registration of a table stands.
        """
        path = (database or "", schema or "", table)
        group = cls._TABLES.setdefault(tuple(p.lower() for p in path), {})
        group[path] = AssetKey(list(key))

    @classmethod
    def _registered_key(cls, node_info: Mapping[str, Any], identifier: str) -> Optional[AssetKey]:
        path = (node_info.get("database") or "", node_info.get("schema") or "", identifier)
        group = cls._TABLES.get(tuple(p.lower() for p in path), {})
        if path in group:
            return group[path]
        # A warehouse may fold case; two tables that differ only by case are not guessed at.
        return next(iter(group.values())) if len(group) == 1 else None

    @classmethod
    def get_known_asset_prefixes(cls) -> List[str]:
        """Returns the list of top-level asset prefixes (e.g., 'dbt', 'dlt', 'airbyte') known to the registry."""
        prefixes = {"dbt"}
        for lineage in cls.PREFIX_MAPPING.values():
            if lineage:
                prefixes.add(lineage[0])
        return list(prefixes)

    @classmethod
    def apply(cls, node_info: Mapping[str, Any]) -> AssetKey:
        """Translates a DBT node's physical model name into a standardized Dagster AssetKey."""
        path: List[str] = ["dbt"]
        
        identifier = node_info.get("identifier", node_info.get("name", ""))
        
        # We only apply complex physical stripping to `source` models
        if node_info.get("resource_type") == "source":
            registered = cls._registered_key(node_info, identifier)
            if registered is not None:
                return registered
            for prefix, lineage in cls.PREFIX_MAPPING.items():
                if identifier.startswith(prefix):
                    identifier = identifier.replace(prefix, "", 1)
                    path = list(lineage)
                    break
            else:
                source_name = node_info.get("source_name", "")
                if source_name.startswith("airbyte"):
                    path = ["airbyte"]
                elif source_name.startswith("dlt"):
                    path = ["dlt"]
                else:
                    path = []
                    
        # Append database hierarchy
        if node_info.get("database"):
            path.append(node_info["database"])
            
        if node_info.get("schema"):
            path.extend([node_info["schema"], identifier])
        else:
            path.append(identifier)
            
        return AssetKey(path)
