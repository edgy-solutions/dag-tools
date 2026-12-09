"""What a pipeline reads: table names, or the asset keys an earlier stage wrote.

The component and the dev loader (``dagtools dlt``) both call
:func:`pipeline_sources`, so a local run reads what the deployed asset reads.
"""
from typing import Any, Dict, List, Mapping, Optional, Tuple, Union

from dagster import AssetKey

MIN_SEGMENTS = 3
#: A lance source reads datasets, whose keys the document-tables component writes as
#: ``<prefix>/<table>``: a database is not part of them.
LANCE_MIN_SEGMENTS = 2


def pipeline_sources(
    pipeline_key: str,
    attrs: Mapping[str, Any],
    source_config: Optional[Mapping[str, Any]] = None,
) -> Tuple[List[Union[str, AssetKey]], List[str]]:
    """``(what to pass as sources, table names)`` for one pipeline's YAML.

    Table names are the lower-cased last segment of each key, which is what
    ``process_sources`` uses, and what ``table_config`` and ``row_filters`` match.
    ``source_config`` is the one as written (before ``upstream`` is resolved).
    """
    raw_keys = attrs.get("source_keys")
    sources = list(attrs.get("sources") or [])
    if raw_keys is None:
        return sources, [str(s) for s in sources]
    if sources:
        raise ValueError(
            f"pipeline '{pipeline_key}': source_keys and sources are both set; use one"
        )
    if (source_config or {}).get("upstream") is not None:
        raise ValueError(
            f"pipeline '{pipeline_key}': source_keys and source_config.upstream are both "
            f"set; use one. upstream derives the keys itself"
        )
    if not isinstance(raw_keys, (list, tuple)):
        raise ValueError(
            f"pipeline '{pipeline_key}': source_keys must be a list of asset key strings"
        )
    keys: List[AssetKey] = []
    names: List[str] = []
    seen: Dict[str, str] = {}
    for entry in raw_keys:
        if not isinstance(entry, str) or not entry.strip():
            raise ValueError(
                f"pipeline '{pipeline_key}': source_keys entry {entry!r} is not a "
                f"non-empty string"
            )
        key = AssetKey.from_user_string(entry)
        if (source_config or {}).get("type") == "lance":
            if len(key.path) < LANCE_MIN_SEGMENTS:
                raise ValueError(
                    f"pipeline '{pipeline_key}': source_keys entry {entry!r} has "
                    f"{len(key.path)} segment(s); a lance source needs at least "
                    f"{LANCE_MIN_SEGMENTS} (schema/dataset)"
                )
        elif len(key.path) < MIN_SEGMENTS:
            raise ValueError(
                f"pipeline '{pipeline_key}': source_keys entry {entry!r} has "
                f"{len(key.path)} segment(s); a key needs at least {MIN_SEGMENTS} "
                f"(database/schema/table), or the table would be skipped"
            )
        name = key.path[-1].lower()
        if name in seen:
            raise ValueError(
                f"pipeline '{pipeline_key}': source_keys {seen[name]!r} and {entry!r} "
                f"both name table {name!r}; one pipeline holds one key per table"
            )
        seen[name] = entry
        keys.append(key)
        names.append(name)
    return list(keys), names


def narrow_keys(
    pipeline_key: str, sources: List[Union[str, AssetKey]], names: List[str], tables: List[str]
) -> List[Union[str, AssetKey]]:
    """The keys whose table name is in ``tables``; a name matching no key is refused."""
    wanted = [t.lower() for t in tables]
    unknown = [t for t in wanted if t not in names]
    if unknown:
        raise ValueError(
            f"pipeline '{pipeline_key}': --tables names {unknown}, which match no "
            f"table of this pipeline. Tables: {sorted(names)}"
        )
    return [s for s, n in zip(sources, names) if n in wanted]
