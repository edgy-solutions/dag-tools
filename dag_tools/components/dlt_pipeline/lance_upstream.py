"""``source_config.upstream: {component: <path>}`` for a ``lance`` source: read what a DocumentTablesComponent wrote.

The shape differs from the dlt-to-dlt upstream (``{component, pipeline}``): a document-tables
component has no pipelines, one asset per dataset, and its destination is a Lance URI. The keys
come from the assets the component BUILT; the uri and storage options come from its destination
through the one helper the writer also uses, so the reader opens the path the writer wrote.
"""
import logging
from pathlib import Path
from typing import Any, Dict, List, Mapping, Tuple

import dagster as dg

from dag_tools.documents.mapping import INGESTED_AT_COLUMN

logger = logging.getLogger(__name__)

_SHAPE = "{component: <path under defs>}"
_BESIDE_UPSTREAM = ("uri", "storage_options")


def is_component_upstream(value: Any) -> bool:
    """Whether ``value`` is ``{component}``, the only shape a lance source's upstream takes."""
    return isinstance(value, Mapping) and set(value) == {"component"}


def is_lance(source_config: Mapping[str, Any]) -> bool:
    return (source_config or {}).get("type") == "lance"


def _component_dir(context: Any, path: str) -> str:
    """The folder of the component at ``path``, which a relative destination resolves against."""
    root = getattr(context, "defs_module_path", None) or getattr(context, "root", None)
    if root is None:
        raise ValueError(f"source_config.upstream: cannot find the folder of component {path!r}")
    found = Path(path) if Path(path).is_absolute() else Path(root) / path
    return str(found)


def _incremental_tables(attrs: Mapping[str, Any]) -> List[Tuple[str, str, Any]]:
    """``(table, YAML key, cursor column or None)`` of every table of the pipeline that has a cursor."""
    found: List[Tuple[str, str, Any]] = []
    for table, hint in (attrs.get("hints") or {}).items():
        if isinstance(hint, Mapping) and hint.get("incremental") is not None:
            inc = hint["incremental"]
            column = inc.get("cursor_path") if isinstance(inc, Mapping) else getattr(inc, "cursor_path", None)
            found.append((table, f"hints.{table}.incremental", column))
    for table, spec in (attrs.get("table_config") or {}).items():
        if isinstance(spec, Mapping) and spec.get("cursor"):
            found.append((table, f"table_config.{table}.cursor", spec["cursor"]))
    return found


def _open_on_the_stamp(pipeline_key: str, attrs: Dict[str, Any]) -> Dict[str, Any]:
    """``attrs`` with ``range_start: open`` on every YAML cursor over the writer's stamp column.

    Every row of a bundle shares the stamp, and the shared write pool means a load only sees complete
    bundles, so ``open`` loses nothing; ``closed`` re-reads the last bundle on every run and keeps a hash
    of each of its rows in pipeline state. A cursor on any other column is left as dlt treats it.

    Both spellings are covered. ``table_config.<table>.cursor`` has no ``range_start`` of its own and
    turns into ``hints.<table>.incremental`` only later, so it cannot be refused as ``closed``; when it
    is the stamp and no explicit ``hints.<table>.incremental`` replaces it, the incremental it would
    generate is written here as an explicit hint, ``range_start: open`` added. Explicit hints replace
    a generated incremental whole, and the generated ``primary_key`` is kept.
    """
    raw_hints = attrs.get("hints")
    hints: Dict[str, Any] = dict(raw_hints) if isinstance(raw_hints, Mapping) else {}
    table_config = attrs.get("table_config")
    for table, spec in (table_config.items() if isinstance(table_config, Mapping) else ()):
        if not isinstance(spec, Mapping) or spec.get("cursor") != INGESTED_AT_COLUMN or spec.get("history"):
            continue
        hint = hints.get(table)
        if isinstance(hint, Mapping) and hint.get("incremental") is not None:
            continue  # the explicit hint wins and is checked below
        inc: Dict[str, Any] = {"cursor_path": INGESTED_AT_COLUMN, "range_start": "open"}
        if spec.get("initial_value") is not None:
            inc["initial_value"] = spec["initial_value"]
        logger.info(
            "pipeline '%s': table_config.%s.cursor is the bundle stamp, so its range_start defaults to 'open'",
            pipeline_key, table,
        )
        hints[table] = {**(hint if isinstance(hint, Mapping) else {}), "incremental": inc}
    if not hints:
        return attrs
    out = dict(hints)
    for table, hint in hints.items():
        inc = hint.get("incremental") if isinstance(hint, Mapping) else None
        if not isinstance(inc, Mapping) or inc.get("cursor_path") != INGESTED_AT_COLUMN:
            continue
        key = f"hints.{table}.incremental.range_start"
        if inc.get("range_start") == "closed":
            raise ValueError(
                f"pipeline '{pipeline_key}': {key} is 'closed', but cursor_path "
                f"{INGESTED_AT_COLUMN!r} is the stamp every row of a bundle shares, so 'closed' re-reads "
                "the whole last bundle on every run and keeps a hash of each of its rows in pipeline "
                "state. The shared write pool means a load only ever sees complete bundles, so 'open' "
                f"loses nothing. Set {key} to 'open' or remove the key"
            )
        if "range_start" not in inc:
            logger.info(
                "pipeline '%s': %s defaults to 'open' (the cursor is the bundle stamp)", pipeline_key, key
            )
            out[table] = {**hint, "incremental": {**inc, "range_start": "open"}}
    return {**attrs, "hints": out}


def _warn_unprepared_upstream(
    pipeline_key: str, path: str, maintenance: Any, cursors: List[Tuple[str, str, Any]]
) -> None:
    """Warn (never refuse: the index is an optimisation) when a cursor read has no index or no schedule behind it."""
    maintenance = maintenance if isinstance(maintenance, Mapping) else {}
    indexed = set(maintenance.get("index_columns") or [])
    for table, where_key, column in cursors:
        if isinstance(column, str) and column not in indexed:
            logger.warning(
                "pipeline '%s': %s reads table %r by cursor column %r, which component %r does not index, "
                "so every incremental read scans that column over every fragment. Add it to that "
                "component's maintenance.index_columns: [%s]",
                pipeline_key, where_key, table, column, path, column,
            )
    if cursors and not maintenance.get("cron"):
        logger.warning(
            "pipeline '%s': component %r has no maintenance.cron. Each ingest adds small fragments; "
            "without scheduled compaction and index folding both the scan and the index degrade. "
            "Set maintenance.cron on that component",
            pipeline_key, path,
        )


def resolve_lance_upstream(
    source_config: Dict[str, Any], pipelines: Mapping[str, Any], context: Any
) -> Tuple[Dict[str, Any], Dict[str, List[dg.AssetKey]], Dict[str, Any]]:
    """``(source_config, keys, pipelines)`` read from the DocumentTablesComponent the upstream names.

    ``keys`` maps a pipeline key to the asset keys of its datasets, in ``sources`` order.
    ``pipelines`` comes back with every pipeline in the upstream's write pool.
    """
    from dag_tools.components.document_tables.component import (
        DocumentTablesComponent,
        pool_for,
        resolve_destination,
    )
    from dag_tools.asset_wrappers.sources.lance import UPSTREAM_ORIGIN

    where = UPSTREAM_ORIGIN  # the lance kind reads it back off `origin`
    ref = source_config["upstream"]
    if not is_component_upstream(ref) or not isinstance(ref["component"], str) or not ref["component"].strip():
        raise ValueError(
            f"{where}: a lance source names its upstream as {_SHAPE}, got {ref!r}"
        )
    rest = {k: v for k, v in source_config.items() if k != "upstream"}
    clash = [k for k in _BESIDE_UPSTREAM if k in rest]
    if clash:
        raise ValueError(
            f"{where}: source_config.{clash} are written next to upstream, which decides them "
            "(the component's destination); remove them"
        )
    loader = getattr(context, "load_component", None)
    builder = getattr(context, "build_defs", None)
    if loader is None or builder is None:
        raise ValueError(
            f"{where}: building another component needs a Dagster whose load context has "
            f"`build_defs` (1.12.3 or newer); Dagster {dg.__version__} is installed"
        )
    path = ref["component"]
    other = loader(path)
    if not isinstance(other, DocumentTablesComponent):
        raise ValueError(
            f"{where}: {path!r} is a {type(other).__name__}, not a DocumentTablesComponent"
        )
    uri, options = resolve_destination(other.destination, _component_dir(context, path))

    written: Dict[str, dg.AssetKey] = {}
    for asset in builder(path).assets or []:
        if not isinstance(asset, dg.AssetsDefinition):
            continue
        for key in asset.keys:
            name = key.path[-1]
            if name in written:
                raise ValueError(
                    f"{where}: {path!r} built {written[name].to_user_string()!r} and "
                    f"{key.to_user_string()!r}, which are both dataset {name!r}"
                )
            written[name] = key
    if not written:
        raise ValueError(f"{where}: {path!r} built no assets, so there is no dataset to read")

    keys: Dict[str, List[dg.AssetKey]] = {}
    pool = pool_for(uri)
    out_pipelines: Dict[str, Any] = {}
    for pipeline_key, attrs in pipelines.items():
        attrs = dict(attrs or {})
        if "pool" in attrs:
            raise ValueError(
                f"pipeline '{pipeline_key}': pool is written next to source_config.upstream, which "
                f"puts the pipeline in the upstream's write pool ({pool}); remove it"
            )
        if attrs.get("source_keys") is not None:
            raise ValueError(
                f"pipeline '{pipeline_key}': source_keys and source_config.upstream are both set; "
                "use one. upstream derives the keys itself"
            )
        found: List[dg.AssetKey] = []
        for table in list(attrs.get("sources") or []):
            if not isinstance(table, str) or table not in written:
                raise ValueError(
                    f"{where}: pipeline {pipeline_key!r} reads dataset {table!r}, which {path!r} "
                    f"did not write. It wrote: {sorted(written)}"
                )
            found.append(written[table])
        if not found:
            raise ValueError(
                f"pipeline '{pipeline_key}': name the datasets to read in `sources` "
                f"(with source_config.upstream they are checked against what {path!r} wrote)"
            )
        attrs = _open_on_the_stamp(pipeline_key, attrs)
        concurrency = int(getattr(other, "write_concurrency", 1) or 1)
        cursors = _incremental_tables(attrs)
        if concurrency > 1 and cursors:
            table, where_key, _ = cursors[0]
            raise ValueError(
                f"pipeline '{pipeline_key}': {where_key} sets a cursor, but {path!r} has "
                f"write_concurrency: {concurrency}. Bundles can commit out of order, so a cursor can "
                "skip an earlier bundle for good. Set write_concurrency to 1, or remove the cursor"
            )
        _warn_unprepared_upstream(pipeline_key, path, getattr(other, "maintenance", None), cursors)
        keys[pipeline_key] = found
        out_pipelines[pipeline_key] = {**attrs, "pool": pool}

    merged = {**rest, "uri": uri, "storage_options": options, "origin": f"{where} (component {path!r})"}
    return merged, keys, out_pipelines
