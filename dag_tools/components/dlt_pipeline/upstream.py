"""Let a dlt stage name the dlt stage whose tables it reads: ``source_config.upstream``.

``upstream: {component: <path under defs>, pipeline: <pipeline key>}`` derives the server,
login and schema from the upstream's destination, and each table's asset key from the
same helpers the upstream's own translator uses. dlt still reads the database itself;
nothing goes through an IO manager. Needs ``context.load_component`` (Dagster 1.11+).
"""
from typing import Any, Dict, List, Mapping, Optional, Tuple

import dagster as dg

from dag_tools.asset_wrappers.dlt_assets_factory import destination_asset_key, written_table_name
from dag_tools.asset_wrappers.source_kinds import LEGACY, resolve_source_kind
from dag_tools.components.dlt_pipeline.connections import (
    resolve_destination_io_manager,
    resolve_source_connection,
)
from dag_tools.utils.env import update_from_env

_SHAPE = "{component: <path under defs>, pipeline: <pipeline key>}"
#: The upstream decides each of these, so none may be written next to ``upstream``.
_DECIDED_BY_UPSTREAM = (
    "drivername", "host", "port", "database", "username", "password", "schema",
    "connection", "type", "credentials",
)
_LOGIN_KEYS = ("drivername", "host", "port", "database", "username", "password")
#: Their table names or keys are not ``<schema>.<table>`` of the written name.
_UNSUPPORTED_DRIVERS = ("snowflake", "clickhouse")


def is_upstream(value: Any) -> bool:
    """Whether ``value`` is ``{component, pipeline}``, the only shape that names an upstream."""
    return isinstance(value, Mapping) and set(value) == {"component", "pipeline"}


def resolve_upstream(
    source_config: Dict[str, Any], pipelines: Mapping[str, Any], context: Any
) -> Tuple[Dict[str, Any], Dict[str, List[dg.AssetKey]]]:
    """``source_config`` read from the upstream's destination, and each pipeline's source keys.

    Returns ``(source_config, keys)``; ``keys`` maps a downstream pipeline key to the
    asset keys of its tables, in ``sources`` order, so each asset depends on exactly the
    asset that wrote its table. With no ``upstream`` it is ``(source_config, {})``.
    """
    if "upstream" not in source_config:
        return source_config, {}
    where = "source_config.upstream"
    ref = source_config["upstream"]
    if not is_upstream(ref):
        raise ValueError(f"{where}: name the upstream stage as {_SHAPE}, got {ref!r}")
    rest = {k: v for k, v in source_config.items() if k != "upstream"}
    clash = [k for k in _DECIDED_BY_UPSTREAM if k in rest]
    if clash:
        raise ValueError(
            f"{where}: {clash} are written next to upstream, which decides them "
            f"(the upstream's destination); remove them"
        )
    loader = getattr(context, "load_component", None)
    if loader is None:
        raise ValueError(
            f"{where}: a reference to another file needs Dagster 1.11 or newer; "
            f"Dagster {dg.__version__} is installed"
        )
    from dag_tools.components.dlt_pipeline.component import DltPipelineComponent

    other = loader(ref["component"])
    if not isinstance(other, DltPipelineComponent):
        raise ValueError(
            f"{where}: {ref['component']!r} is a {type(other).__name__}, not a DltPipelineComponent"
        )
    if ref["pipeline"] not in other.pipelines:
        raise ValueError(
            f"{where}: {ref['component']!r} has no pipeline {ref['pipeline']!r}; "
            f"its pipelines are {sorted(other.pipelines)}"
        )
    if "io_manager" not in other.dest_config:
        raise ValueError(
            f"{where}: {ref['component']!r} does not write through dest_config.io_manager. "
            f"The upstream writes through dest_config.io_manager so its destination can be "
            f"read from one place"
        )
    if resolve_source_kind(other.source_config) is not LEGACY:
        raise ValueError(
            f"{where}: {ref['component']!r} reads through a source kind other than a SQL "
            f"database, so the tables it wrote are not derived here"
        )
    destination, upstream_pipelines = resolve_destination_io_manager(
        other.dest_config, other.pipelines, context
    )
    driver = destination.get("drivername")
    if driver in _UNSUPPORTED_DRIVERS:
        raise ValueError(
            f"{where}: the upstream writes to {driver!r}, which names its tables another "
            f"way; only a destination that writes <schema>.<table> can be read this way"
        )
    attrs = dict(upstream_pipelines[ref["pipeline"]])
    if not destination.get("database"):
        raise ValueError(
            f"{where}: the upstream's destination names no `database`, so the asset key "
            f"of its tables is not known here; write `database` on its connection"
        )
    dest_schema = attrs["dest_schema"]
    database = update_from_env({"database": destination["database"]}, True)["database"]  # type: ignore[index]

    written = _written_tables(where, ref, attrs)
    written_keys = {
        name: destination_asset_key(database, dest_schema, driver, name) for name in written
    }

    wanted = rest.get("source")
    keys: Dict[str, List[dg.AssetKey]] = {}
    for pipeline_key, pipeline_attrs in pipelines.items():
        tables = list((pipeline_attrs or {}).get("sources", []) or [])
        found: List[dg.AssetKey] = []
        for table in tables:
            if not isinstance(table, str) or table not in written_keys:
                raise ValueError(
                    f"{where}: pipeline {pipeline_key!r} reads table {table!r}, which "
                    f"pipeline {ref['pipeline']!r} of {ref['component']!r} did not write. "
                    f"It wrote: {sorted(written_keys)}"
                )
            if isinstance(wanted, Mapping) and table in wanted:
                raise ValueError(
                    f"{where}: source_config.source names table {table!r}, but the upstream "
                    f"decides each table's asset key; remove it"
                )
            found.append(dg.AssetKey(written_keys[table]))
        keys[pipeline_key] = found

    merged: Dict[str, Any] = {k: destination[k] for k in _LOGIN_KEYS if k in destination}
    merged["schema"] = dest_schema
    merged.update(rest)
    return merged, keys


def _written_tables(where: str, ref: Mapping[str, Any], attrs: Mapping[str, Any]) -> List[str]:
    """The table names the upstream pipeline writes, named as its translator names them."""
    sources = list(attrs.get("sources", []) or [])
    if not all(isinstance(s, str) for s in sources):
        raise ValueError(
            f"{where}: pipeline {ref['pipeline']!r} of {ref['component']!r} reads asset "
            f"keys, not tables, so what it wrote is not derived here"
        )
    if attrs.get("table_prefix"):
        raise ValueError(
            f"{where}: pipeline {ref['pipeline']!r} sets table_prefix, which only a "
            f"source kind other than a SQL database reads; its tables are not derived here"
        )
    override: Optional[str] = (attrs.get("pipeline_kwargs") or {}).get("table_name")
    return sorted({written_table_name(s, override) for s in sources})


def resolve_references(
    source_config: Dict[str, Any],
    dest_config: Dict[str, Any],
    pipelines: Mapping[str, Any],
    context: Any,
) -> Tuple[Dict[str, Any], Dict[str, Any], Dict[str, Dict[str, Any]], Dict[str, List[dg.AssetKey]]]:
    """Read every reference to another file, in the order the component reads them.

    Returns ``(source_config, dest_config, pipelines, upstream_keys)`` with ``io_manager``,
    ``upstream`` and ``connection`` replaced by what they name. The destination comes first,
    because an upstream stage is read through the same function; the upstream comes before
    ``connection``, which it refuses to sit beside. ``DltPipelineComponent.build_defs`` and
    ``dagtools dlt`` both call this, so a local run resolves exactly what the deployment does.
    """
    dest_config, pipelines = resolve_destination_io_manager(dest_config, pipelines, context)
    upstream_source, upstream_keys = resolve_upstream(source_config, pipelines, context)
    return resolve_source_connection(upstream_source, context), dest_config, pipelines, upstream_keys
