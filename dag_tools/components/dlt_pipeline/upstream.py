"""Let a dlt stage name the dlt stage whose tables it reads: ``source_config.upstream``.

``upstream: {component: <path under defs>, pipeline: <pipeline key>}`` takes each table's
asset key from the assets the upstream builds (found by the ``dag_tools/dlt_pipeline``
metadata its component stamps), and the login from the upstream's destination, written out
or through ``io_manager``. dlt still reads the data itself; nothing goes through an IO
manager. Needs ``context.build_defs`` (a recent Dagster).
"""
from typing import Any, Dict, List, Mapping, Tuple

import dagster as dg

from dag_tools.asset_wrappers.dlt_assets_factory import config_to_credentials, driver_name
from dag_tools.components.dlt_pipeline.connections import (
    resolve_destination_io_manager,
    resolve_source_connection,
)

_SHAPE = "{component: <path under defs>, pipeline: <pipeline key>}"
#: The upstream decides each of these, so none may be written next to ``upstream``.
_DECIDED_BY_UPSTREAM = (
    "drivername", "host", "port", "database", "username", "password", "schema",
    "connection", "type", "credentials",
)
_LOGIN_KEYS = ("drivername", "host", "port", "database", "username", "password")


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
    builder = getattr(context, "build_defs", None)
    if loader is None or builder is None:
        raise ValueError(
            f"{where}: building another component needs a Dagster whose load context has "
            f"`build_defs` (1.12.3 or newer); Dagster {dg.__version__} is installed"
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
    destination, _ = resolve_destination_io_manager(other.dest_config, other.pipelines, context)
    # A written-out destination may spell the driver `protocol` or `resource`, as the
    # factory accepts; the login below and the refusal read it as `drivername`.
    driver = driver_name(destination)
    if driver:
        destination = {**destination, "drivername": driver}
    if driver in _UNSUPPORTED_DRIVERS:
        raise ValueError(
            f"{where}: the upstream writes to {driver!r}, which is not read this way: "
            f"{_UNSUPPORTED_DRIVERS[driver]}"
        )

    written = _written_keys(where, ref, _built_defs(ref, builder))
    wanted = rest.get("source")
    keys: Dict[str, List[dg.AssetKey]] = {}
    for pipeline_key, pipeline_attrs in pipelines.items():
        found: List[dg.AssetKey] = []
        for table in list((pipeline_attrs or {}).get("sources", []) or []):
            if not isinstance(table, str) or table not in written:
                raise ValueError(
                    f"{where}: pipeline {pipeline_key!r} reads table {table!r}, which "
                    f"pipeline {ref['pipeline']!r} of {ref['component']!r} did not write. "
                    f"It wrote: {sorted(written)}"
                )
            if isinstance(wanted, Mapping) and table in wanted:
                raise ValueError(
                    f"{where}: source_config.source names table {table!r}, but the upstream "
                    f"decides each table's asset key; remove it"
                )
            found.append(written[table])
        keys[pipeline_key] = found

    merged = _login(where, ref, destination, list(written.values()))
    merged.update(rest)
    return merged, keys


#: Drivers whose upstream tables are not read through ``<database>/<schema>/<table>`` keys.
_UNSUPPORTED_DRIVERS = {
    "snowflake": "it writes each table as `<database>__<schema>__<table>`, so the key's "
    "last segment is not the table in the warehouse",
    "clickhouse": "it writes each table as `<schema>___<table>` in one key segment, so the "
    "key has no schema to read",
}
#: The asset metadata that says which pipeline of a dlt component built an asset.
PIPELINE_METADATA = "dag_tools/dlt_pipeline"
_IN_PROGRESS: List[str] = []


def _built_defs(ref: Mapping[str, Any], builder: Any) -> Any:
    """What the upstream component builds, refusing a chain of stages that comes back to itself."""
    name = f"{ref['component']}:{ref['pipeline']}"
    if name in _IN_PROGRESS:
        chain = " -> ".join([*_IN_PROGRESS[_IN_PROGRESS.index(name):], name])
        raise ValueError(f"source_config.upstream: dlt stages read each other in a circle: {chain}")
    _IN_PROGRESS.append(name)
    try:
        return builder(ref["component"])
    finally:
        _IN_PROGRESS.pop()


def _written_keys(where: str, ref: Mapping[str, Any], defs: Any) -> Dict[str, dg.AssetKey]:
    """The asset key of each table the upstream pipeline built, by the table's last segment."""
    found: Dict[str, dg.AssetKey] = {}
    for asset in defs.assets or []:
        if not isinstance(asset, dg.AssetsDefinition):
            continue
        for spec in asset.specs:
            stamp = (spec.metadata or {}).get(PIPELINE_METADATA)
            if getattr(stamp, "value", stamp) != ref["pipeline"]:
                continue
            table = spec.key.path[-1]
            if table in found:
                raise ValueError(
                    f"{where}: pipeline {ref['pipeline']!r} of {ref['component']!r} built "
                    f"{found[table].to_user_string()!r} and {spec.key.to_user_string()!r}, "
                    f"which are both table {table!r}"
                )
            found[table] = spec.key
    if not found:
        raise ValueError(
            f"{where}: pipeline {ref['pipeline']!r} of {ref['component']!r} built no assets "
            f"carrying {PIPELINE_METADATA!r}, so there is no table to read"
        )
    return found


def _login(
    where: str, ref: Mapping[str, Any], destination: Mapping[str, Any], keys: List[dg.AssetKey]
) -> Dict[str, Any]:
    """The source login that reads what the upstream's destination holds."""
    if destination.get("drivername") == "filesystem":
        bucket = (destination.get("destination") or {}).get("bucket_url")
        if not bucket:
            raise ValueError(
                f"{where}: the upstream writes to a filesystem destination with no "
                f"`destination.bucket_url`, which is where the downstream reads"
            )
        declared = set(config_to_credentials(dict(destination)).get_resolvable_fields())
        login = {
            k: v for k, v in destination.items()
            if k in declared and k not in ("query", "drivername", "destination")
        }
        login["drivername"] = "filesystem"
        login["destination"] = {"bucket_url": bucket}
        return login
    login = {k: destination[k] for k in _LOGIN_KEYS if k in destination}
    schemas = {key.path[-2] for key in keys}
    if len(schemas) != 1:
        raise ValueError(
            f"{where}: pipeline {ref['pipeline']!r} of {ref['component']!r} built tables in "
            f"several schemas {sorted(schemas)}; a stage reads one schema, so give the "
            f"upstream pipeline a single `dest_schema`"
        )
    login["schema"] = schemas.pop()
    return login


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
    from dag_tools.components.dlt_pipeline.lance_upstream import is_lance, resolve_lance_upstream

    if is_lance(source_config) and "upstream" in source_config:
        # A lance source reads the Lance tables a DocumentTablesComponent wrote, not a dlt stage.
        upstream_source, upstream_keys, pipelines = resolve_lance_upstream(
            source_config, pipelines, context
        )
    else:
        upstream_source, upstream_keys = resolve_upstream(source_config, pipelines, context)
    return resolve_source_connection(upstream_source, context), dest_config, pipelines, upstream_keys
