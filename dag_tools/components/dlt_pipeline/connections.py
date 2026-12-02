"""Let a dlt component read its source login and its destination from ``ConnectionsComponent``.

``source_config.connection`` names a connection; ``dest_config.io_manager`` names an IO
manager resource. Both point at another file, so both need ``context.load_component``
(Dagster 1.12.3 or newer) and are read when Dagster loads the code location.
"""
from typing import Any, Dict, List, Mapping, Optional, Tuple

import dagster as dg

from dag_tools.components.connections.component import ConnectionsComponent, _render

#: Written next to ``io_manager`` they would disagree with it, so they are refused.
_DECIDED_BY_IO_MANAGER = ("drivername", "host", "port", "database", "username", "password", "schema")
_DESTINATION_KEYS = ("host", "port", "database", "username", "password")
_SHAPE = "{component: <path under defs>, name: <name>}"


def is_reference(value: Any) -> bool:
    """Whether ``value`` is ``{component: <path under defs>, name: <name>}``.

    Only that shape names another file. ``source_config.connection`` was already a
    source kind's own block before this (SystemLink's ``base_url``/``api_key_env``),
    so any other value is left to the source kind, as it was.
    """
    return isinstance(value, Mapping) and set(value) == {"component", "name"}


def _load(where: str, ref: Any, context: Any) -> Tuple[ConnectionsComponent, str]:
    if not is_reference(ref):
        raise ValueError(
            f"{where}: a dlt component names a connection in another file: {_SHAPE}, got {ref!r}"
        )
    loader = getattr(context, "load_component", None)
    if loader is None:
        raise ValueError(
            f"{where}: a reference to another file needs Dagster 1.12.3 or newer; "
            f"Dagster {dg.__version__} is installed"
        )
    other = loader(ref["component"])
    if not isinstance(other, ConnectionsComponent):
        raise ValueError(
            f"{where}: {ref['component']!r} is a {type(other).__name__}, not a ConnectionsComponent"
        )
    return other, ref["name"]


def resolve_source_connection(source_config: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """``source_config`` with ``connection`` replaced by that connection's settings.

    The connection comes first and ``source_config``'s own keys win. dlt's spelling
    is used: ``protocol`` becomes ``drivername`` and ``account`` becomes ``host``,
    unless the written settings already carry one.
    """
    if not is_reference(source_config.get("connection")):
        return source_config
    where = "source_config.connection"
    rest = {k: v for k, v in source_config.items() if k != "connection"}
    other, name = _load(where, source_config["connection"], context)
    try:
        base = other.connection_config(name)
    except ValueError as error:
        raise ValueError(f"{where}: {error}") from error
    merged = {**base, **rest}
    if "protocol" in merged:
        merged.setdefault("drivername", merged["protocol"])
        del merged["protocol"]
    if "account" in merged:
        merged.setdefault("host", merged["account"])
        del merged["account"]
    return merged


def resolve_destination_io_manager(
    dest_config: Dict[str, Any], pipelines: Mapping[str, Any], context: Any
) -> Tuple[Dict[str, Any], Dict[str, Dict[str, Any]]]:
    """The destination an IO manager reads, and each pipeline's attrs with its schema and key.

    Returns ``(dest_config, pipelines)`` with ``io_manager`` gone from the first and
    ``dest_schema`` / ``io_manager_key`` filled in on every pipeline of the second.
    """
    if "io_manager" not in dest_config:
        return dest_config, dict(pipelines)
    where = "dest_config.io_manager"
    ref = dest_config["io_manager"]
    clash = [k for k in _DECIDED_BY_IO_MANAGER if k in dest_config]
    if clash:
        raise ValueError(
            f"{where}: {clash} are written next to io_manager, which decides them; remove them"
        )
    other, key = _load(where, ref, context)
    try:
        cls, settings = other.resource_config(key, context)
    except ValueError as error:
        raise ValueError(f"{where}: {error}") from error

    from dag_tools.io_managers.sql import SQLConfig

    inner = cls.model_fields["config"].annotation if "config" in cls.model_fields else None
    if not (isinstance(inner, type) and issubclass(inner, SQLConfig)):
        raise ValueError(
            f"{where}: resource {key!r} is a {cls.__name__}; only SQL IO managers can be "
            f"a dlt destination so far"
        )
    sql = _render(f"resources.{key}", cls, settings)["config"]
    resolver = sql.get("get_source_fn")
    if resolver != "dlt":
        raise ValueError(
            f"{where}: resource {key!r} reads with the {resolver or 'default'!r} resolver, "
            f"but dlt writes dlt/<database>/<schema>/<table> and another resolver reads "
            f"somewhere else. Write `get_source_fn: dlt` on that entry."
        )
    schema = sql.get("schema")
    if not schema:
        raise ValueError(f"{where}: resource {key!r} has no `schema`, which is where dlt writes")

    destination: Dict[str, Any] = {}
    if sql.get("protocol") is not None:
        destination["drivername"] = sql["protocol"]
    destination.update({k: sql[k] for k in _DESTINATION_KEYS if k in sql})
    destination.update({k: v for k, v in dest_config.items() if k != "io_manager"})

    out: Dict[str, Dict[str, Any]] = {}
    for pipeline_key, attrs in pipelines.items():
        attrs = dict(attrs)
        for field, value in (("dest_schema", schema), ("io_manager_key", key)):
            if attrs.setdefault(field, value) != value:
                raise ValueError(
                    f"pipeline {pipeline_key!r}: {field} is {attrs[field]!r} but "
                    f"{where} ({key!r}) gives {value!r}; they must agree, so drop it "
                    f"from the pipeline"
                )
        out[pipeline_key] = attrs
    return destination, out
