"""Derive ``profile_env`` from a ``ConnectionsComponent`` file.

``connection`` names a connection and ``io_manager`` names an IO manager resource, both in
another file. Each setting becomes one environment variable, ``<prefix>_<KEY>``, for
``profiles.yml`` to read with ``env_var()``. Values are kept as written, so ``{env: NAME}``
stays that dict and no variable is read here.
"""
from typing import Any, Dict, Mapping, Optional, Tuple

import dagster as dg

from dag_tools.components.connections.component import ConnectionsComponent
from dag_tools.utils.settings import is_env_ref

SHAPE = "{component: <path under defs>, name: <name>}"


def reference_field(connection: Any, io_manager: Any) -> Optional[str]:
    """The field that holds a reference, or ``None``; refuses both, and any shape but SHAPE."""
    given = [(f, v) for f, v in (("connection", connection), ("io_manager", io_manager)) if v is not None]
    if len(given) > 1:
        raise ValueError("connection and io_manager are both written; name one")
    if not given:
        return None
    field, ref = given[0]
    if not (
        isinstance(ref, Mapping)
        and set(ref) == {"component", "name"}
        and all(isinstance(v, str) for v in ref.values())
    ):
        raise ValueError(f"{field}: expected {SHAPE}, got {ref!r}")
    return field


def _load(field: str, ref: Mapping[str, str], context: Any) -> Tuple[ConnectionsComponent, str]:
    where = f"{field} ({ref['component']!r})"
    loader = getattr(context, "load_component", None)
    if loader is None:
        raise ValueError(
            f"{where}: a reference to another file needs Dagster 1.12.3 or newer; "
            f"Dagster {dg.__version__} is installed"
        )
    other = loader(ref["component"])
    if not isinstance(other, ConnectionsComponent):
        raise ValueError(f"{where}: this is a {type(other).__name__}, not a ConnectionsComponent")
    return other, ref["name"]


def _settings(field: str, ref: Mapping[str, str], context: Any) -> Dict[str, Any]:
    other, name = _load(field, ref, context)
    where = f"{field} ({ref['component']!r})"
    try:
        if field == "connection":
            return dict(other.connection_config(name))
        cls, settings = other.resource_config(name, context)
    except ValueError as error:
        raise ValueError(f"{where}: {error}") from error
    from dag_tools.io_managers.sql import SQLConfig

    inner = cls.model_fields["config"].annotation if "config" in cls.model_fields else None
    if not (isinstance(inner, type) and issubclass(inner, SQLConfig)):
        raise ValueError(
            f"{where}: resource {name!r} is a {cls.__name__}; only SQL IO managers can fill a dbt profile"
        )
    return dict(settings)


def derive(field: str, ref: Mapping[str, str], prefix: str, context: Any) -> Dict[str, Any]:
    """``{<prefix>_<KEY>: value}`` for each setting that is a scalar or ``{env: NAME}``.

    One trailing ``_`` on ``prefix`` is ignored. Nothing is read from the environment.
    """
    head = prefix[:-1] if prefix.endswith("_") else prefix
    return {
        f"{head}_{key.upper()}": value
        for key, value in _settings(field, ref, context).items()
        if isinstance(value, (str, int, float, bool)) or is_env_ref(value)
    }
