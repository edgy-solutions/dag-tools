"""DataHub's ``server`` and ``token`` from a ``ConnectionsComponent`` file.

``datahub_config: {connection: {component: <path>, name: <name>}}`` names a connection in
another file. Its ``server`` and ``token`` are merged into the rest of ``datahub_config``.
Values stay ``EnvVar`` so that no variable is read here.
"""
from typing import Any, Dict, Mapping, Optional, Tuple

from dag_tools.components.dbt_project.connection import SHAPE, _load

FIELD = "datahub_config.connection"
_USED = ("server", "token")
_IGNORED = ("protocol",)
BY_HAND = (
    f"{FIELD} names another component; it is read when Dagster loads the code location. "
    "Write the server and token in datahub_config for a hand-built component"
)


def reference(config: Optional[Mapping[str, Any]]) -> Optional[Mapping[str, str]]:
    """The ``connection`` reference in ``config``, or ``None``; refuses any shape but SHAPE."""
    if not config or "connection" not in config:
        return None
    ref = config["connection"]
    if not (
        isinstance(ref, Mapping)
        and set(ref) == {"component", "name"}
        and all(isinstance(v, str) for v in ref.values())
    ):
        raise ValueError(f"{FIELD}: expected {SHAPE}, got {ref!r}")
    return ref


def merged(config: Mapping[str, Any], context: Optional[Any]) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """``(config without connection, the settings the connection supplied)``.

    The first holds both: written keys and supplied ones. A key written in both places is refused.
    """
    ref = reference(config)
    if ref is None:
        return dict(config), {}
    if context is None:
        raise ValueError(BY_HAND)
    other, name = _load(FIELD, ref, context)
    where = f"{FIELD} ({ref['component']!r})"
    try:
        other.connection_config(name)
        settings = other.connection_settings(name)
    except ValueError as error:
        raise ValueError(f"{where}: {error}") from error
    extra = sorted(set(settings) - set(_USED) - set(_IGNORED))
    if extra:
        raise ValueError(
            f"{where}: connection {name!r} has {extra}; DataHub reads only {list(_USED)} "
            f"(protocol is ignored)"
        )
    supplied = {k: v for k, v in settings.items() if k in _USED}
    written = {k: v for k, v in config.items() if k != "connection"}
    clash = sorted(set(supplied) & set(written))
    if clash:
        raise ValueError(f"{where}: datahub_config also writes {clash}; one place decides each")
    return {**written, **supplied}, supplied
