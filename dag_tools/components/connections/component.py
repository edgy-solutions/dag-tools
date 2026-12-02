"""``ConnectionsComponent``: declare each server login once, build resources from it.

A *connection* is a named set of settings (host, login, endpoint, keys). A *resource* is
a Dagster resource (an IO manager first) built from a connection plus its own settings.
A value written ``{env: NAME}`` becomes a Dagster ``EnvVar``, read when a run uses the
resource and not when the code location loads.
"""
import importlib
from typing import Annotated, Any, Dict, List, Mapping, Optional, Tuple, Type

import dagster as dg
from dagster.components import Component, ComponentLoadContext
from dagster.components.resolved.base import Resolvable
from dagster.components.resolved.model import Model, Resolver

from dag_tools.utils.env import update_from_env
from dag_tools.utils.helper import ConfigureFromDict
from dag_tools.utils.yaml_values import as_written

Entries = Annotated[
    Dict[str, Dict[str, Any]],
    Resolver(as_written, model_field_type=Dict[str, Dict[str, Any]]),
]

CLASS_ALIASES: Dict[str, str] = {
    "sql": "dag_tools.io_managers.sql.ConfigurableSQLIOManager",
    "arrow": "dag_tools.io_managers.arrow.ConfigurableArrowIOManager",
    "delta": "dag_tools.io_managers.delta.ConfigurableDeltaIOManager",
}

_SYNONYMS: Tuple[Tuple[str, ...], ...] = (
    ("username", "user"),
    ("host", "account"),
    ("endpoint_url", "end_point", "endpoint"),
    ("access_key_id", "aws_access_key_id"),
    ("secret_access_key", "aws_secret_access_key"),
    ("region", "region_name"),
)
_DROPPED = frozenset({"protocol"})
_DEFAULT_VARIANT = "s3"
# Object-store setting -> the spellings that mean it, in the order they are tried.
_STORE_KEYS: Dict[str, Tuple[str, ...]] = {
    "access_key_id": ("access_key_id", "aws_access_key_id"),
    "secret_access_key": ("secret_access_key", "aws_secret_access_key"),
    "end_point": ("end_point", "endpoint_url", "endpoint"),
    "region": ("region", "region_name"),
    "allow_http": ("allow_http",),
}


def _spellings(key: str) -> List[str]:
    for group in _SYNONYMS:
        if key in group:
            return [key, *[k for k in group if k != key]]
    return [key]


def _fields(cls: Type[Any]) -> Dict[str, str]:
    """Every name a field answers to (its name and its alias) -> the name to write it under."""
    names: Dict[str, str] = {}
    for name, field in cls.model_fields.items():
        written = field.alias or name
        names[name] = written
        names[written] = written
    return names


def _match(where: str, settings: Mapping[str, Any], names: Mapping[str, str], cls: Type[Any]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for key, value in settings.items():
        target = next((names[s] for s in _spellings(key) if s in names), None)
        if target is None:
            if key in _DROPPED:
                continue
            raise ValueError(
                f"{where}: {key!r} is not a setting of {cls.__name__}; it has {sorted(set(names.values()))}"
            )
        out[target] = value
    return out


def _resolve_class(where: str, spec: Any) -> Type[Any]:
    if not isinstance(spec, str) or not spec:
        raise ValueError(f"{where}: `class` is required, one of {sorted(CLASS_ALIASES)} or a dotted path, got {spec!r}")
    path = CLASS_ALIASES.get(spec, spec)
    module_name, _, attr = path.rpartition(".")
    if not module_name:
        raise ValueError(f"{where}: class {spec!r} is not a known alias ({sorted(CLASS_ALIASES)}) or a dotted path")
    try:
        cls = getattr(importlib.import_module(module_name), attr)
    except (ImportError, AttributeError) as error:
        raise ValueError(f"{where}: class {spec!r} cannot be imported: {error}") from error
    if not isinstance(cls, type) or not hasattr(cls, "model_fields"):
        raise ValueError(f"{where}: class {spec!r} is not a Dagster resource class")
    return cls


def _fs_variant(where: str, fs: Any) -> Tuple[str, Dict[str, Any]]:
    if fs is None:
        return _DEFAULT_VARIANT, {}
    if isinstance(fs, str):
        return fs, {}
    if isinstance(fs, Mapping) and len(fs) == 1:
        ((variant, options),) = fs.items()
        if options is None:
            options = {}
        if isinstance(options, Mapping):
            return str(variant), dict(options)
    raise ValueError(f"{where}: `fs` is a variant name or {{<variant>: {{options}}}}, got {fs!r}")


def _render(where: str, cls: Type[Any], settings: Mapping[str, Any]) -> Dict[str, Any]:
    """Put ``settings`` in the shape ``cls`` takes, decided by its fields."""
    inner = cls.model_fields["config"].annotation if "config" in cls.model_fields else None
    if isinstance(inner, type) and issubclass(inner, dg.Config):
        return {"config": _match(where, settings, _fields(inner), inner)}
    if "fs" in cls.model_fields:
        rest = dict(settings)
        variant, options = _fs_variant(where, rest.pop("fs", None))
        common: Dict[str, Any] = {}
        for target, spellings in _STORE_KEYS.items():
            for spelling in spellings:
                if spelling in rest:
                    common.setdefault(target, rest[spelling])
                    del rest[spelling]
        if common and "common" not in options:
            options["common"] = common
        outer = {k: v for k, v in _fields(cls).items() if k != "fs"}
        return {"fs": {variant: options}, **_match(where, rest, outer, cls)}
    return _match(where, settings, _fields(cls), cls)


def _construct(cls: Type[Any], rendered: Dict[str, Any]) -> Any:
    if issubclass(cls, ConfigureFromDict):
        return cls.configure(rendered)
    return cls.model_validate(rendered)


class ConnectionsComponent(Component, Resolvable, Model):
    """Declare server logins once and build Dagster resources from them."""

    connections: Entries = {}
    """Name -> settings. `{env: NAME}` is read when a run uses the resource."""

    resources: Entries = {}
    """Resource key -> `{class, connection, <the class's own settings>}`. `class` is `sql`,
    `arrow`, `delta` or a dotted path. `connection` is a name in `connections`, or
    `{component: <path under defs>, name: <name>}` for another ConnectionsComponent."""

    def connection_config(self, name: str) -> Dict[str, Any]:
        """The connection's settings as written: templates resolved, `{env: NAME}` kept as that dict.

        For a consumer that resolves env references itself (dlt does).
        """
        if name not in self.connections:
            raise ValueError(f"unknown connection {name!r}; available: {sorted(self.connections)}")
        return dict(self.connections[name])

    def connection_settings(self, name: str) -> Dict[str, Any]:
        """The connection's settings, `{env: NAME}` already turned into `EnvVar`."""
        return update_from_env(self.connection_config(name), eval=False) or {}

    def resource_config(
        self, key: str, context: Optional[ComponentLoadContext] = None
    ) -> Tuple[Type[Any], Dict[str, Any]]:
        """The entry's class and its merged settings (its connection, then its own keys on top).

        `class` and `connection` are removed and `{env: NAME}` is kept as written.
        A connection in another file needs ``context``.
        """
        if key not in self.resources:
            raise ValueError(f"unknown resource {key!r}; available: {sorted(self.resources)}")
        where = f"resources.{key}"
        body = dict(self.resources[key])
        cls = _resolve_class(where, body.pop("class", None))
        ref = body.pop("connection", None)
        base = self._connection_for(where, ref, context) if ref is not None else {}
        return cls, {**base, **body}

    def _connection_for(self, where: str, ref: Any, context: Optional[ComponentLoadContext]) -> Dict[str, Any]:
        if isinstance(ref, str):
            if ref not in self.connections:
                raise ValueError(
                    f"{where}: unknown connection {ref!r}; available: {sorted(self.connections)}"
                )
            return self.connection_config(ref)
        if isinstance(ref, Mapping) and set(ref) == {"component", "name"}:
            loader = getattr(context, "load_component", None)
            if loader is None:
                raise ValueError(
                    f"{where}: a connection in another file needs Dagster 1.11 or newer; "
                    f"Dagster {dg.__version__} is installed"
                )
            other = loader(ref["component"])
            if not isinstance(other, ConnectionsComponent):
                raise ValueError(
                    f"{where}: {ref['component']!r} is a {type(other).__name__}, not a ConnectionsComponent"
                )
            try:
                return other.connection_config(ref["name"])
            except ValueError as error:
                raise ValueError(f"{where}: {error}") from error
        raise ValueError(
            f"{where}: `connection` is a name or {{component: <path under defs>, name: <name>}}, got {ref!r}"
        )

    def build_defs(self, context: Optional[ComponentLoadContext]) -> dg.Definitions:
        """``context`` may be ``None`` unless a connection is read from another file."""
        if not self.connections and not self.resources:
            raise ValueError("ConnectionsComponent needs `connections` or `resources`")
        built: Dict[str, Any] = {}
        for key in self.resources:
            cls, merged = self.resource_config(key, context)
            settings = update_from_env(merged, eval=False) or {}
            built[key] = _construct(cls, _render(f"resources.{key}", cls, settings))
        return dg.Definitions(resources=built)


__all__ = ["ConnectionsComponent"]
