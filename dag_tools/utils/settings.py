"""Free-form mappings in component YAML: values as written, and ``{env: NAME}`` references."""
import os
from typing import Annotated, Any, Dict, Mapping

from dagster import EnvVar
from dagster.components import ResolutionContext
from dagster.components.resolved.model import Resolver

from dag_tools.utils.env import ExpandedEnvVar

_ENV_REF_KEYS = frozenset({"env", "prefix", "postfix"})


def as_written(context: ResolutionContext, value: Any) -> Any:
    """Resolve templates and nothing else.

    Dagster reads every string as a Python literal where it can, so ``"3"`` would become
    a number and ``"1.10"`` would become ``1.1``.
    """
    if isinstance(value, str):
        return context.resolve_value(value) if "{{" in value or "{%" in value else value
    if isinstance(value, Mapping):
        return {k: as_written(context, v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [as_written(context, v) for v in value]
    return value


Settings = Annotated[Dict[str, Any], Resolver(as_written, model_field_type=Dict[str, Any])]


def env_refs(value: Any) -> Any:
    """``EnvVar`` as ``{env: NAME}``: it is a ``str`` of the name, and would pass for a value."""
    if isinstance(value, EnvVar):
        ref = {"env": value.env_var_name}
        if isinstance(value, ExpandedEnvVar):
            ref.update(prefix=value.prefix, postfix=value.postfix)
        return ref
    if isinstance(value, Mapping):
        return {k: env_refs(v) for k, v in value.items()}
    return value


def is_env_ref(value: Any) -> bool:
    return isinstance(value, Mapping) and "env" in value and set(value) <= _ENV_REF_KEYS


def read_env_ref(where: str, value: Any) -> Any:
    """The variable a reference names, or ``value`` itself when it is not one."""
    if not is_env_ref(value):
        return value
    raw = os.getenv(str(value["env"]))
    if raw is None:
        raise ValueError(f"{where}: environment variable {value['env']} is not set")
    return f"{value.get('prefix', '')}{raw}{value.get('postfix', '')}"
