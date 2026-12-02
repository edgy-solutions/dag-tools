"""Free-form YAML values that reach their consumer as written."""
from typing import Annotated, Any, Dict, Mapping

from dagster.components import ResolutionContext
from dagster.components.resolved.model import Resolver


def as_written(context: ResolutionContext, value: Any) -> Any:
    """Resolve templates and nothing else.

    Dagster reads every string as a Python literal where it can, so ``"3"`` would reach
    the API as a number and ``"1.10"`` as ``1.1``.
    """
    if isinstance(value, str):
        return context.resolve_value(value) if "{{" in value or "{%" in value else value
    if isinstance(value, Mapping):
        return {k: as_written(context, v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [as_written(context, v) for v in value]
    return value


Settings = Annotated[Dict[str, Any], Resolver(as_written, model_field_type=Dict[str, Any])]

__all__ = ["Settings", "as_written"]
