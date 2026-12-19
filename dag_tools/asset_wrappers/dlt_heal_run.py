"""Gather the facts for ``dlt_heal.decide`` from a dlt pipeline and carry out the drop.

No Dagster import: this runs the same from a generated asset and from the local
dev loop. Healing is attempted only when the pipeline's ``heal:`` block turns a
switch on; with no block the destination is never queried.

A check that cannot be made (connection error, permission, timeout, a destination with
no SQL client) FAILS the run before it loads anything, with ``HealCheckError``: a table that
cannot be checked is not assumed healthy. ``table_config.<table>.heal: false`` leaves a
resource out of the checks. A failure of the drop itself propagates too, so a half-done heal
never runs on.
"""
import logging
from typing import Any, Collection, Dict, Iterable, Mapping, Optional, Set

from dlt.common.schema.utils import get_root_table, is_nested_table
from dlt.pipeline.helpers import pipeline_drop

from dag_tools.asset_wrappers.dlt_heal import (
    HealPlan,
    HealSettings,
    ResourceTables,
    decide,
    tables_to_probe_for_emptiness,
)

logger = logging.getLogger(__name__)


def resource_tables(schema: Any, resources: Collection[str]) -> Dict[str, ResourceTables]:
    """Each selected resource's destination tables, root and nested, read off the stored schema."""
    roots: Dict[str, list] = {name: [] for name in resources}
    nested: Dict[str, list] = {name: [] for name in resources}
    for table in schema.data_tables(seen_data_only=True, include_incomplete=True):
        root = get_root_table(schema.tables, table["name"])
        owner = root.get("resource")
        if owner not in roots:
            continue
        (nested if is_nested_table(table) else roots)[owner].append(table["name"])
    return {
        name: ResourceTables(root=tuple(roots[name]), nested=tuple(nested[name]))
        for name in resources
        if roots[name] or nested[name]
    }


def resources_with_cursor(
    pipeline: Any,
    schema_name: str,
    resources: Iterable[str],
    progress_keys: Collection[str] = ("incremental",),
) -> Set[str]:
    """Resources whose stored state holds progress: a truthy value under any of ``progress_keys``.

    The default is the incremental cursor. A pipeline that records its progress elsewhere in the
    resource state (for example a list of loaded parts) names that key too.
    """
    stored = (
        pipeline.state.get("sources", {}).get(schema_name, {}).get("resources", {})
    )
    return {
        name
        for name in resources
        if any((stored.get(name) or {}).get(key) for key in progress_keys)
    }


def existing_tables(pipeline: Any, tables: Collection[str]) -> Set[str]:
    """The tables that exist in the destination, by the job client's own storage check."""
    with pipeline.destination_client() as client:
        return {
            name for name, columns in client.get_storage_tables(list(tables)) if columns
        }


def empty_tables(pipeline: Any, schema_name: str, tables: Iterable[str]) -> Set[str]:
    """The tables that hold no row, by an EXISTS probe through the destination's own SQL client.

    The probe stops at the first row, so a large table costs one row, not a count.
    """
    found: Set[str] = set()
    with pipeline.sql_client(schema_name) as client:
        for table in tables:
            qualified = client.make_qualified_table_name(table)
            rows = client.execute_sql(
                f"SELECT CASE WHEN EXISTS (SELECT 1 FROM {qualified}) THEN 1 ELSE 0 END"
            )
            if not rows[0][0]:
                found.add(table)
    return found


class HealCheckError(RuntimeError):
    """The destination table check could not be made, so the run is stopped before it loads anything."""


def _fail(pipeline: Any, resources: Collection[str], stage: str, exc: BaseException) -> HealCheckError:
    names = sorted(resources)
    return HealCheckError(
        f"pipeline {getattr(pipeline, 'pipeline_name', None)!r}: healing is on and the destination "
        f"table check failed while {stage}, for resource(s) {names}: {type(exc).__name__}: {exc}. "
        f"Nothing was loaded. To turn healing off, remove the pipeline's `heal:` block, or set "
        f"`table_config.<table>.heal: false` for the resource(s) that cannot be checked."
    )


def heal_before_run(
    pipeline: Any,
    schema_name: str,
    resources: Collection[str],
    settings: Optional[HealSettings],
    exclude: Collection[str] = (),
    progress_keys: Collection[str] = ("incremental",),
    tables: Optional[Mapping[str, ResourceTables]] = None,
) -> Dict[str, str]:
    """:func:`plan_heal`, then :func:`apply` the plan; returns ``{table: "missing"|"empty"}``.

    See :func:`plan_heal` for the arguments and the fail-closed rule.
    """
    plan = plan_heal(pipeline, schema_name, resources, settings, exclude, progress_keys, tables)
    return apply(pipeline, schema_name, plan)


def plan_heal(
    pipeline: Any,
    schema_name: str,
    resources: Collection[str],
    settings: Optional[HealSettings],
    exclude: Collection[str] = (),
    progress_keys: Collection[str] = ("incremental",),
    tables: Optional[Mapping[str, ResourceTables]] = None,
) -> HealPlan:
    """Decide which resources' tables are missing or emptied; change nothing.

    The plan maps each offending table to ``"missing"|"empty"`` and each resource to its reason.
    It is empty when healing is off, on a first run, and when nothing needs healing.
    ``exclude`` names resources (``table_config.<table>.heal: false``) left out of every check.
    ``progress_keys`` are the resource-state keys whose truthy value counts as "this resource has
    loaded before" (see :func:`resources_with_cursor`).
    ``tables``, when given, is the table list per resource, used instead of the pipeline's stored
    schema (which a pipeline that has only ever loaded state may hold without any data table).
    The stored-state check still applies.
    If a check cannot be made, :class:`HealCheckError` is raised before anything is loaded,
    whatever the write disposition: a table that cannot be checked is not assumed healthy.
    """
    skipped = {e.lower() for e in exclude}
    resources = [r for r in resources if r.lower() not in skipped]
    if settings is None or not settings.enabled or not resources:
        return HealPlan()
    stage = "restoring the pipeline state from the destination"
    try:
        # A fresh worker has no local state: restore it from the destination, as a run would.
        pipeline.sync_destination()
        if tables is None and schema_name not in pipeline.schemas:
            return HealPlan()
        if not pipeline.state.get("sources", {}).get(schema_name):
            return HealPlan()
        if tables is None:
            found = resource_tables(pipeline.schemas[schema_name], resources)
        else:
            found = {name: tables[name] for name in resources if name in tables}
        tables = found
        if not tables:
            return HealPlan()
        with_cursor = resources_with_cursor(pipeline, schema_name, tables, progress_keys)
        stage = "checking which tables exist"
        existing = existing_tables(pipeline, [t for r in tables.values() for t in r.all])
        probe = [t for t in tables_to_probe_for_emptiness(tables, with_cursor, settings) if t in existing]
        stage = "checking which tables are empty"
        empty = empty_tables(pipeline, schema_name, probe) if probe else set()
        plan = decide(tables, existing, empty, with_cursor, settings)
    except Exception as exc:
        raise _fail(pipeline, resources, stage, exc) from exc
    return plan


def apply(pipeline: Any, schema_name: str, plan: HealPlan) -> Dict[str, str]:
    """Drop the planned resources the dlt way: tables, resource state and stored schema. Only they are touched."""
    if not plan:
        return {}
    logger.warning(
        "pipeline %r: healing %s", getattr(pipeline, "pipeline_name", None), plan.resources
    )
    pipeline_drop(pipeline, resources=sorted(plan.resources), schema_name=schema_name)()
    return dict(plan.tables)
