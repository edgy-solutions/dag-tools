"""Gather the facts for ``dlt_heal.decide`` from a dlt pipeline and carry out the drop.

No Dagster import: this runs the same from a generated asset and from the local
dev loop. Healing is attempted only when the pipeline's ``heal:`` block turns a
switch on; with no block the destination is never queried.

A check that cannot be made (connection error, permission, a destination with no
SQL access) is "unknown": a warning is logged, nothing is healed and the run goes
ahead as usual. A failure of the drop itself is not unknown and propagates, so a
half-done heal never runs on.
"""
import logging
from typing import Any, Collection, Dict, Iterable, Optional, Set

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


def resources_with_cursor(pipeline: Any, schema_name: str, resources: Iterable[str]) -> Set[str]:
    """Resources whose stored state holds an incremental cursor."""
    stored = (
        pipeline.state.get("sources", {}).get(schema_name, {}).get("resources", {})
    )
    return {name for name in resources if (stored.get(name) or {}).get("incremental")}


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


def heal_before_run(
    pipeline: Any,
    schema_name: str,
    resources: Collection[str],
    settings: Optional[HealSettings],
) -> Dict[str, str]:
    """Drop the resources whose tables are missing or emptied; return ``{table: "missing"|"empty"}``.

    Returns ``{}`` when healing is off, on a first run, when the check cannot be
    made, and when nothing needs healing.
    """
    if settings is None or not settings.enabled or not resources:
        return {}
    try:
        # A fresh worker has no local state: restore it from the destination, as a run would.
        pipeline.sync_destination()
        if schema_name not in pipeline.schemas:
            return {}
        schema = pipeline.schemas[schema_name]
        sources_state = pipeline.state.get("sources", {}).get(schema_name)
        if not sources_state:
            return {}
        tables = resource_tables(schema, resources)
        if not tables:
            return {}
        with_cursor = resources_with_cursor(pipeline, schema_name, tables)
        existing = existing_tables(pipeline, [t for r in tables.values() for t in r.all])
        probe = [t for t in tables_to_probe_for_emptiness(tables, with_cursor, settings) if t in existing]
        empty = empty_tables(pipeline, schema_name, probe) if probe else set()
        plan = decide(tables, existing, empty, with_cursor, settings)
    except Exception as exc:
        logger.warning(
            "pipeline %r: could not check the destination tables (%s: %s); nothing healed, running as usual",
            getattr(pipeline, "pipeline_name", None), type(exc).__name__, exc,
        )
        return {}
    return apply(pipeline, schema_name, plan)


def apply(pipeline: Any, schema_name: str, plan: HealPlan) -> Dict[str, str]:
    """Drop the planned resources the dlt way: tables, resource state and stored schema. Only they are touched."""
    if not plan:
        return {}
    logger.warning(
        "pipeline %r: healing %s", getattr(pipeline, "pipeline_name", None), plan.resources
    )
    pipeline_drop(pipeline, resources=sorted(plan.resources), schema_name=schema_name)()
    return dict(plan.tables)
