"""Healing a missing or emptied destination table before a dlt run.

dlt skips its table checks when a schema's hash is unchanged
(``update_stored_schema`` returns early), so a table dropped outside dlt is
never recreated and every later load fails. A table emptied outside dlt keeps
its stored incremental cursor, so the next run loads only rows after the
cursor and the history is lost without an error.

The decision is made here, in plain Python with no Dagster and no database:
given which tables each resource owns, which of them exist, which are empty and
which resources hold a stored cursor, :func:`decide` says which resources to
drop and why. The caller (``dlt_heal_run``) gathers those facts, performs the
drop with dlt's own ``pipeline_drop`` and reports the result.

Healing is off unless the pipeline's YAML carries a ``heal:`` block, and each
of its two switches defaults to false.
"""
from dataclasses import dataclass, field
from typing import Collection, Dict, Mapping, Tuple

from pydantic import BaseModel, ConfigDict

MISSING = "missing"
EMPTY = "empty"


class HealSettings(BaseModel):
    """A pipeline's ``heal:`` block."""

    model_config = ConfigDict(extra="forbid")

    missing_tables: bool = False
    empty_tables: bool = False

    @property
    def enabled(self) -> bool:
        return self.missing_tables or self.empty_tables


@dataclass(frozen=True)
class ResourceTables:
    """The destination tables one resource owns: its root tables and their nested tables."""

    root: Tuple[str, ...] = ()
    nested: Tuple[str, ...] = ()

    @property
    def all(self) -> Tuple[str, ...]:
        return self.root + self.nested


@dataclass
class HealPlan:
    """What to heal. ``resources`` maps a resource to its reason; ``tables`` maps each offending table."""

    resources: Dict[str, str] = field(default_factory=dict)
    tables: Dict[str, str] = field(default_factory=dict)

    def __bool__(self) -> bool:
        return bool(self.resources)


def tables_to_probe_for_emptiness(
    tables_by_resource: Mapping[str, ResourceTables],
    with_cursor: Collection[str],
    settings: HealSettings,
) -> Tuple[str, ...]:
    """The root tables whose row count matters: only a resource with a stored cursor, only when asked.

    A nested table can be legitimately empty (no parent row had children), so only
    root tables are ever probed.
    """
    if not settings.empty_tables:
        return ()
    return tuple(
        table
        for resource, tables in tables_by_resource.items()
        if resource in with_cursor
        for table in tables.root
    )


def decide(
    tables_by_resource: Mapping[str, ResourceTables],
    existing: Collection[str],
    empty: Collection[str],
    with_cursor: Collection[str],
    settings: HealSettings,
) -> HealPlan:
    """Which resources to drop and reload in full, and why.

    ``existing`` holds the tables found in the destination and ``empty`` the root
    tables found to hold no rows. A resource with a missing table is healed as
    ``missing`` when ``missing_tables`` is on. A resource with an empty root table
    AND a stored cursor is healed as ``empty`` when ``empty_tables`` is on. A
    resource that is both is reported as missing.
    """
    plan = HealPlan()
    for resource, tables in tables_by_resource.items():
        if settings.missing_tables:
            gone = [t for t in tables.all if t not in existing]
            if gone:
                plan.resources[resource] = MISSING
                plan.tables.update({t: MISSING for t in gone})
                continue
        if settings.empty_tables and resource in with_cursor:
            hollow = [t for t in tables.root if t in existing and t in empty]
            if hollow:
                plan.resources[resource] = EMPTY
                plan.tables.update({t: EMPTY for t in hollow})
    return plan
