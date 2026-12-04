"""``ScheduleComponent``: several schedules in one YAML file, each one asset job.

A schedule selects assets by key (or by a Dagster selection string) from any component in the
code location, carries a Kubernetes size tag and a cron. Selections are resolved when the code
location loads, so a key that does not exist is a load failure, not a job over nothing.
"""
from typing import AbstractSet, Annotated, Any, Dict, FrozenSet, List, Literal, Optional, Tuple, Union

import dagster as dg
from dagster._core.definitions.asset_key import AssetKey
from dagster.components import Component, ComponentLoadContext
from dagster.components.resolved.base import Resolvable
from dagster.components.resolved.model import Model, Resolver
from pydantic import BaseModel, ConfigDict, ValidationError

from dag_tools.utils.k8s import resolve_k8s_resource_tags
from dag_tools.utils.settings import as_written

K8S_TAG = "dagster-k8s/config"
_LISTED = 10


def _cron_ok(cron: str) -> bool:
    try:
        from dagster._utils.schedules import is_valid_cron_string
    except ImportError:  # pragma: no cover - older Dagster layouts
        from dagster._core.definitions.schedule_definition import is_valid_cron_string  # type: ignore
    return bool(is_valid_cron_string(cron))


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SizeDefaults(_Strict):
    cpu: str
    memory: str


class Select(_Strict):
    keys: List[str]


class ScheduleEntry(_Strict):
    name: str
    cron: str
    select: Union[str, Select]
    size: Optional[str] = None
    tags: Dict[str, Any] = {}
    exclude_from: List[str] = []
    missing: Literal["skip", "fail"] = "fail"
    enabled: bool = False


def _key(text: str) -> AssetKey:
    """``a/b/c`` -> AssetKey(["a", "b", "c"]). Never parsed as a selection."""
    return AssetKey(text.split("/"))


def _listed(names: List[str]) -> str:
    shown = ", ".join(names[:_LISTED])
    return shown + (f" and {len(names) - _LISTED} more" if len(names) > _LISTED else "")


def _executable(asset_graph: Any, key: AssetKey) -> bool:
    return bool(asset_graph.has(key) and asset_graph.get(key).is_executable)


class ScheduleSelection(dg.AssetSelection):
    """One schedule's assets, resolved against the code location's whole graph at load.

    Why a subclass: the graph is only known once every component has been built, and the
    selection is the one hook Dagster calls with it. Present means the graph has the key AND
    it is executable (an external ``AssetSpec`` is in the graph but a job cannot run it).
    """

    def __init__(
        self,
        schedule: str,
        file: Optional[str],
        keys: Optional[List[AssetKey]],
        text: Optional[str],
        missing: str,
        excluders: Tuple["ScheduleSelection", ...] = (),
    ) -> None:
        self.schedule = schedule
        self.file = file
        self.keys = keys
        self.text = text
        self.missing = missing
        self.excluders = excluders

    def _where(self) -> str:
        return f"schedule {self.schedule!r}" + (f" ({self.file})" if self.file else "")

    def own_keys(self, asset_graph: Any, strict: bool) -> FrozenSet[AssetKey]:
        """This schedule's keys before any exclusion. ``strict=False`` never refuses (for a neighbour)."""
        if self.keys is not None:
            present = [k for k in self.keys if _executable(asset_graph, k)]
            if strict and self.missing == "fail" and len(present) != len(self.keys):
                absent = [k.to_user_string() for k in self.keys if not _executable(asset_graph, k)]
                raise ValueError(
                    f"{self._where()} names assets that are not in the code location (or are "
                    f"not executable): {_listed(absent)}. Fix the key, or set `missing: skip`."
                )
            return frozenset(present)
        selected = dg.AssetSelection.from_string(self.text or "").resolve_inner(asset_graph, allow_missing=True)
        return frozenset(k for k in selected if _executable(asset_graph, k))

    def resolve_inner(self, asset_graph: Any, allow_missing: bool) -> AbstractSet[AssetKey]:
        result = set(self.own_keys(asset_graph, strict=True))
        for other in self.excluders:
            result -= other.own_keys(asset_graph, strict=False)
        if not result:
            raise ValueError(
                f"{self._where()} selects no assets: every key is missing, skipped or taken "
                f"by `exclude_from`. Remove the schedule or fix its selection."
            )
        return result

    def __eq__(self, other: object) -> bool:
        return self is other

    def __hash__(self) -> int:
        return id(self)

    def __repr__(self) -> str:
        return f"ScheduleSelection({self.schedule!r})"


def _written(context: Any, value: Any) -> Any:
    return as_written(context, value)


Written = Annotated[Any, Resolver(_written, model_field_type=Any)]


def _validate(file: Optional[str], timezone: str, sizes: Dict[str, Any], schedules: Any) -> List[ScheduleEntry]:
    where = f" in {file}" if file else ""
    if not timezone:
        raise ValueError(f"ScheduleComponent{where} needs `timezone`")
    if not schedules:
        raise ValueError(f"ScheduleComponent{where} has no `schedules`")
    try:
        size_table = {k: SizeDefaults.model_validate(v) for k, v in (sizes or {}).items()}
        entries = [ScheduleEntry.model_validate(s) for s in schedules]
    except ValidationError as error:
        raise ValueError(f"ScheduleComponent{where}: {error}") from error
    seen: set = set()
    for entry in entries:
        if entry.name in seen:
            raise ValueError(f"ScheduleComponent{where} defines the schedule {entry.name!r} twice")
        seen.add(entry.name)
        if not _cron_ok(entry.cron):
            raise ValueError(f"schedule {entry.name!r}{where}: {entry.cron!r} is not a valid cron string")
        if entry.size is not None and entry.size not in size_table:
            raise ValueError(
                f"schedule {entry.name!r}{where} has size {entry.size!r}, which is not in `sizes` "
                f"({sorted(size_table)})"
            )
        if entry.size is not None and K8S_TAG in entry.tags:
            raise ValueError(
                f"schedule {entry.name!r}{where} sets both `size` and the tag {K8S_TAG!r}; use one"
            )
        if isinstance(entry.select, str):
            try:
                dg.AssetSelection.from_string(entry.select)
            except AttributeError as error:
                raise ValueError(
                    f"schedule {entry.name!r}{where}: a selection string needs Dagster with "
                    f"AssetSelection.from_string; installed is {dg.__version__}"
                ) from error
            except Exception as error:
                raise ValueError(
                    f"schedule {entry.name!r}{where}: cannot parse the selection {entry.select!r}: {error}"
                ) from error
        elif not entry.select.keys:
            raise ValueError(f"schedule {entry.name!r}{where} has an empty `select.keys`")
    by_name = {e.name: e for e in entries}
    for entry in entries:
        for other in entry.exclude_from:
            if other not in by_name:
                raise ValueError(f"schedule {entry.name!r}{where} excludes from {other!r}, which is not in this file")
            if other == entry.name:
                raise ValueError(f"schedule {entry.name!r}{where} lists itself in `exclude_from`")
            if entry.name in by_name[other].exclude_from and entry.name < other:
                raise ValueError(
                    f"schedules {entry.name!r} and {other!r}{where} exclude each other; "
                    f"each would remove the other's assets"
                )
    return entries


class ScheduleComponent(Component, Resolvable, Model):
    """Several schedules, each one asset job over keys from any component."""

    timezone: str
    """Cron timezone, required."""

    schedules: Written
    """List of `{name, cron, select, size, tags, exclude_from, missing, enabled}`."""

    sizes: Written = None
    """Size name -> `{cpu, memory}` defaults. Env `<SIZE>_CPU_REQUEST` etc. override them."""

    def build_defs(self, context: Optional[ComponentLoadContext]) -> dg.Definitions:
        file = str(context.path) if context is not None and getattr(context, "path", None) else None
        entries = _validate(file, self.timezone, dict(self.sizes or {}), self.schedules)
        size_table = {k: SizeDefaults.model_validate(v) for k, v in (self.sizes or {}).items()}
        selections: Dict[str, ScheduleSelection] = {}
        for e in entries:
            keys = None if isinstance(e.select, str) else [_key(k) for k in e.select.keys]
            text = e.select if isinstance(e.select, str) else None
            selections[e.name] = ScheduleSelection(e.name, file, keys, text, e.missing)
        # B is told to drop what A selects: A lists B in exclude_from
        for e in entries:
            for other in e.exclude_from:
                selections[other].excluders += (selections[e.name],)
        jobs: List[Any] = []
        schedules: List[Any] = []
        for e in entries:
            tags: Dict[str, Any] = {}
            if e.size is not None:
                d = size_table[e.size]
                tags.update(resolve_k8s_resource_tags(e.size, default_cpu=d.cpu, default_mem=d.memory))
            tags.update(e.tags)
            job = dg.define_asset_job(e.name, selection=selections[e.name], tags=tags)
            jobs.append(job)
            schedules.append(dg.ScheduleDefinition(
                job=job,
                cron_schedule=e.cron,
                execution_timezone=self.timezone,
                default_status=dg.DefaultScheduleStatus.RUNNING if e.enabled else dg.DefaultScheduleStatus.STOPPED,
            ))
        return dg.Definitions(jobs=jobs, schedules=schedules)
