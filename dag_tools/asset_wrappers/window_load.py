"""Run-time half of the incremental settings: cap, look-back and window replace.

``incremental_plan`` holds the cursor arithmetic. This module applies it to a
dlt pipeline and has no Dagster import, so the asset and the dev loop share it.

* ``cursor_cap`` and ``load: window`` edit the resource's stored incremental
  state BEFORE the run (:func:`prepare_run`). The run then reads from the
  edited value and persists whatever it ends with, the same way it persists
  any cursor.
* ``lookback_days`` sets dlt's ``lag`` once the cursor column's type is known
  (:func:`lookback_adapter`), because dlt counts ``lag`` in seconds for a
  datetime and in days for a date.
* ``load: window`` deletes the destination rows of the window between the
  normalize and load steps (:func:`window_run`). The window is missing for the
  length of the load step when the load succeeds; when the load fails after the
  delete, it stays missing until the next run, which loads the pending package
  instead of extracting (dlt's ``run`` does that) and deletes nothing. The run
  after it re-reads the window as usual.
"""
from __future__ import annotations

import re
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Tuple

from dag_tools.asset_wrappers.incremental_plan import SECONDS_PER_DAY, plan_window

# ClickHouse 23.3 LTS announced lightweight DELETE as generally available:
# https://clickhouse.com/blog/clickhouse-release-23-03 ("Lightweight Deletes are now GA").
LIGHTWEIGHT_DELETE_MIN_VERSION: Tuple[int, int] = (23, 3)
# From 24.5 (ClickHouse PR #62195) a lightweight DELETE waits according to the
# setting ``lightweight_deletes_sync`` (default 2), which a user profile can lower.
LIGHTWEIGHT_SYNC_SETTING_VERSION: Tuple[int, int] = (24, 5)


class WindowLoadError(RuntimeError):
    """A window setting that cannot be honoured; the message names the setting."""


def parse_version(text: str) -> Tuple[int, ...]:
    """Numeric parts of a server version string.

    ``24.3.5.47`` -> ``(24, 3, 5, 47)``; ``23.8.1.2992-lts`` -> ``(23, 8, 1, 2992)``.
    """
    match = re.search(r"\d+(?:\.\d+)*", str(text))
    if match is None:
        raise WindowLoadError(f"cannot read a server version from {text!r}")
    return tuple(int(part) for part in match.group(0).split("."))


def server_version(client: Any) -> str:
    rows = client.execute_sql("SELECT version()")
    return str(rows[0][0])


def require_lightweight_delete(client: Any) -> str:
    """Refuse ``window_delete: lightweight`` on a server older than the minimum.

    Never falls back to a mutation: the operator chose the style.
    """
    version = server_version(client)
    minimum = ".".join(str(n) for n in LIGHTWEIGHT_DELETE_MIN_VERSION)
    if parse_version(version) < LIGHTWEIGHT_DELETE_MIN_VERSION:
        raise WindowLoadError(
            f"window_delete: lightweight needs ClickHouse {minimum} or newer, and this "
            f"server is {version}. Use window_delete: mutation, which works on it."
        )
    if parse_version(version) >= LIGHTWEIGHT_SYNC_SETTING_VERSION:
        rows = client.execute_sql(
            "SELECT value FROM system.settings WHERE name = 'lightweight_deletes_sync'"
        )
        value = str(rows[0][0]) if rows else ""
        if value == "0":
            raise WindowLoadError(
                f"window_delete: lightweight would not wait on this server ({version}): "
                f"the setting lightweight_deletes_sync is {value}, so the DELETE returns "
                f"before it is done. Set it to 1 or more for this user, or use "
                f"window_delete: mutation."
            )
    # Below 24.5 no settings are read: ClickHouse v24.3.1.2672-lts,
    # src/Interpreters/InterpreterDeleteQuery.cpp, forces
    # ``mutations_sync = 2`` ("Lightweight delete is always synchronous").
    return version


def refuse_window_delete_elsewhere(settings: Dict[str, Any], dest_driver: str) -> None:
    """``window_delete`` names a ClickHouse statement; any other destination is refused at load."""
    if str(dest_driver).lower() == "clickhouse":
        return
    for table, spec in settings.items():
        if spec.window_delete:
            raise ValueError(
                f"table_config for '{table}': window_delete: {spec.window_delete} applies "
                f"to a ClickHouse destination only, and this one is {dest_driver!r}, "
                f"which uses a plain DELETE. Drop window_delete."
            )


def window_delete_sql(style: Optional[str], clickhouse: bool, table: str, column: str) -> str:
    """The statement for one window. ``table`` and ``column`` arrive already quoted.

    The window start is a bound parameter (``%s``); nothing is interpolated.
    """
    if not clickhouse:
        return f"DELETE FROM {table} WHERE {column} >= %s"
    if style == "lightweight":
        # The wait is checked before the run (``require_lightweight_delete``); no SETTINGS clause.
        return f"DELETE FROM {table} WHERE {column} >= %s"
    return f"ALTER TABLE {table} DELETE WHERE {column} >= %s SETTINGS mutations_sync = 2"


@dataclass
class WindowTarget:
    """One table whose window is replaced in this run."""

    table: str          # source table name, as written in table_config
    cursor: str
    window_start: Any
    style: Optional[str]


def _is_clickhouse(pipeline: Any) -> bool:
    dest = getattr(pipeline, "destination", None)
    return "clickhouse" in str(getattr(dest, "destination_type", "") or "")


def _stored_cursor(state: Dict[str, Any], source_name: str, resource: str, cursor: str) -> Optional[Dict[str, Any]]:
    return (
        state.get("sources", {}).get(source_name, {}).get("resources", {})
        .get(resource, {}).get("incremental", {}).get(cursor)
    )


EXTRACT_STARTED_AT = "extract_started_at"


def _wanted(source: Any, settings: Dict[str, Any], names: Optional[Iterable[str]]) -> List[str]:
    return [
        n for n in (names if names is not None else settings)
        if n in settings and n in source.resources
        and (settings[n].cursor_cap or settings[n].load == "window")
    ]


def _resource_state(state: Dict[str, Any], source_name: str, resource: str, create: bool = False) -> Optional[Dict[str, Any]]:
    node = state
    for key in ("sources", source_name, "resources", resource):
        if create:
            node = node.setdefault(key, {})
        else:
            node = node.get(key) if isinstance(node, dict) else None
            if node is None:
                return None
    return node


def _stored_extract_started_at(state: Dict[str, Any], source_name: str, resource: str) -> Optional[datetime]:
    node = _resource_state(state, source_name, resource)
    raw = node.get(EXTRACT_STARTED_AT) if node else None
    return datetime.fromisoformat(raw) if raw else None


def _record_extract_started_at(
    pipeline: Any, source_name: str, names: List[str], value: Optional[Any]
) -> Dict[str, Any]:
    """Set (or, with ``None``, remove) ``extract_started_at`` in each resource's state.

    Returns the previous values, so a failed extract can put them back.
    """
    previous: Dict[str, Any] = {}
    with pipeline.managed_state() as managed:
        for name in names:
            node = _resource_state(managed, source_name, name, create=value is not None)
            if node is None:
                previous[name] = None
                continue
            previous[name] = node.get(EXTRACT_STARTED_AT)
            if value is None:
                node.pop(EXTRACT_STARTED_AT, None)
            else:
                node[EXTRACT_STARTED_AT] = value
    return previous


def _restore_extract_started_at(pipeline: Any, source_name: str, previous: Dict[str, Any]) -> None:
    with pipeline.managed_state() as managed:
        for name, value in previous.items():
            node = _resource_state(managed, source_name, name)
            if node is None:
                continue
            if value is None:
                node.pop(EXTRACT_STARTED_AT, None)
            else:
                node[EXTRACT_STARTED_AT] = value


def prepare_run(
    pipeline: Any,
    source: Any,
    settings: Dict[str, Any],
    names: Optional[Iterable[str]] = None,
    now: Optional[datetime] = None,
) -> List[WindowTarget]:
    """Clamp stored cursors (``cursor_cap``) and plan the windows (``load: window``).

    ``settings`` maps a table to an object with ``cursor``, ``lookback_days``,
    ``cursor_cap`` and ``load``. A clamped value keeps the stored type and
    timezone, and its boundary hashes are cleared, because the rows at the old
    boundary are no longer the boundary.
    """
    now = now or datetime.now(timezone.utc)
    wanted = _wanted(source, settings, names)
    if not wanted:
        return []
    if pipeline.config.restore_from_destination and not pipeline.dev_mode:
        # Restore first, or a fresh worker edits an empty state.
        pipeline.sync_destination()
    state = pipeline.state
    plans: Dict[str, Any] = {}
    for name in wanted:
        spec = settings[name]
        entry = _stored_cursor(state, source.name, name, spec.cursor)
        stored = entry.get("last_value") if entry else None
        if stored is None:
            continue
        # The cap is the time the stored value was extracted; with none recorded
        # (first capped run, or the cap was just turned on) it is the current time.
        limit = _stored_extract_started_at(state, source.name, name) or now
        try:
            plans[name] = plan_window(
                stored, limit, spec.lookback_days, bool(spec.cursor_cap)
            )
        except TypeError as error:
            raise WindowLoadError(
                f"table {name!r}, cursor {spec.cursor!r}: {error}"
            ) from error
    clamps = {n: p for n, p in plans.items() if p.was_clamped}
    if clamps:
        with pipeline.managed_state() as managed:
            for name, plan in clamps.items():
                entry = _stored_cursor(managed, source.name, name, settings[name].cursor)
                entry["last_value"] = plan.clamped
                entry["unique_hashes"] = []
    targets = [
        WindowTarget(n, settings[n].cursor, plans[n].window_start, settings[n].window_delete)
        for n in wanted if n in plans and settings[n].load == "window"
    ]
    if any(t.style == "lightweight" for t in targets) and _is_clickhouse(pipeline):
        with pipeline.sql_client() as client:
            require_lightweight_delete(client)
    return targets


def _delete_window(pipeline: Any, source: Any, targets: List[WindowTarget]) -> None:
    clickhouse = _is_clickhouse(pipeline)
    naming = pipeline.default_schema.naming
    with pipeline.destination_client() as dest, pipeline.sql_client() as client:
        for target in targets:
            resource = source.resources[target.table]
            table = naming.normalize_table_identifier(
                resource.table_name if isinstance(resource.table_name, str) else target.table
            )
            if not dest.get_storage_table(table)[0]:
                continue  # nothing loaded yet, nothing to replace
            sql = window_delete_sql(
                target.style, clickhouse,
                client.make_qualified_table_name(table),
                client.escape_column_name(naming.normalize_identifier(target.cursor)),
            )
            try:
                client.execute_sql(sql, target.window_start)
            except Exception as error:
                if target.style != "lightweight" or not clickhouse:
                    raise
                try:
                    version = server_version(client)
                except Exception:
                    version = "unknown"
                raise WindowLoadError(
                    f"table {target.table!r}: the server rejected window_delete: "
                    f"lightweight (server version {version}): {error}"
                ) from error


@contextmanager
def window_run(
    pipeline: Any,
    source: Any,
    settings: Dict[str, Any],
    names: Optional[Iterable[str]] = None,
    now: Optional[datetime] = None,
) -> Iterator[List[WindowTarget]]:
    """Prepare the run and, in window mode, delete the window before the load step.

    With no cap and no window setting this does nothing at all.

    The window's rows are missing from the delete until the load finishes. If
    the load raises after the delete ran, they stay missing until the next
    run, which loads the pending package instead of extracting and deletes
    nothing (its extract never armed a delete). The run after that reads the
    source and deletes its window as usual.

    The delete is armed by the FIRST ``extract`` of the pipeline finishing, and
    fires on the next ``load``. A second run on the same pipeline object (a run
    record, say) therefore never deletes, and neither does one whose own
    extract failed.
    """
    now = now or datetime.now(timezone.utc)
    targets = prepare_run(pipeline, source, settings, names, now)
    capped = [n for n in _wanted(source, settings, names) if settings[n].cursor_cap]
    if not targets and not capped:
        yield targets
        return
    original_extract, original_load = pipeline.extract, pipeline.load
    seen = {"started": False, "armed": False, "fired": False}

    def extract(*args: Any, **kwargs: Any) -> Any:
        if seen["started"]:
            return original_extract(*args, **kwargs)
        seen["started"] = True
        previous: Optional[Dict[str, Any]] = None
        if capped:
            # In the state this package carries, beside the cursor it extracts.
            previous = _record_extract_started_at(
                pipeline, source.name, capped, now.astimezone(timezone.utc).isoformat()
            )
        try:
            result = original_extract(*args, **kwargs)
        except BaseException:
            if previous is not None:
                _restore_extract_started_at(pipeline, source.name, previous)
            raise
        seen["armed"] = True
        return result

    def load(*args: Any, **kwargs: Any) -> Any:
        if seen["armed"] and not seen["fired"]:
            seen["fired"] = True
            _delete_window(pipeline, source, targets)
        return original_load(*args, **kwargs)

    pipeline.extract, pipeline.load = extract, load
    try:
        yield targets
    finally:
        # The instance attributes shadow the methods; dropping them restores the class's.
        pipeline.__dict__.pop("extract", None)
        pipeline.__dict__.pop("load", None)


def window_adapter(
    settings: Dict[str, Any], inner: Optional[Callable[..., Any]] = None
) -> Callable[[Any], Any]:
    """A ``table_adapter_callback`` that finishes the incremental once the table is reflected.

    It runs after reflection and before the first query is built, which is the
    first moment the cursor column's type is known. It

    * sets dlt's ``lag`` from ``lookback_days``: seconds for a datetime column,
      days for a date column; any other type is refused naming table and column;
    * for ``load: window``, sets the incremental's ``primary_key`` to ``()`` so
      dlt's boundary dedup is off. Passing it as an incremental argument does
      not survive: sql_database copies the reflected key over it.
    """
    import dlt
    import sqlalchemy as sa

    def adapt(table: Any) -> Any:
        if inner is not None:
            table = inner(table) or table
        spec = settings.get(table.name)
        if spec is None:
            return table
        wrapper = dlt.current.resource().incremental
        if spec.load == "window":
            # dlt copies the reflected key onto the incremental when it applies the
            # reflected hints, which would turn the dedup back on. An append table
            # has no use for the key, so the reflected one is dropped here.
            keys = [column.name for column in table.primary_key.columns]
            for column in list(table.primary_key.columns):
                column.primary_key = False
            table.primary_key = sa.PrimaryKeyConstraint()
            # The resource carries no table-level key (``build_table_hints`` moved it to
            # column hints), because dlt copies one onto the incremental on each merge.
            resource = dlt.current.resource()
            if keys:
                # Keep the destination schema's key hints (a table's DDL may use them);
                # only the incremental's dedup is switched off.
                resource.apply_hints(columns=[{"name": k, "primary_key": True} for k in keys])
            wrapper.incremental.primary_key = ()
        if not spec.lookback_days:
            wrapper.bind(None)
            return table
        column = table.c.get(spec.cursor)
        ctype = getattr(column, "type", None)
        if isinstance(ctype, sa.DateTime):
            lag = spec.lookback_days * SECONDS_PER_DAY
        elif isinstance(ctype, sa.Date):
            if float(spec.lookback_days) != int(spec.lookback_days):
                raise WindowLoadError(
                    f"table {table.name!r}: lookback_days is {spec.lookback_days!r} but column "
                    f"{spec.cursor!r} is a date, which moves in whole days; use a whole number "
                    "of days, or a datetime cursor for a fraction."
                )
            lag = spec.lookback_days
        else:
            raise WindowLoadError(
                f"table {table.name!r}: lookback_days needs a date or datetime cursor, "
                f"and column {spec.cursor!r} is {ctype!r}."
            )
        wrapper.incremental.lag = lag
        # start_value was taken when the incremental was bound, before the lag.
        wrapper.bind(None)
        return table

    return adapt


__all__ = [
    "LIGHTWEIGHT_DELETE_MIN_VERSION", "WindowLoadError", "WindowTarget", "window_adapter",
    "parse_version", "prepare_run", "require_lightweight_delete", "window_delete_sql",
    "window_run",
]
