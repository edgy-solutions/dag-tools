"""The ``snowflake_bulk`` source kind: read whole Snowflake tables in cursor windows.

A table is read, never a query. Per table the kind describes the columns, plans one
Arrow schema (``snowflake_plan``), reads each cursor window through the connector's
Arrow batches, casts every batch to the plan and yields it. The table's cursor is kept
in the resource's own dlt state, in the layout dlt's incremental uses
(``resources.<table>.incremental.<column>.last_value``), so ``cursor_cap`` and
``load: window`` (``window_load``) and dlt's drop and the heal both act on it unchanged.

``transport`` is chosen per table. ``arrow`` is built; ``unload`` is refused at load.

No module-level ``from __future__ import annotations``: dlt inspects resource signatures.
"""
import logging
from dataclasses import dataclass
from datetime import date, datetime, timezone
from types import SimpleNamespace
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple

import dlt
from dagster import AssetKey, AssetSpec

from dag_tools.asset_wrappers.snowflake_plan import (
    PlanError,
    PlannedColumn,
    Window,
    cast_to_plan,
    dlt_columns,
    plan_columns,
    planned_schema,
    quote_ident,
    window_sql,
)
from dag_tools.asset_wrappers.snowflake_windows import plan_windows, value_to_store
from dag_tools.asset_wrappers.source_kinds import SourceKind, register_source_kind

logger = logging.getLogger(__name__)

KIND_NAME = "snowflake_bulk"
TRANSPORTS = ("arrow", "unload")
_ALLOWED = ("type", "database", "schema", "credentials")


# --------------------------------------------------------------------------- config


@dataclass
class BulkConfig:
    database: str
    schema: str
    credentials: Dict[str, Any]


def parse_config(source_config: Mapping[str, Any]) -> BulkConfig:
    """The ``source_config`` of a snowflake_bulk source, or a ValueError naming the key that is wrong."""
    unknown = sorted(set(source_config) - set(_ALLOWED))
    if unknown:
        raise ValueError(
            f"source_config: {unknown} are not read by a snowflake_bulk source. "
            f"It reads {[k for k in _ALLOWED if k != 'type']}"
        )
    for name in ("database", "schema"):
        value = source_config.get(name)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"source_config.{name} is required for a snowflake_bulk source")
    credentials = source_config.get("credentials")
    if not isinstance(credentials, Mapping) or not credentials:
        raise ValueError(
            "source_config.credentials is required for a snowflake_bulk source: a mapping of "
            "connection arguments (account, user, password, warehouse, ...); a value may be "
            "{env: NAME}"
        )
    return BulkConfig(
        database=source_config["database"], schema=source_config["schema"],
        credentials=dict(credentials),
    )


def connect(credentials: Mapping[str, Any]) -> Any:
    """Open a connection from the resolved credentials. Tests replace this function."""
    try:
        import snowflake.connector
    except ImportError as error:
        raise ValueError(
            "source_config.type is 'snowflake_bulk', which needs snowflake-connector-python"
        ) from error
    return snowflake.connector.connect(**dict(credentials))


# --------------------------------------------------------------------------- reading


def _temporal(value: Any) -> bool:
    return isinstance(value, date)


def _coerce(value: Any, like: Any) -> Any:
    """A stored value as the type of ``like``; dlt returns a date or datetime already, a string only by hand."""
    if isinstance(value, str) and _temporal(like):
        parsed = datetime.fromisoformat(value)
        return parsed if isinstance(like, datetime) else parsed.date()
    return value


def _qualified(cfg: BulkConfig, table: str) -> str:
    return ".".join(quote_ident(p) for p in (cfg.database, cfg.schema, table))


def _naming(fallback: Any) -> Any:
    try:
        return dlt.current.source_schema().naming
    except Exception:
        return fallback


def _cursor_column(table: str, cursor: str, columns: Sequence[PlannedColumn]) -> PlannedColumn:
    for column in columns:
        if column.source_name == cursor:
            return column
    raise ValueError(
        f"table {table!r}: cursor column {cursor!r} is not among the columns read "
        f"({[c.source_name for c in columns]})"
    )


def _stored(table: str, cursor: str, like: Any) -> Any:
    node = (dlt.current.resource_state(table).get("incremental") or {}).get(cursor) or {}
    return _coerce(node.get("last_value"), like)


def _keep(table: str, cursor: str, value: Any) -> None:
    state = dlt.current.resource_state(table)
    state.setdefault("incremental", {}).setdefault(cursor, {})["last_value"] = value


def _batch_max(batch: Any, column: str) -> Any:
    import pyarrow.compute as pc

    return pc.max(batch.column(column)).as_py()


def _plan(
    table: str, spec: Any, low: Any, high: Any, stored: Any, now: datetime
) -> List[Window]:
    if low is None or high is None:
        return []
    cursor = spec.cursor
    if not _temporal(low):
        for key in ("window_days", "horizon_days", "lookback_days"):
            if getattr(spec, key, None):
                raise ValueError(
                    f"table {table!r}: {key} needs a date or datetime cursor, and column "
                    f"{cursor!r} holds {type(low).__name__} values"
                )
        if getattr(spec, "cursor_cap", None) == "now":
            raise ValueError(
                f"table {table!r}: cursor_cap needs a date or datetime cursor, and column "
                f"{cursor!r} holds {type(low).__name__} values"
            )
        return [Window(stored if stored is not None else low, None)]
    try:
        return plan_windows(
            stored, low, high, now,
            lookback_days=spec.lookback_days,
            cursor_cap=spec.cursor_cap == "now",
            window_days=spec.window_days,
            horizon_days=spec.horizon_days,
        )
    except (TypeError, ValueError) as error:
        raise ValueError(f"table {table!r}, cursor {cursor!r}: {error}") from error


def read_table(
    cfg: BulkConfig, table: str, spec: Optional[Any], select: Optional[Sequence[str]],
    fallback_naming: Any,
) -> Iterator[Any]:
    """Yield the table's Arrow batches, planned and cast; the connection closes when this ends or fails."""
    connection = connect(cfg.credentials)
    try:
        cursor_ = connection.cursor()
        try:
            yield from _read(cursor_, cfg, table, spec, select, fallback_naming)
        finally:
            cursor_.close()
    finally:
        connection.close()


def _read(
    db: Any, cfg: BulkConfig, table: str, spec: Optional[Any], select: Optional[Sequence[str]],
    fallback_naming: Any,
) -> Iterator[Any]:
    fq = _qualified(cfg, table)
    wanted = ", ".join(quote_ident(c) for c in select) if select else "*"
    columns = plan_columns(db.describe(f"SELECT {wanted} FROM {fq}"), _naming(fallback_naming))
    schema = planned_schema(columns)
    hints = dlt.mark.make_hints(columns=dlt_columns(columns))

    column_name = spec.cursor if spec is not None else None
    stored: Any = None
    cursor_column: Optional[PlannedColumn] = None
    plan: List[Optional[Window]]
    now = datetime.now(timezone.utc)
    if column_name:
        cursor_column = _cursor_column(table, column_name, columns)
        quoted = quote_ident(column_name)
        db.execute(f"SELECT MIN({quoted}), MAX({quoted}) FROM {fq}")
        low, high = db.fetchone()
        stored = _stored(table, column_name, low)
        plan = list(_plan(table, spec, low, high, stored, now))
    else:
        plan = [None]

    loaded: Any = None
    first = True
    for window in plan:
        sql, params = window_sql(cfg.database, cfg.schema, table, columns, column_name, window)
        db.execute(sql, params)
        for batch in db.fetch_arrow_batches():
            try:
                batch = cast_to_plan(batch, schema)
            except PlanError as error:
                raise PlanError(f"table {table!r}: {error}") from error
            if cursor_column is not None and batch.num_rows:
                top = _batch_max(batch, cursor_column.name)
                if top is not None and (loaded is None or top > loaded):
                    loaded = top
            if first:
                first = False
                yield dlt.mark.with_hints(batch, hints)
            else:
                yield batch
    if column_name and loaded is not None:
        value = value_to_store(loaded, now, getattr(spec, "cursor_cap", None) == "now") if _temporal(loaded) else loaded
        if stored is not None and value is not None:
            try:
                value = max(value, stored)
            except TypeError:
                pass
        _keep(table, column_name, value)


# --------------------------------------------------------------------------- the source


def _hint_for(hints: Mapping[str, Any], table: str) -> Dict[str, Any]:
    found = hints.get(table)
    if found is None:
        found = hints.get(table.lower())
    return dict(found or {})


def _by_table(mapping: Mapping[str, Any], table: str) -> Any:
    found = mapping.get(table)
    return found if found is not None else mapping.get(table.lower())


def build_bulk_source(base: Dict[str, Any], config: Any) -> Any:
    """The dlt source of one ``(database, schema)`` unit."""
    cfg = parse_config(base["source_config"])
    specs = dict(getattr(config, "table_specs", None) or {})
    select_columns = dict(getattr(config, "select_columns", None) or {})
    hints = dict(getattr(config, "hints", None) or {})
    disposition = (getattr(config, "pipeline_kwargs", None) or {}).get("write_disposition")
    holder: Dict[str, Any] = {}

    def table_resource(table: str) -> Any:
        spec = _by_table(specs, table)
        select = _by_table(select_columns, table)

        def rows() -> Iterator[Any]:
            yield from read_table(cfg, table, spec, select, holder["source"].schema.naming)

        return dlt.resource(rows, name=table)

    @dlt.source(name=f"{KIND_NAME}_{base['creds'].schema}")
    def bulk_source() -> Iterator[Any]:
        for table in base["tables"]:
            yield table_resource(table)

    source = bulk_source()
    holder["source"] = source
    for table in base["tables"]:
        resource = source.resources[table]
        hint = _hint_for(hints, table)
        spec = _by_table(specs, table)
        if disposition:
            resource.apply_hints(write_disposition=disposition)
        resource.apply_hints(**{k: v for k, v in hint.items() if k != "incremental"})
        if not (disposition or hint.get("write_disposition")):
            if spec is not None and spec.cursor:
                resource.apply_hints(write_disposition="merge")
            else:
                resource.apply_hints(write_disposition="replace")
    from dag_tools.asset_wrappers.dlt_assets_factory import apply_destination_naming

    dest = base.get("dest") or {}
    apply_destination_naming(source, dest.get("driver"), base["creds"].database, base["creds"].schema)
    if getattr(config, "add_timestamp", False):
        from dag_tools.asset_wrappers.dlt_assets_factory import make_add_timestamp

        for resource in source.resources.values():
            resource.add_map(make_add_timestamp())
    if getattr(config, "limit", 0):
        source = source.add_limit(config.limit, count_rows=True)
    return source


# --------------------------------------------------------------------------- the kind


def _names(sources: Sequence[Any]) -> List[Tuple[str, Optional[AssetKey]]]:
    out: List[Tuple[str, Optional[AssetKey]]] = []
    for entry in sources or []:
        if isinstance(entry, AssetKey):
            out.append((str(entry.path[-1]), entry))
        elif isinstance(entry, str):
            out.append((entry, None))
        else:
            raise ValueError(f"a snowflake_bulk source reads table names or asset keys, got {entry!r}")
    return out


class SnowflakeBulkKind(SourceKind):
    sql_refusal_label = "snowflake_bulk"
    sql_refusal_note = "they are not supported by this kind, which reads whole tables and runs no filter"
    accepts_bulk_keys = True

    def validate(self, source_config: Dict[str, Any]) -> None:
        parse_config(source_config)

    def validate_group(self, group_config: Any) -> None:
        name = getattr(group_config, "name", None)
        if getattr(group_config, "table_prefix", None):
            raise ValueError(
                f"pipeline {name!r}: table_prefix does not apply to a snowflake_bulk source. Remove it."
            )
        if getattr(group_config, "ingest_runs", False):
            raise ValueError(
                f"pipeline {name!r}: ingest_runs does not apply to a snowflake_bulk source. Remove it."
            )
        if getattr(group_config, "include_blobs", None):
            raise ValueError(
                f"pipeline {name!r}: include_blobs does not apply to a snowflake_bulk source. Remove it."
            )
        for table, spec in (getattr(group_config, "table_specs", None) or {}).items():
            where = f"pipeline {name!r}: table_config for '{table}'"
            if spec.transport == "unload":
                raise ValueError(f"{where}: transport: unload is not built yet; use transport: arrow.")
            if spec.initial_value is not None:
                raise ValueError(
                    f"{where}: initial_value is not read by a snowflake_bulk source, which starts "
                    "at the table's minimum. Remove it."
                )
            for key in ("window_days", "horizon_days"):
                if getattr(spec, key) is not None and not spec.cursor:
                    raise ValueError(
                        f"{where}: {key} needs a date or datetime cursor, and this table has none."
                    )
            if spec.horizon_days is not None and spec.window_days is None:
                raise ValueError(f"{where}: horizon_days needs window_days; it cuts the windows.")

    def prepare_units(
        self, sources, source_config, dest_config, config, staging=None,
        staging_config=None, destination_override=None,
    ):
        from dag_tools.asset_wrappers import dlt_assets_parsing as parsing
        from dag_tools.asset_wrappers.window_load import refuse_window_delete_elsewhere

        self.validate(source_config)
        self.validate_group(config)
        source_config = parsing.update_from_env(source_config, True)
        dest_config = parsing.update_from_env(dest_config, True)
        staging_config = parsing.update_from_env(staging_config, True) or {}
        cfg = parse_config(source_config)
        entries = _names(sources)
        if not entries:
            raise ValueError(f"pipeline {config.name!r}: a snowflake_bulk source needs `sources` (table names)")
        if config.incremental_settings:
            refuse_window_delete_elsewhere(config.incremental_settings, dest_config.get("drivername"))

        base: Dict[str, Any] = {
            "source": {}, "tables": [],
            "creds": SimpleNamespace(drivername=KIND_NAME, database=cfg.database, schema=cfg.schema),
            "source_config": source_config,
        }
        specs: List[Any] = []
        for table, key in entries:
            if key is None:
                key = AssetKey([cfg.database, cfg.schema, table])
                specs.append(AssetSpec(key=key, kinds={"snowflake"}))
            if table in base["source"]:
                raise ValueError(f"pipeline {config.name!r}: table {table!r} is named twice")
            base["source"][table] = list(key.path)
            base["tables"].append(table)
        mapping = {cfg.database: {cfg.schema: base}}
        default_kwargs = (
            {"loader_file_format": "parquet"}
            if dest_config.get("drivername") in ["filesystem", "databricks"] else {}
        )
        default_kwargs.update(config.pipeline_kwargs)
        units = parsing._units_from_mapping(
            mapping, dest_config, config, default_kwargs,
            staging=staging, staging_config=staging_config,
            destination_override=destination_override,
        )
        for unit in units:
            unit["base"]["dest"] = {
                "driver": unit["dest_driver"],
                "database": unit["dest_database"],
                "schema": unit["dest_schema"],
            }
        return specs, units

    def build_source(self, base, database, schema, query_callback, config, dest_driver, defer_table_reflect=True):
        return build_bulk_source(base, config)


register_source_kind(KIND_NAME, SnowflakeBulkKind())
