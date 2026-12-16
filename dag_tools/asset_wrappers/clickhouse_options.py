"""Per-table ClickHouse options for dlt pipelines (no Dagster imports).

A ``clickhouse`` block in ``table_config.<table>`` sets the engine, ORDER BY,
PARTITION BY, table settings, column codecs and LowCardinality columns that dlt
uses when it CREATES the table. Nothing here runs unless a table carries a
block: with none, no hint is applied and the stock dlt destination is used.

The options take effect only when dlt creates a table. The engine, ORDER BY and
PARTITION BY of a table that already exists are not changed, and no ALTER is
issued for them. A column dlt ADDS to an existing table is created with its
codec and LowCardinality wrapper; a column that already exists keeps its type.
"""
from __future__ import annotations

import logging
from typing import Any, Dict, List, Literal, Mapping, Optional, Union

from pydantic import BaseModel, ConfigDict, Field, ValidationError

logger = logging.getLogger(__name__)

LOW_CARDINALITY_HINT = "x-clickhouse-low-cardinality"


class ClickHouseTableOptions(BaseModel):
    """The ``clickhouse`` block of one table. An unknown key is refused."""

    model_config = ConfigDict(extra="forbid")

    engine: Optional[Literal["merge_tree", "shared_merge_tree", "replicated_merge_tree"]] = Field(
        default=None, description="Table engine. Unset keeps the destination's default."
    )
    sort: Optional[List[str]] = Field(default=None, description="ORDER BY columns.")
    partition: Optional[str] = Field(default=None, description="PARTITION BY expression.")
    low_cardinality: List[str] = Field(
        default_factory=list, description="Text columns stored as LowCardinality."
    )
    codecs: Dict[str, str] = Field(default_factory=dict, description="Column name to codec.")
    settings: Dict[str, Union[str, int, float, bool]] = Field(
        default_factory=dict, description="MergeTree table settings."
    )


def parse_clickhouse_block(pipeline: str, table: str, raw: Any) -> ClickHouseTableOptions:
    """Validate one block; every refusal names the pipeline, the table and the field."""
    if isinstance(raw, ClickHouseTableOptions):
        return raw
    where = f"pipeline '{pipeline}': table_config.{table}.clickhouse"
    if not isinstance(raw, Mapping):
        raise ValueError(f"{where} must be a mapping of options, got {type(raw).__name__}")
    try:
        opts = ClickHouseTableOptions.model_validate(dict(raw))
    except ValidationError as e:
        problems = "; ".join(
            f"{'.'.join(str(p) for p in err['loc']) or '(block)'}: {err['msg']}"
            for err in e.errors()
        )
        raise ValueError(f"{where} refused: {problems}") from None
    if opts.sort is not None and not opts.sort:
        raise ValueError(f"{where}.sort is empty; name at least one column or drop it")
    if opts.partition is not None and not opts.partition.strip():
        raise ValueError(f"{where}.partition is empty; give an expression or drop it")
    for col, codec in opts.codecs.items():
        if not codec.strip():
            raise ValueError(f"{where}.codecs.{col} is empty; give a codec or drop it")
    return opts


def check_clickhouse_blocks(pipeline: str, raw_table_config: Mapping[str, Any]) -> None:
    """Parse every ``clickhouse`` block in a raw ``table_config`` so a refusal names the pipeline."""
    for table, spec in (raw_table_config or {}).items():
        raw = spec.get("clickhouse") if isinstance(spec, Mapping) else None
        if raw is not None:
            parse_clickhouse_block(pipeline, table, raw)


def collect_clickhouse_options(
    pipeline: str,
    table_config: Mapping[str, Any],
    select_columns: Optional[Mapping[str, List[str]]] = None,
) -> Dict[str, ClickHouseTableOptions]:
    """The blocks of a parsed ``table_config``, checked against what is known at load.

    A column the options name must survive ``select_columns`` when the table has one.
    """
    out: Dict[str, ClickHouseTableOptions] = {}
    for table, spec in table_config.items():
        raw = getattr(spec, "clickhouse", None)
        if raw is None:
            continue
        opts = parse_clickhouse_block(pipeline, table, raw)
        selected = (select_columns or {}).get(table)
        if selected is not None:
            named = {
                "sort": opts.sort or [],
                "low_cardinality": opts.low_cardinality,
                "codecs": list(opts.codecs),
            }
            for field, columns in named.items():
                for col in columns:
                    if col not in selected:
                        raise ValueError(
                            f"pipeline '{pipeline}': table_config.{table}.clickhouse.{field} "
                            f"names column '{col}', which select_columns drops from "
                            f"'{table}'. Add it to select_columns or remove it here."
                        )
        out[table] = opts
    return out


def refuse_unless_clickhouse(pipeline: str, options: Mapping[str, Any], drivername: Optional[str]) -> None:
    """A ``clickhouse`` block on any other destination is refused, naming each table."""
    if options and drivername != "clickhouse":
        tables = ", ".join(f"table_config.{t}.clickhouse" for t in sorted(options))
        raise ValueError(
            f"pipeline '{pipeline}': {tables} is set, but the destination is "
            f"{drivername!r}, not clickhouse. Remove the block or point the pipeline "
            f"at a ClickHouse destination."
        )


def apply_clickhouse_options(source: Any, options: Mapping[str, ClickHouseTableOptions]) -> None:
    """Put each table's options on its resource. A table with no resource is left alone."""
    if not options:
        return
    from dlt.destinations.adapters import clickhouse_adapter

    for table, opts in options.items():
        resource = source.resources.get(table)
        if resource is None:
            continue
        clickhouse_adapter(
            resource,
            table_engine_type=opts.engine,
            sort=list(opts.sort) if opts.sort else None,
            partition=opts.partition,
            settings=dict(opts.settings) or None,
            codecs=dict(opts.codecs) or None,
        )
        if opts.low_cardinality:
            resource.apply_hints(
                columns={c: {"name": c, LOW_CARDINALITY_HINT: True} for c in opts.low_cardinality}
            )


def reflect_sql_columns(credentials: Any, schema: Optional[str], tables: Any) -> Dict[str, Dict[str, str]]:
    """Column name to ``text`` or the SQL type's name, for each table, read from the source.

    Read before the run (the sources defer reflection to extract time, so the resources do not
    know their columns yet). Read only; a table the source does not have is left out.
    """
    import sqlalchemy as sa
    from dlt.sources.sql_database.helpers import engine_from_credentials

    engine = engine_from_credentials(credentials)
    try:
        inspector = sa.inspect(engine)
        out: Dict[str, Dict[str, str]] = {}
        for table in tables:
            if not inspector.has_table(table, schema=schema):
                continue
            out[table] = {
                c["name"]: "text" if isinstance(c["type"], sa.String) else type(c["type"]).__name__.lower()
                for c in inspector.get_columns(table, schema=schema)
            }
        return out
    finally:
        engine.dispose()


def check_reflected_columns(
    pipeline: str,
    columns_by_table: Mapping[str, Mapping[str, str]],
    options: Mapping[str, ClickHouseTableOptions],
) -> None:
    """Refuse a named column the table does not have, or a LowCardinality column that is not text.

    ``columns_by_table`` maps table to column name to ``text`` or another type name. Runs before
    anything is created or loaded.
    """
    for table, opts in options.items():
        columns = columns_by_table.get(table)
        if columns is None:
            continue
        where = f"pipeline '{pipeline}': table_config.{table}.clickhouse"
        named = {
            "sort": opts.sort or [],
            "low_cardinality": opts.low_cardinality,
            "codecs": list(opts.codecs),
        }
        for field, cols in named.items():
            for col in cols:
                if col not in columns:
                    raise ValueError(
                        f"{where}.{field} names column '{col}', which table '{table}' "
                        f"does not have. Columns: {sorted(columns)}"
                    )
        for col in opts.low_cardinality:
            if columns[col] != "text":
                raise ValueError(
                    f"{where}.low_cardinality names column '{col}', whose type is "
                    f"{columns[col]!r}; only text columns can be LowCardinality."
                )


def log_existing_tables(pipeline: Any, options: Mapping[str, ClickHouseTableOptions]) -> None:
    """One INFO line per table that already exists at the destination (best effort, read only)."""
    if not options:
        return
    try:
        client_cm = pipeline.destination_client()
    except Exception:  # no destination to ask: nothing to say
        return
    try:
        with client_cm as client:
            for table in sorted(options):
                try:
                    exists, _cols = client.get_storage_table(table)
                except Exception:
                    continue
                if exists:
                    logger.info(
                        "pipeline '%s': table_config.%s.clickhouse applies only to tables dlt "
                        "creates; '%s' already exists, so its engine, ORDER BY and PARTITION BY "
                        "are unchanged.",
                        getattr(pipeline, "pipeline_name", "?"), table, table,
                    )
    except Exception:
        return


def prepare_clickhouse_run(
    pipeline_name: str,
    pipeline: Any,
    columns_by_table: Any,
    options: Mapping[str, ClickHouseTableOptions],
) -> None:
    """Everything a run checks before it creates or loads anything. No-op without a block.

    ``columns_by_table`` is a mapping, or a callable that returns one (so a source that is never
    read is not asked).
    """
    if not options:
        return
    columns = columns_by_table() if callable(columns_by_table) else columns_by_table
    check_reflected_columns(pipeline_name, columns, options)
    log_existing_tables(pipeline, options)
