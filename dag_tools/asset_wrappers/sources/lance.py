"""The ``lance`` source kind: read Lance datasets (``<uri>/<table>.lance``) into any dlt destination.

Each table is opened ONCE per run and every batch is read from that version, as Arrow
record batches (never the whole table). A column the dataset stores as a blob is not read
unless the pipeline's ``include_blobs`` names it, and then it loads as bytes.

No module-level ``from __future__ import annotations``: dlt inspects resource signatures.
``lance`` (pylance) is imported lazily; without it the load fails naming the ``lance`` extra.
"""
import logging
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from types import SimpleNamespace
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple

import dlt
from dagster import AssetKey, AssetSpec, MaterializeResult

from dag_tools.asset_wrappers.source_kinds import SourceKind, register_source_kind

logger = logging.getLogger(__name__)

KIND_NAME = "lance"
#: The database a key with fewer than three segments gets (the key has no database to read).
DEFAULT_DATABASE = "lance"
DEFAULT_SCHEMA = "lance"
#: How ``lance_upstream`` marks a source_config it resolved from ``source_config.upstream``.
UPSTREAM_ORIGIN = "source_config.upstream"
#: Run tag that reloads a lance pipeline's selected tables from scratch, once: dlt's
#: ``refresh="drop_resources"`` drops their tables (under every name dlt knows them by)
#: and resets their cursors.
REFRESH_TAG = "dag_tools/lance_refresh"
REFRESH_MODE = "drop_resources"
#: Arrow batch size for a table that loads blob bytes and has no ``batch_size`` written:
#: each batch holds its blobs in memory, so the general default would be far too large.
BLOB_BATCH_SIZE = 64
DEFAULT_BATCH_SIZE = 65536
_ALLOWED = ("type", "upstream", "uri", "storage_options", "database", "schema", "batch_size", "origin")
_UTC_NAMES = {"utc", "etc/utc", "gmt", "z", "+00:00", "00:00"}
_PLAIN_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ROW_ID = "_rowid"


def _lance() -> Any:
    try:
        import lance
    except ImportError as error:
        raise ValueError(
            "source_config.type is 'lance', which needs pylance: install the `lance` extra "
            "(`pip install \"edgy-dag-tools[lance]\"`)"
        ) from error
    return lance


# --------------------------------------------------------------------------- config


@dataclass
class LanceConfig:
    uri: str
    storage_options: Dict[str, Any] = field(default_factory=dict)
    database: Optional[str] = None
    schema: Optional[str] = None
    batch_size: Optional[int] = None
    origin: str = "source_config.uri"


def parse_config(source_config: Mapping[str, Any]) -> LanceConfig:
    """The ``source_config`` of a lance source, or a ValueError naming the key that is wrong."""
    unknown = sorted(set(source_config) - set(_ALLOWED))
    if unknown:
        raise ValueError(
            f"source_config: {unknown} are not read by a lance source. "
            f"It reads {[k for k in _ALLOWED if k not in ('type', 'origin')]}"
        )
    if "upstream" in source_config:
        raise ValueError(
            "source_config.upstream was not resolved to the upstream's datasets: it is read when the "
            "component loads (`context.build_defs`), so a lance source cannot be built without that step"
        )
    uri = source_config.get("uri")
    if not isinstance(uri, str) or not uri.strip():
        raise ValueError("source_config.uri is required for a lance source (or name an `upstream`)")
    options = source_config.get("storage_options") or {}
    if not isinstance(options, Mapping) or not all(isinstance(k, str) for k in options):
        raise ValueError("source_config.storage_options must be a mapping of string keys")
    for name in ("database", "schema"):
        value = source_config.get(name)
        if value is not None and (not isinstance(value, str) or not value.strip()):
            raise ValueError(f"source_config.{name} must be a non-empty string")
    size = source_config.get("batch_size")
    if size is not None and (isinstance(size, bool) or not isinstance(size, int) or size < 1):
        raise ValueError(f"source_config.batch_size must be a positive integer, got {size!r}")
    return LanceConfig(
        uri=uri.strip(),
        storage_options=dict(options),
        database=source_config.get("database"),
        schema=source_config.get("schema"),
        batch_size=size,
        origin=str(source_config.get("origin") or "source_config.uri"),
    )


def dataset_path(cfg: LanceConfig, name: str) -> str:
    return f"{cfg.uri.rstrip('/')}/{name}.lance"


# --------------------------------------------------------------------------- literals


def _plain(name: str) -> str:
    return name if _PLAIN_NAME.match(name) else "`" + name.replace("`", "``") + "`"


def _as_datetime(column: str, value: Any) -> datetime:
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    if isinstance(value, str):
        import pendulum

        parsed = pendulum.parse(value)
        if isinstance(parsed, datetime):
            return parsed
    raise ValueError(f"incremental cursor on column {column!r}: {value!r} is not a timestamp")


def literal(column: str, arrow_type: Any, value: Any) -> str:
    """``value`` as a Lance SQL literal for a column of ``arrow_type``, or a ValueError naming the column."""
    import pyarrow as pa

    types = pa.types
    if types.is_timestamp(arrow_type):
        zone = arrow_type.tz
        moment = _as_datetime(column, value)
        if zone is None:
            if moment.tzinfo is not None:
                moment = moment.astimezone(timezone.utc).replace(tzinfo=None)
            return f"timestamp '{moment.strftime('%Y-%m-%d %H:%M:%S.%f')}'"
        if str(zone).lower() not in _UTC_NAMES:
            raise ValueError(
                f"incremental cursor on column {column!r}: its timezone is {zone!r}, and Lance does not "
                "compare a timestamp literal against any zone but UTC correctly (it returns the wrong "
                "rows). Store the cursor as UTC"
            )
        moment = (
            moment.astimezone(timezone.utc) if moment.tzinfo is not None
            else moment.replace(tzinfo=timezone.utc)
        )
        return f"timestamp '{moment.strftime('%Y-%m-%d %H:%M:%S.%f')}+00:00'"
    if types.is_date32(arrow_type):
        day = _as_datetime(column, value)
        return f"date '{day.strftime('%Y-%m-%d')}'"
    if types.is_integer(arrow_type):
        if isinstance(value, bool) or not isinstance(value, int):
            try:
                value = int(value)
            except (TypeError, ValueError) as error:
                raise ValueError(
                    f"incremental cursor on column {column!r}: {value!r} is not an integer"
                ) from error
        return str(int(value))
    if types.is_string(arrow_type) or types.is_large_string(arrow_type):
        return "'" + str(value).replace("'", "''") + "'"
    raise ValueError(
        f"incremental cursor on column {column!r} has type {arrow_type}, which a lance source cannot "
        "push into the scan. Supported: timestamp (naive or UTC), date32, integer, string"
    )


def cursor_filter(column: str, arrow_type: Any, cursor: Any) -> Optional[str]:
    """The scanner filter for a ``dlt.sources.incremental`` bound at run time; None for no bound."""
    parts: List[str] = []
    start = getattr(cursor, "start_value", None)
    if start is not None:
        op = ">" if getattr(cursor, "range_start", "closed") == "open" else ">="
        parts.append(f"{_plain(column)} {op} {literal(column, arrow_type, start)}")
    end = getattr(cursor, "end_value", None)
    if end is not None:
        op = "<=" if getattr(cursor, "range_end", "open") == "closed" else "<"
        parts.append(f"{_plain(column)} {op} {literal(column, arrow_type, end)}")
    return " AND ".join(parts) or None


# --------------------------------------------------------------------------- reading


def is_blob(field_: Any) -> bool:
    """Whether a column is stored as a Lance blob."""
    metadata = field_.metadata or {}
    flag = metadata.get(b"lance-encoding:blob") or metadata.get("lance-encoding:blob")
    if flag is not None and str(flag.decode() if isinstance(flag, bytes) else flag).lower() == "true":
        return True
    return str(getattr(field_.type, "extension_name", "") or "").startswith("lance.blob")


class Tally:
    """What one run read: per dataset name, the version opened and the rows yielded.

    One per run, carried in the closure of that run's source: the kind is a registry
    singleton and keeps nothing.
    """

    def __init__(self) -> None:
        self.versions: Dict[str, int] = {}
        self.rows: Dict[str, int] = {}
        #: per table, only where a cursor filter was pushed down: ``used``, ``not used`` or ``unknown``
        self.cursor_index: Dict[str, str] = {}


def _scan_batches(scanner: Any) -> Iterator[Any]:
    """The one place a scan is iterated, so a test can count what the scanner returns."""
    return iter(scanner.to_batches())


#: What a lance plan prints for a scalar index lookup (measured on pylance 14).
INDEX_MARKER = "ScalarIndexQuery"


def cursor_index_use(scanner: Any) -> str:
    """Whether ``scanner``'s plan looks the filter up in a scalar index: ``used``, ``not used`` or ``unknown``."""
    try:
        plan = scanner.explain_plan()
    except Exception:  # noqa: BLE001 - the plan is a report; it may not fail the load
        return "unknown"
    return "used" if INDEX_MARKER in str(plan) else "not used"


def open_dataset(cfg: LanceConfig, name: str) -> Any:
    lance = _lance()
    path = dataset_path(cfg, name)
    try:
        return lance.dataset(path, storage_options=cfg.storage_options or None)
    except Exception as error:
        raise RuntimeError(
            f"lance dataset {path!r} could not be opened (from {cfg.origin}): {error}"
        ) from error


def plan_columns(
    name: str, schema: Any, select: Optional[Sequence[str]], include_blobs: Sequence[str],
    cursor: Optional[str],
) -> Tuple[List[str], List[str], List[str]]:
    """``(scan columns, blob columns read as bytes, blob columns left out)`` for one table."""
    names = list(schema.names)
    blobs = [f.name for f in schema if is_blob(f)]
    for column in include_blobs:
        if column not in names:
            raise ValueError(f"include_blobs: table {name!r} has no column {column!r}. Columns: {names}")
        if column not in blobs:
            raise ValueError(
                f"include_blobs: column {column!r} of table {name!r} is not a blob column "
                f"(blob columns: {blobs}); it loads without being named"
            )
    for column in select or []:
        if column not in names:
            raise ValueError(f"select_columns: table {name!r} has no column {column!r}. Columns: {names}")
    if cursor is not None and cursor not in names:
        raise ValueError(f"incremental cursor_path {cursor!r}: table {name!r} has no such column. Columns: {names}")
    wanted = list(select) if select else names
    # A blob loads only when include_blobs names it; select_columns never brings one in.
    read_blobs = [b for b in blobs if b in include_blobs]
    keep = [c for c in names if (c in wanted and c not in blobs) or c in read_blobs]
    left_out = [b for b in blobs if b not in read_blobs]
    return keep, read_blobs, left_out


def read_table(
    cfg: LanceConfig, name: str, tally: Tally, *, select: Optional[Sequence[str]] = None,
    include_blobs: Sequence[str] = (), cursor: Any = None,
) -> Iterator[Any]:
    """Arrow record batches of one table, from the one version opened for this run."""
    import pyarrow as pa

    dataset = open_dataset(cfg, name)
    tally.versions[name] = int(dataset.version)
    tally.rows.setdefault(name, 0)
    column = getattr(cursor, "cursor_path", None) if cursor is not None else None
    if column is not None and "." in str(column):
        raise ValueError(
            f"incremental cursor_path {column!r} of table {name!r} is a nested path; a lance "
            "source pushes a top-level column into the scan"
        )
    columns, blob_columns, left_out = plan_columns(name, dataset.schema, select, include_blobs, column)
    if left_out:
        logger.info("lance table %r: blob columns left out of this load: %s", name, left_out)
    filter_ = None
    if cursor is not None and column is not None:
        filter_ = cursor_filter(column, dataset.schema.field(column).type, cursor)
    size = cfg.batch_size or (BLOB_BATCH_SIZE if blob_columns else DEFAULT_BATCH_SIZE)
    scan_columns = [c for c in columns if c not in blob_columns]
    if not scan_columns and not blob_columns:
        raise ValueError(f"table {name!r}: no columns are left to read after select_columns and blobs")
    scanner = dataset.scanner(
        columns=scan_columns or None, filter=filter_, batch_size=size, with_row_id=bool(blob_columns),
    )
    if filter_ is not None:
        use = cursor_index_use(scanner)
        tally.cursor_index[name] = use
        if use == "used":
            logger.info("lance table %r: cursor filter on %r used the scalar index", name, column)
        elif use == "not used":
            logger.info(
                "lance table %r: cursor filter on %r did not use a scalar index; every fragment's %r is "
                "scanned. Add it to the upstream's maintenance.index_columns and run maintenance.",
                name, column, column,
            )
        else:
            logger.info("lance table %r: could not tell whether the cursor filter on %r used a scalar index", name, column)
    for batch in _scan_batches(scanner):
        tally.rows[name] += batch.num_rows
        if not batch.num_rows:
            continue
        if not blob_columns:
            yield batch
            continue
        ids = batch.column(_ROW_ID).to_pylist()
        arrays: Dict[str, Any] = {c: batch.column(c) for c in scan_columns}
        for blob in blob_columns:
            files = dataset.take_blobs(blob, ids=ids)
            arrays[blob] = pa.array(
                [None if f is None else f.read() for f in files], type=pa.large_binary()
            )
        yield pa.RecordBatch.from_arrays([arrays[c] for c in columns], names=columns)


def _hint_for(hints: Mapping[str, Any], table: str) -> Dict[str, Any]:
    found = hints.get(table)
    if found is None:
        found = hints.get(table.lower())
    return dict(found or {})


def _by_table(mapping: Mapping[str, Any], table: str) -> Any:
    found = mapping.get(table)
    return found if found is not None else mapping.get(table.lower())


def _incremental_of(hint: Mapping[str, Any]) -> Optional[Any]:
    inc = hint.get("incremental")
    if inc is None:
        return None
    if isinstance(inc, Mapping):
        return dlt.sources.incremental(**inc)
    return inc.copy()


def build_lance_source(base: Dict[str, Any], config: Any, tally: Optional[Tally] = None):
    """The dlt source of one ``(database, schema)`` unit; ``tally`` collects what the run reads."""
    cfg = parse_config(base["source_config"])
    tally = tally if tally is not None else Tally()
    select_columns = dict(getattr(config, "select_columns", None) or {})
    blobs = dict(getattr(config, "include_blobs", None) or {})
    hints = dict(getattr(config, "hints", None) or {})
    disposition = (getattr(config, "pipeline_kwargs", None) or {}).get("write_disposition")

    def table_resource(table: str):
        select = _by_table(select_columns, table)
        included = list(_by_table(blobs, table) or [])
        inc = _incremental_of(_hint_for(hints, table))
        if inc is not None:
            def rows(cursor=inc):
                yield from read_table(cfg, table, tally, select=select, include_blobs=included, cursor=cursor)
        else:
            def rows():
                yield from read_table(cfg, table, tally, select=select, include_blobs=included)
        return dlt.resource(rows, name=table)

    @dlt.source(name=f"lance_{base['creds'].schema}")
    def lance_source():
        for table in base["tables"]:
            yield table_resource(table)

    source = lance_source()
    for table in base["tables"]:
        resource = source.resources[table]
        hint = _hint_for(hints, table)
        if disposition:
            resource.apply_hints(write_disposition=disposition)
        resource.apply_hints(**{k: v for k, v in hint.items() if k != "incremental"})
        has_pk = bool(hint.get("primary_key"))
        has_inc = hint.get("incremental") is not None
        disp = hint.get("write_disposition") or disposition or "append"
        if not has_pk and not has_inc and disp == "append":
            resource.apply_hints(write_disposition="replace")
    # The destination's naming rule, the same one every source kind applies. The resource
    # keeps the dataset's name, so hints, cursors and dlt state stay keyed by it.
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


def keys_by_dataset(
    base: Mapping[str, Any], source: Any, config: Any, selected: Sequence[AssetKey]
) -> Dict[AssetKey, str]:
    """Map each selected asset key back to the dataset whose table it is.

    The key ends with what the translator builds from the WRITTEN table name
    (``destination_asset_key`` over ``written_table_name``), which differs from the
    dataset's name wherever the destination's naming rule renames it (snowflake) or
    folds the dataset into the last segment (clickhouse). Matching on the dataset name
    would leave those tables without their ``lance/*`` metadata.
    """
    from dag_tools.asset_wrappers.dlt_assets_factory import destination_asset_key, written_table_name

    dest = base.get("dest") or {}
    override = (getattr(config, "pipeline_kwargs", None) or {}).get("table_name")
    out: Dict[AssetKey, str] = {}
    for table in base["tables"]:
        written = written_table_name(source.resources[table].table_name, override)
        tail = destination_asset_key(
            str(dest.get("database") or ""), str(dest.get("schema") or ""), dest.get("driver"), written,
        )[1:]
        for key in selected:
            if list(key.path[-len(tail):]) == tail:
                out[key] = table
    return out


def refuse_a_moved_cursor(pipeline: Any, source: Any, tables: Sequence[str], pipeline_name: str) -> None:
    """Fail the run when a table's cursor was advanced while it was written under another name.

    dlt keys a cursor by RESOURCE, not by table. When only the destination table name
    changes (a naming-rule change, a ``table_name``), the cursor carries over and the new
    table receives only rows after it: history is missed, silently. dlt's stored schema
    still lists the old table under the resource, which is what this reads. The schema
    and state are synced from the destination first, so a fresh working directory sees
    them too.
    """
    pipeline.sync_destination()
    if source.name not in pipeline.schemas:
        return
    schema = pipeline.schemas[source.name]
    state = ((pipeline.state.get("sources") or {}).get(source.name) or {}).get("resources") or {}
    for table in tables:
        cursors = {
            column: entry.get("last_value")
            for column, entry in ((state.get(table) or {}).get("incremental") or {}).items()
            if isinstance(entry, Mapping) and entry.get("last_value") is not None
        }
        if not cursors:
            continue
        # The name dlt writes and stores: normalize_tables_path keeps the ``__`` of the
        # destination rule (``<database>__<schema>__<table>``); normalize_table_identifier
        # collapses it to ``_`` and would call every prefixed table moved.
        target = schema.naming.normalize_tables_path(source.resources[table].table_name)
        moved = sorted(
            name for name, entry in schema.tables.items()
            if entry.get("resource") == table and not entry.get("parent") and name != target
        )
        if moved:
            raise ValueError(
                f"pipeline {pipeline_name!r}: dataset {table!r} now loads into {target!r}, but dlt "
                f"loaded it into {moved} and its cursor {cursors} would carry over, so {target!r} "
                f"would receive only rows after it and miss the history. Reload it from scratch "
                f"once: launch one run with the tag {REFRESH_TAG}={REFRESH_MODE} (drops {moved} and "
                f"any {target!r}, resets the cursor and loads every row)."
            )


def refresh_requested(context: Any) -> bool:
    """Whether this run carries :data:`REFRESH_TAG`; any value other than :data:`REFRESH_MODE` is refused."""
    run = getattr(context, "run", None)
    tags = dict(getattr(run, "tags", None) or {})
    value = tags.get(REFRESH_TAG)
    if value is None:
        return False
    if value != REFRESH_MODE:
        raise ValueError(f"run tag {REFRESH_TAG}={value!r}: the only value is {REFRESH_MODE!r}")
    return True


# --------------------------------------------------------------------------- the kind


def _names_and_keys(sources: Sequence[Any]) -> List[Tuple[str, Optional[AssetKey]]]:
    out: List[Tuple[str, Optional[AssetKey]]] = []
    for entry in sources:
        if isinstance(entry, AssetKey):
            out.append((str(entry.path[-1]), entry))
        elif isinstance(entry, str):
            out.append((entry, None))
        else:
            raise ValueError(f"a lance source reads dataset names or asset keys, got {entry!r}")
    return out


class LanceKind(SourceKind):
    eager_automation = False
    sql_refusal_label = "lance"
    accepts_include_blobs = True

    def validate(self, source_config: Dict[str, Any]) -> None:
        _lance()
        parse_config(source_config)

    def validate_group(self, group_config: Any) -> None:
        if getattr(group_config, "table_prefix", None):
            raise ValueError(
                f"pipeline {group_config.name!r}: table_prefix does not apply to a lance source, which "
                "names each table from its dataset; an ignored field is a trap. Remove it."
            )
        if getattr(group_config, "ingest_runs", False):
            raise ValueError(
                f"pipeline {group_config.name!r}: ingest_runs does not apply to a lance source. Remove it."
            )
        hints = getattr(group_config, "hints", None) or {}
        selected = getattr(group_config, "select_columns", None) or {}
        for table, hint in hints.items():
            inc = (hint or {}).get("incremental")
            cursor = inc.get("cursor_path") if isinstance(inc, Mapping) else getattr(inc, "cursor_path", None)
            columns = _by_table(selected, table)
            if cursor and columns and cursor not in columns:
                raise ValueError(
                    f"pipeline {group_config.name!r}: select_columns.{table} leaves out the cursor "
                    f"column {cursor!r} of hints.{table}.incremental; dlt reads the cursor from the rows"
                )
        for table in getattr(group_config, "include_blobs", None) or {}:
            if not (getattr(group_config, "include_blobs")[table]):
                raise ValueError(f"pipeline {group_config.name!r}: include_blobs.{table} names no column")

    def localize(self, source_config: Dict[str, Any], component_dir: Any) -> Dict[str, Any]:
        uri = (source_config or {}).get("uri")
        if not isinstance(uri, str) or component_dir is None or not uri.strip():
            return source_config
        from dag_tools.components.document_tables.component import _resolve_local

        resolved = _resolve_local(uri.strip(), str(component_dir))
        return source_config if resolved == uri else {**source_config, "uri": resolved}

    def prepare_units(
        self, sources, source_config, dest_config, config, staging=None,
        staging_config=None, destination_override=None,
    ):
        from dag_tools.asset_wrappers import dlt_assets_parsing as parsing

        self.validate(source_config)
        self.validate_group(config)
        source_config = parsing.update_from_env(source_config, True)
        dest_config = parsing.update_from_env(dest_config, True)
        staging_config = parsing.update_from_env(staging_config, True) or {}
        cfg = parse_config(source_config)
        entries = _names_and_keys(sources)
        if not entries:
            raise ValueError(
                f"pipeline {config.name!r}: a lance source needs `sources` (dataset names), or "
                "`source_keys`, or `source_config.upstream`"
            )
        self._check_blobs_early(cfg, config, entries)

        mapping: Dict[str, Any] = {}
        specs: List[Any] = []
        for table, key in entries:
            if key is None:
                database, schema = cfg.database or DEFAULT_DATABASE, cfg.schema or DEFAULT_SCHEMA
                key = AssetKey([database, schema, table])
                specs.append(AssetSpec(key=key, kinds={KIND_NAME}))
            elif len(key.path) >= 3:
                database = cfg.database or key.path[-3].lower()
                schema = cfg.schema or key.path[-2].lower()
            else:
                if cfg.database is None and cfg.origin.startswith(UPSTREAM_ORIGIN):
                    raise ValueError(
                        f"pipeline {config.name!r}: its upstream ({cfg.origin}) wrote {key.to_user_string()!r}, "
                        "a key with no database segment, so its destination tables would be named "
                        f"after the placeholder database {DEFAULT_DATABASE!r}. Either lengthen that "
                        "component's asset_key_prefix so its last two parts are the database and "
                        "the schema (e.g. [<database>, <schema>]), or set source_config.database."
                    )
                database = cfg.database or DEFAULT_DATABASE
                schema = cfg.schema or key.path[-2].lower()
            base = mapping.setdefault(database, {}).setdefault(schema, {
                "source": {}, "tables": [],
                "creds": SimpleNamespace(drivername=KIND_NAME, database=database, schema=schema),
                "source_config": source_config,
            })
            if table in base["source"]:
                raise ValueError(f"pipeline {config.name!r}: dataset {table!r} is named twice")
            base["source"][table] = list(key.path)
            base["tables"].append(table)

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
            # What the naming rule and the per-table bookkeeping need at run time.
            unit["base"]["dest"] = {
                "driver": unit["dest_driver"],
                "database": unit["dest_database"],
                "schema": unit["dest_schema"],
            }
        return specs, units

    @staticmethod
    def _check_blobs_early(cfg: LanceConfig, config: Any, entries: Sequence[Tuple[str, Optional[AssetKey]]]) -> None:
        """``include_blobs`` naming a column the dataset lacks, caught at load where the dataset can be read cheaply."""
        wanted = getattr(config, "include_blobs", None) or {}
        if not wanted or "://" in cfg.uri:
            return
        import os

        for table, _key in entries:
            columns = _by_table(wanted, table)
            path = dataset_path(cfg, table)
            if not columns or not os.path.isdir(path):
                continue
            plan_columns(table, open_dataset(cfg, table).schema, None, columns, None)

    def build_source(self, base, database, schema, query_callback, config, dest_driver, defer_table_reflect=True):
        return build_lance_source(base, config)

    def local_run_kwargs(
        self, *, pipeline: Any, source: Any, tables: List[str], config: Any, refresh: bool
    ) -> Dict[str, Any]:
        """The run tag's two branches, for ``dagtools dlt run`` (``refresh`` is ``--refresh``)."""
        if refresh:
            logger.info(
                "pipeline %r: --refresh: dropping and reloading %s from scratch",
                config.name, sorted(tables),
            )
            return {"refresh": REFRESH_MODE}
        refuse_a_moved_cursor(pipeline, source, sorted(tables), config.name)
        return {}

    def execute(self, context, dlt_resource, *, base, pipeline, config, run_kwargs):
        tally = Tally()
        source = build_lance_source(base, config, tally)
        selected = list(getattr(context, "selected_asset_keys", None) or [])
        by_key = keys_by_dataset(base, source, config, selected)
        if refresh_requested(context):
            logger.info(
                "pipeline %r: run tag %s=%s: dropping and reloading %s from scratch",
                config.name, REFRESH_TAG, REFRESH_MODE, sorted(set(by_key.values())),
            )
            run_kwargs = {**run_kwargs, "refresh": REFRESH_MODE}
        else:
            refuse_a_moved_cursor(pipeline, source, sorted(set(by_key.values())), config.name)
        events = dlt_resource.run(context=context, dlt_source=source, dlt_pipeline=pipeline, **run_kwargs)

        def metadata() -> Dict[AssetKey, Dict[str, Any]]:
            return {
                key: {
                    "lance/version": tally.versions.get(table),
                    "lance/rows_read": tally.rows.get(table, 0),
                    **(
                        {"lance/cursor_index": tally.cursor_index[table]}
                        if table in tally.cursor_index else {}
                    ),
                }
                for key, table in by_key.items()
            }

        for event in events:
            key = getattr(event, "asset_key", None)
            extra = metadata().get(key) if isinstance(event, MaterializeResult) else None
            if extra is not None:
                yield MaterializeResult(asset_key=key, metadata={**(event.metadata or {}), **extra})
            else:
                yield event


register_source_kind(KIND_NAME, LanceKind())
