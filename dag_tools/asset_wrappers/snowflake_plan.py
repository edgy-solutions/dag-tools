"""Planning for a bulk read of a warehouse table: types, one Arrow schema, SQL.

No Dagster, database or network. The module turns the column description a
DB-API cursor returns for a query into one planned Arrow schema plus dlt column
hints, casts batches to that schema, builds the window and unload SQL (text and
bind parameters only) and checks an unloaded file's footer against the plan.
Every read path produces exactly the planned schema.

Arrow choices (each maps back to the same dlt type through dlt's own
arrow-to-dlt mapping, which the tests prove):

* whole numbers of up to 18 digits: the smallest int width holding them, and
  the dlt ``bigint`` precision is that width in bits; wider whole numbers are a
  ``decimal`` with scale 0, because 19 digits can overflow a 64-bit integer;
* decimals: ``decimal128(p, s)``, ``decimal256`` when ``p`` is above 38;
* timestamps and times: microsecond precision (dlt precision 6);
* semi-structured values (dlt ``json``): ``string`` holding JSON text, which
  dlt accepts as ``json`` through the column hint.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union

import pyarrow as pa

_TEXT_PRECISION = 6  # dlt precision (digits) for timestamps and times: microseconds

_SIMPLE: Dict[str, Tuple[str, "pa.DataType"]] = {
    "REAL": ("double", pa.float64()),
    "TEXT": ("text", pa.string()),
    "BINARY": ("binary", pa.binary()),
    "BOOLEAN": ("bool", pa.bool_()),
    "DATE": ("date", pa.date32()),
}
_JSON_TYPES = ("VARIANT", "OBJECT", "ARRAY")
_ALIASES = {"FLOAT": "REAL", "NUMBER": "FIXED", "VARCHAR": "TEXT", "STRING": "TEXT"}


class PlanError(ValueError):
    """A column, type or file that the plan cannot honour; the message names it."""


@dataclass(frozen=True)
class ColumnDescription:
    """One row of ``cursor.describe(sql)``; any object with these attributes works."""

    name: str
    type_code: Union[int, str]
    precision: Optional[int] = None
    scale: Optional[int] = None
    is_nullable: bool = True


@dataclass(frozen=True)
class PlannedColumn:
    source_name: str
    name: str  # normalized
    type_name: str  # Snowflake type name, e.g. FIXED
    arrow_type: pa.DataType
    hint: Dict[str, Any]  # dlt column hint, name and nullable included
    sql_type: str  # Snowflake type used by unload casts
    json: bool = False


def type_name_of(type_code: Union[int, str]) -> str:
    """The Snowflake type name for a connector type code (or a name, upper-cased)."""
    if isinstance(type_code, str):
        name = type_code.upper()
        return _ALIASES.get(name, name)
    try:
        from snowflake.connector.constants import FIELD_ID_TO_NAME
    except ImportError as exc:  # pragma: no cover - connector absent
        raise PlanError(
            f"type code {type_code!r} needs snowflake-connector to name it; pass the type name"
        ) from exc
    try:
        return FIELD_ID_TO_NAME[type_code]
    except KeyError:
        raise PlanError(f"unknown Snowflake type code {type_code!r}") from None


def _int_bits(precision: int) -> int:
    for digits, bits in ((2, 8), (4, 16), (9, 32), (18, 64)):
        if precision <= digits:
            return bits
    raise AssertionError(precision)


def _decimal_arrow(p: int, s: int) -> pa.DataType:
    if p > 76:
        raise PlanError(f"decimal precision {p} is above 76")
    return pa.decimal128(p, s) if p <= 38 else pa.decimal256(p, s)


def plan_column(desc: Any, naming: Any) -> PlannedColumn:
    """Plan one described column; ``naming`` is a dlt naming convention."""
    src = desc.name
    tname = type_name_of(desc.type_code)
    nullable = bool(getattr(desc, "is_nullable", True))
    hint: Dict[str, Any]
    is_json = False
    if tname == "FIXED":
        p = desc.precision if desc.precision is not None else 38
        s = desc.scale or 0
        if s > 0 or p > 18:
            arrow, hint = _decimal_arrow(p, s), {"data_type": "decimal", "precision": p, "scale": s}
        else:
            bits = _int_bits(p)
            arrow = getattr(pa, f"int{bits}")()
            hint = {"data_type": "bigint"}
            if bits != 64:  # 64 bits is dlt's default bigint, which it writes without a precision
                hint["precision"] = bits
        sql = f"NUMBER({p},{s})"
    elif tname in _SIMPLE:
        dtype, arrow = _SIMPLE[tname]
        hint = {"data_type": dtype}
        sql = {"REAL": "FLOAT", "TEXT": "VARCHAR"}.get(tname, tname)
    elif tname == "TIME":
        arrow = pa.time64("us")
        hint = {"data_type": "time", "precision": _TEXT_PRECISION}
        sql = "TIME(6)"
    elif tname in ("TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP_TZ"):
        tz = tname != "TIMESTAMP_NTZ"
        arrow = pa.timestamp("us", tz="UTC" if tz else None)
        hint = {"data_type": "timestamp", "precision": _TEXT_PRECISION, "timezone": tz}
        sql = f"{tname}(6)"
    elif tname in _JSON_TYPES:
        arrow, hint, sql, is_json = pa.string(), {"data_type": "json"}, "VARCHAR", True
    else:
        raise PlanError(f"column {src!r} has type {tname}, which is not supported")
    name = naming.normalize_identifier(src)
    hint = {"name": name, "nullable": nullable, **hint}
    return PlannedColumn(src, name, tname, arrow, hint, sql, is_json)


def plan_columns(descriptions: Sequence[Any], naming: Any) -> List[PlannedColumn]:
    """Plan every described column; two columns that normalize alike are refused."""
    cols = [plan_column(d, naming) for d in descriptions]
    seen: Dict[str, str] = {}
    for c in cols:
        if c.name in seen:
            raise PlanError(
                f"columns {seen[c.name]!r} and {c.source_name!r} both normalize to {c.name!r}"
            )
        seen[c.name] = c.source_name
    return cols


def planned_schema(columns: Sequence[PlannedColumn]) -> pa.Schema:
    return pa.schema([pa.field(c.name, c.arrow_type, nullable=c.hint["nullable"]) for c in columns])


def dlt_columns(columns: Sequence[PlannedColumn]) -> Dict[str, Dict[str, Any]]:
    """The dlt column hints (``TTableSchemaColumns`` shape), in column order."""
    return {c.name: dict(c.hint) for c in columns}


def cast_to_plan(data: Union[pa.RecordBatch, pa.Table], schema: pa.Schema) -> Any:
    """``data`` with exactly ``schema``: columns found by name, then cast with ``safe=True``.

    A column missing, an extra column, a null in a column planned not null, or a
    cast that would lose data raises naming the column. A batch returns a batch.
    """
    have = set(data.schema.names)
    for name in schema.names:
        if name not in have:
            raise PlanError(f"column {name!r} is missing from the data")
    extra = [n for n in data.schema.names if n not in set(schema.names)]
    if extra:
        raise PlanError(f"column {extra[0]!r} is not in the planned schema")
    arrays = []
    for field in schema:
        col = data.column(field.name)
        try:
            col = col.cast(field.type, safe=True)
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError) as exc:
            raise PlanError(
                f"column {field.name!r} cannot be cast from {data.schema.field(field.name).type} "
                f"to {field.type} without losing data: {exc}"
            ) from exc
        if not field.nullable and col.null_count:
            raise PlanError(f"column {field.name!r} is planned not null but holds nulls")
        arrays.append(col)
    if isinstance(data, pa.RecordBatch):
        return pa.RecordBatch.from_arrays(arrays, schema=schema)
    return pa.Table.from_arrays(
        [a if isinstance(a, pa.ChunkedArray) else pa.chunked_array([a]) for a in arrays],
        schema=schema,
    )


def check_footer(actual: pa.Schema, expected: pa.Schema) -> None:
    """Raise naming the first difference (position, name or type) between two schemas."""
    for i in range(max(len(actual), len(expected))):
        if i >= len(actual):
            raise PlanError(f"file ends at column {i}; expected {expected.field(i).name!r}")
        if i >= len(expected):
            raise PlanError(f"column {i} {actual.field(i).name!r} is not in the plan")
        a, e = actual.field(i), expected.field(i)
        if a.name != e.name:
            raise PlanError(f"column {i} is named {a.name!r}; expected {e.name!r}")
        if a.type != e.type:
            raise PlanError(f"column {e.name!r} (position {i}) has type {a.type}; expected {e.type}")


# ---------------------------------------------------------------- SQL


def quote_ident(name: str) -> str:
    """Snowflake-style quoting: double quotes, an embedded quote doubled."""
    return '"' + name.replace('"', '""') + '"'


def _table(database: str, schema: str, table: str) -> str:
    return ".".join(quote_ident(p) for p in (database, schema, table))


@dataclass(frozen=True)
class Window:
    """Half-open ``[lo, hi)``; ``hi`` None is open-ended."""

    lo: Any
    hi: Any = None


def _predicate(cursor: Optional[str], window: Optional[Window]) -> Tuple[str, Dict[str, Any]]:
    if cursor is None or window is None:
        return "", {}
    c = quote_ident(cursor)
    sql = f" WHERE {c} >= %(lo)s"
    params: Dict[str, Any] = {"lo": window.lo}
    if window.hi is not None:
        sql += f" AND {c} < %(hi)s"
        params["hi"] = window.hi
    return sql, params


def window_sql(
    database: str,
    schema: str,
    table: str,
    columns: Sequence[PlannedColumn],
    cursor: Optional[str],
    window: Optional[Window],
) -> Tuple[str, Dict[str, Any]]:
    """``(sql, params)`` reading one window; ``cursor`` is the SOURCE column name."""
    cols = ", ".join(quote_ident(c.source_name) for c in columns)
    where, params = _predicate(cursor, window)
    return f"SELECT {cols} FROM {_table(database, schema, table)}{where}", params


_STAGE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*(\.[A-Za-z_][A-Za-z0-9_$]*){0,2}$")


def _stage(stage: str) -> str:
    if not _STAGE.match(stage):
        raise PlanError(f"stage name {stage!r} is not a plain (optionally dotted) identifier")
    return stage


def create_stage_sql(stage: str) -> str:
    return f"CREATE TEMPORARY STAGE {_stage(stage)}"


def drop_stage_sql(stage: str) -> str:
    return f"DROP STAGE IF EXISTS {_stage(stage)}"


def hint_sql_type(hint: Mapping[str, Any]) -> str:
    """The Snowflake type for a stored dlt column hint (for a typed NULL)."""
    dt = hint.get("data_type")
    if dt == "bigint":
        digits = {8: 3, 16: 5, 32: 10}.get(hint.get("precision") or 64, 19)
        return f"NUMBER({digits},0)"
    if dt == "decimal":
        return f"NUMBER({hint.get('precision') or 38},{hint.get('scale') or 0})"
    if dt == "timestamp":
        return "TIMESTAMP_NTZ(6)" if hint.get("timezone") is False else "TIMESTAMP_TZ(6)"
    simple = {"double": "FLOAT", "text": "VARCHAR", "binary": "BINARY", "bool": "BOOLEAN",
              "date": "DATE", "time": "TIME(6)", "json": "VARCHAR"}
    if dt in simple:
        return simple[dt]
    raise PlanError(f"column {hint.get('name')!r} has dlt type {dt!r}, which has no Snowflake type")


def unload_sql(
    stage: str,
    database: str,
    schema: str,
    table: str,
    columns: Sequence[PlannedColumn],
    cursor: Optional[str],
    window: Optional[Window],
    order: Sequence[str] = (),
    stored: Optional[Mapping[str, Mapping[str, Any]]] = None,
) -> Tuple[str, Dict[str, Any]]:
    """``COPY INTO @stage`` text and binds; columns follow ``order``, new ones at the end.

    A name in ``order`` the source no longer has is ``CAST(NULL AS <type>)``,
    typed from ``stored`` (dlt column hints); without one it is refused.
    """
    by_name = {c.name: c for c in columns}
    names = list(order) + [c.name for c in columns if c.name not in set(order)]
    items = []
    for n in names:
        c = by_name.get(n)
        if c is None:
            if not stored or n not in stored:
                raise PlanError(f"column {n!r} is gone from the source and has no stored type")
            items.append(f"CAST(NULL AS {hint_sql_type(stored[n])}) AS {quote_ident(n)}")
        elif c.json:
            items.append(f"TO_JSON({quote_ident(c.source_name)}) AS {quote_ident(n)}")
        else:
            items.append(f"CAST({quote_ident(c.source_name)} AS {c.sql_type}) AS {quote_ident(n)}")
    where, params = _predicate(cursor, window)
    sql = (
        f"COPY INTO @{_stage(stage)} FROM (SELECT {', '.join(items)} "
        f"FROM {_table(database, schema, table)}{where}) "
        "FILE_FORMAT = (TYPE = PARQUET) HEADER = TRUE"
    )
    return sql, params
