"""Structured row filters for the dlt SQL source: the extraction side.

NOT the gateway's ``row_filters``. ``central_gateway`` and ``cortex_data``
carry a ticket field of the same name: a broker's per-read authorization
answer, a free-text SQL expression applied with ``pl.sql_expr``. This one
is a pipeline's extraction config, written by an operator in YAML, and it
is structured data -- never a string this library interpolates. The two are
not unified, do not import each other, and this one must not be widened to
accept an expression string.

Grammar: the six operators ``=``, ``!=``, ``in``, ``not_in``, ``is_null``,
``not_null``; the four comparisons ``<``, ``<=``, ``>``, ``>=`` (``value``);
and ``between`` (``values: [low, high]``, inclusive). The comparison
literals are an integer or an ISO-8601 date / datetime string, bound here as
``date`` / ``datetime`` objects parsed at load; plain text ordering is refused
because SQL orders text by collation and Python by code point. ``!=`` and
``not_in`` carry an explicit ``IS NOT NULL`` guard so the predicate reads the
same here as in a mapping's ``where``. No functions and no ``or``.

One value exists here and not in a mapping: the relative date
``{relative: today | now, days: N}`` (``days`` optional, default 0), allowed
as the ``value`` of a comparison or as both items of ``between``. It is
rendered on the DATABASE from the server's clock and time zone, never
computed on the worker: ``RelativeDate`` below, with ``days`` a bound
parameter. A dialect it does not know is refused when the query is compiled.

Values are bound: the expression is built from ``table.c.<name>``, so
SQLAlchemy emits bind parameters and nothing formats a literal into SQL
text. The identifier is resolved by lookup on the reflected table.

An unknown column fails the RUN, not the load. Reflection needs a live
connection, and a code location must not fail to load because a warehouse
is down. Do not "improve" this into a load-time check, and no YAML key
declares a table's full column set (``hints`` are partial overrides,
``select_columns`` lists only retained columns). It must still never be
silent: a filter matching no column would read as a correct extraction of an
empty table. The check runs for EVERY filtered table on the first adapter
call of a run, before any rows move, and again per table; a column is always
``table.c[name]``, never text joined into SQL.

One grammar, one validator. The operator set, the shape rules (which of
``value`` / ``values`` an operator takes) and the literal rules live in
``dag_tools.contract_mapping.mapping.validate_where``, which a contract
mapping's ``where`` calls too. This module calls it and keeps only what is
its own: the renderer, which BINDS values as query parameters where a
mapping inlines them. The dependency runs one way, ``asset_wrappers`` ->
``contract_mapping``, which stays a pure engine.

The grammar is shared with no exceptions: floats, mixed-type lists, nulls
and booleans are refused here exactly as in a mapping, because binding a
value changes neither the float-equality hazard nor the text-versus-integer
coercion question the warehouse would answer.
"""
import importlib
import inspect
import threading
from datetime import date, datetime
from typing import Any, Callable, Dict, List, Literal, Optional

import sqlalchemy as sa
from pydantic import BaseModel, ConfigDict, model_validator
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql.elements import ColumnElement
from sqlalchemy.sql.visitors import InternalTraversal

from dag_tools.contract_mapping.mapping import (
    WHERE_OPS,
    ordering_literal_kind,
    validate_where,
)
from dag_tools.utils.isotime import parse_iso_datetime

OPS = WHERE_OPS
Op = Literal[WHERE_OPS]  # type: ignore[valid-type]  # derived from one place
_ORDER_OPS = ("<", "<=", ">", ">=")
RELATIVE_DIALECTS = (
    "postgresql", "mssql", "snowflake", "clickhouse", "oracle", "ibm_db_sa", "db2",
)


class RelativeDate(ColumnElement):
    """``today`` or ``now`` plus ``days``, evaluated by the database.

    ``days`` is a bound parameter in the compiled SQL, never formatted into
    the text. Each supported dialect has its own ``@compiles`` below; the
    default one refuses, so nothing is guessed for a dialect not listed.
    """

    inherit_cache = True
    _traverse_internals = [
        ("kind", InternalTraversal.dp_string),
        ("days", InternalTraversal.dp_clauseelement),
    ]

    def __init__(self, kind: str, days: int = 0) -> None:
        self.kind = kind
        self.days = sa.bindparam("days", days, type_=sa.Integer, unique=True)
        self.type = sa.Date() if kind == "today" else sa.DateTime()


@compiles(RelativeDate)
def _relative_unsupported(element: RelativeDate, compiler: Any, **kw: Any) -> str:
    raise sa.exc.CompileError(
        f"a relative date is not supported on the {compiler.dialect.name!r} "
        f"dialect; supported: {', '.join(RELATIVE_DIALECTS)}. Nothing is "
        "guessed for another dialect: use query_callback"
    )


@compiles(RelativeDate, "postgresql")
def _relative_postgresql(element: RelativeDate, compiler: Any, **kw: Any) -> str:
    # CAST so a server-side-bound parameter is not an unknown-typed operand.
    days = f"CAST({compiler.process(element.days, **kw)} AS INTEGER)"
    if element.kind == "today":
        return f"CURRENT_DATE + {days}"
    return f"CURRENT_TIMESTAMP + {days} * INTERVAL '1 day'"


@compiles(RelativeDate, "mssql")
def _relative_mssql(element: RelativeDate, compiler: Any, **kw: Any) -> str:
    days = compiler.process(element.days, **kw)
    base = "CAST(GETDATE() AS DATE)" if element.kind == "today" else "GETDATE()"
    return f"DATEADD(day, {days}, {base})"


@compiles(RelativeDate, "snowflake")
def _relative_snowflake(element: RelativeDate, compiler: Any, **kw: Any) -> str:
    days = compiler.process(element.days, **kw)
    base = "CURRENT_DATE()" if element.kind == "today" else "CURRENT_TIMESTAMP()"
    return f"DATEADD(day, {days}, {base})"


@compiles(RelativeDate, "clickhouse")
def _relative_clickhouse(element: RelativeDate, compiler: Any, **kw: Any) -> str:
    days = compiler.process(element.days, **kw)
    base = "today()" if element.kind == "today" else "now()"
    return f"addDays({base}, {days})"


@compiles(RelativeDate, "oracle")
def _relative_oracle(element: RelativeDate, compiler: Any, **kw: Any) -> str:
    days = compiler.process(element.days, **kw)
    base = "TRUNC(SYSDATE)" if element.kind == "today" else "SYSDATE"
    return f"{base} + {days}"


def _relative_db2(element: RelativeDate, compiler: Any, **kw: Any) -> str:
    # A labelled duration, not ADD_DAYS: ADD_DAYS exists only on newer DB2
    # releases and differs by platform, while `<date> + (n) DAYS` works on
    # DB2 for LUW, z/OS and i across versions. The CAST is parenthesised
    # because a labelled duration takes a parenthesised expression, a
    # constant, a column or a function before DAYS, and a bare cast
    # specification is none of those.
    days = f"(CAST({compiler.process(element.days, **kw)} AS INTEGER))"
    base = "CURRENT DATE" if element.kind == "today" else "CURRENT TIMESTAMP"
    return f"{base} + {days} DAYS"


# DB2 under either name SQLAlchemy's dialect may report; ibm_db_sa is not a
# dependency, the rule is simply registered under both names.
compiles(RelativeDate, "ibm_db_sa")(_relative_db2)
compiles(RelativeDate, "db2")(_relative_db2)


class RowFilter(BaseModel):
    model_config = ConfigDict(extra="forbid")

    column: str
    op: Op
    value: Optional[Any] = None
    values: Optional[List[Any]] = None

    @model_validator(mode="after")
    def _shape(self) -> "RowFilter":
        # Only the keys the author wrote: a present `value: null` is a
        # refusal on `=` and on `is_null`, an absent one is not.
        written = {k: getattr(self, k) for k in self.model_fields_set}
        validate_where(
            {**written, "column": self.column, "op": self.op}, allow_relative=True
        )
        # Parse the ISO literals once, at load: they are bound as date /
        # datetime objects, not text. A relative dict stays as written.
        if self.op in _ORDER_OPS:
            self.value = _bound(self.value)
        elif self.op == "between":
            self.values = [_bound(v) for v in self.values or []]
        return self


def _bound(value: Any) -> Any:
    if isinstance(value, str):
        kind = ordering_literal_kind(value, "an ordering literal")
        return date.fromisoformat(value) if kind == "date" else parse_iso_datetime(value)
    return value


def _operand(value: Any) -> Any:
    if isinstance(value, dict):
        return RelativeDate(value["relative"], value.get("days", 0))
    return value


def parse_row_filters(
    pipeline: str, raw: Dict[str, Any], sources: List[str]
) -> Dict[str, List[RowFilter]]:
    """Validate the YAML block; fails the load on a malformed one."""
    unknown = sorted(set(raw) - set(sources))
    if unknown:
        raise ValueError(
            f"pipeline '{pipeline}': row_filters names tables that are not in "
            f"sources: {unknown}. Either add them to sources or drop the "
            f"filter -- a silently-unused filter reads as applied when it is "
            f"not. Sources: {sorted(sources)}"
        )
    out: Dict[str, List[RowFilter]] = {}
    for table, entries in raw.items():
        if not isinstance(entries, list) or not entries:
            raise ValueError(
                f"pipeline '{pipeline}': row_filters for '{table}' must be a "
                f"non-empty list of filters"
            )
        out[table] = [RowFilter.model_validate(e) for e in entries]
    return out


def predicate(column: Any, flt: RowFilter) -> Any:
    op = flt.op
    if op == "=":
        return column == flt.value
    if op == "!=":
        return sa.and_(column.isnot(None), column != flt.value)
    if op == "in":
        return column.in_(flt.values)
    if op == "not_in":
        return sa.and_(column.isnot(None), column.notin_(flt.values))
    if op == "is_null":
        return column.is_(None)
    if op == "<":
        return column < _operand(flt.value)
    if op == "<=":
        return column <= _operand(flt.value)
    if op == ">":
        return column > _operand(flt.value)
    if op == ">=":
        return column >= _operand(flt.value)
    if op == "between":
        low, high = (_operand(v) for v in flt.values or [])
        return column.between(low, high)
    return column.isnot(None)


def build_query_callback(
    pipeline: str, filters: Dict[str, List[RowFilter]]
) -> Optional[Callable]:
    """Return dlt's ``query_adapter_callback``, or ``None`` with no filters.

    Takes FOUR parameters on purpose. dlt's sql_database helper calls the
    adapter with ``(query, table, incremental, engine)`` first and falls back
    to ``(query, table)`` only by catching ``TypeError`` and asking whether
    the call itself was wrong. A two-parameter callback sends every table
    through a raised-and-caught ``TypeError``, and puts this code inside a
    ``try`` that inspects ``TypeError`` -- so a genuine ``TypeError`` from the
    filter logic would be one heuristic away from being swallowed and retried
    with a different arity. Four parameters never enter that path.
    """
    if not filters:
        return None

    # The callback is built once at load and reused by every run, and dlt
    # gives the adapter no run boundary. A table name arriving a second time
    # is one: dlt calls the adapter once per table per run. That re-arms the
    # all-tables check, so a later run checks again.
    state: Dict[str, Any] = {"seen": set(), "checked": False}
    lock = threading.Lock()

    def check_all(engine: Any, schema: Optional[str]) -> None:
        # An early report only. Any reflection error (a missing table, a
        # permission error, an object type the inspector cannot read) skips
        # that table, or the whole check, and leaves the per-table check in
        # the adapter to run as it always did. Only "column not in table"
        # raises.
        try:
            inspector = sa.inspect(engine)
        except Exception:
            return
        for name, flts in filters.items():
            try:
                columns = [c["name"] for c in inspector.get_columns(name, schema=schema)]
            except Exception:
                continue
            for flt in flts:
                if flt.column not in columns:
                    raise ValueError(
                        f"pipeline '{pipeline}': row_filters for table "
                        f"'{name}' names column '{flt.column}', which the "
                        f"table does not have. Columns: {columns}"
                    )

    def query_adapter(query: Any, table: Any, incremental: Any, engine: Any) -> Any:
        with lock:
            if table.name in state["seen"]:
                state["seen"].clear()
                state["checked"] = False
            state["seen"].add(table.name)
            if not state["checked"] and engine is not None:
                state["checked"] = True
                try:
                    check_all(engine, table.schema)
                except BaseException:
                    state["checked"] = False
                    raise
        flts = filters.get(table.name)
        if not flts:
            return query
        for flt in flts:
            if flt.column not in table.c:
                raise ValueError(
                    f"pipeline '{pipeline}': row_filters for table "
                    f"'{table.name}' names column '{flt.column}', which the "
                    f"table does not have. Columns: "
                    f"{[c.name for c in table.c]}"
                )
            query = query.where(predicate(table.c[flt.column], flt))
        return query

    return query_adapter


def resolve_callback_reference(pipeline: str, reference: str) -> Callable:
    """Import ``"package.module:attribute"`` and return the callable.

    Resolved at LOAD, so a typo fails where the operator still has the YAML
    in front of them. Every refusal is a ``ValueError`` naming the pipeline
    and the reference.
    """
    where = f"pipeline '{pipeline}': query_callback {reference!r}"
    if not isinstance(reference, str) or reference.count(":") != 1:
        raise ValueError(
            f"{where} is not of the form 'package.module:attribute' "
            f"(exactly one colon)."
        )
    module_name, attribute = reference.split(":")
    if not module_name or not attribute:
        raise ValueError(
            f"{where} is not of the form 'package.module:attribute' "
            f"(both sides must be non-empty)."
        )
    try:
        module = importlib.import_module(module_name)
    except Exception as error:  # any import-time failure is a refusal
        raise ValueError(
            f"{where}: module {module_name!r} cannot be imported: "
            f"{type(error).__name__}: {error}"
        ) from error
    try:
        target = getattr(module, attribute)
    except AttributeError as error:
        raise ValueError(
            f"{where}: module {module_name!r} has no attribute {attribute!r}."
        ) from error
    if not callable(target):
        raise ValueError(f"{where}: {attribute!r} is not callable.")
    return target


def _callback_arity(pipeline: str, reference: str, fn: Callable) -> int:
    """4 when ``fn`` can take ``(query, table, incremental, engine)``, else 2.

    Decided by signature at load, never by catching ``TypeError``.
    """
    try:
        signature = inspect.signature(fn)
    except (TypeError, ValueError) as error:
        raise ValueError(
            f"pipeline '{pipeline}': query_callback {reference!r}: the "
            f"signature of the callable cannot be read ({error})."
        ) from error
    kinds = inspect.Parameter
    params = list(signature.parameters.values())
    required_keyword = [
        p for p in params if p.kind is kinds.KEYWORD_ONLY and p.default is kinds.empty
    ]
    if not required_keyword:
        if any(p.kind is kinds.VAR_POSITIONAL for p in params):
            return 4
        positional = [
            p for p in params
            if p.kind in (kinds.POSITIONAL_ONLY, kinds.POSITIONAL_OR_KEYWORD)
        ]
        required = [p for p in positional if p.default is kinds.empty]
        for arity in (4, 2):
            if len(positional) >= arity and len(required) <= arity:
                return arity
    raise ValueError(
        f"pipeline '{pipeline}': query_callback {reference!r} must accept "
        f"either (query, table) or (query, table, incremental, engine); its "
        f"signature is {signature}."
    )


def _compose(
    pipeline: str, reference: str, inner: Optional[Callable]
) -> Callable:
    """The dlt callback: ``inner`` (row filters) first, then the user function.

    Always FOUR parameters (see ``build_query_callback``); the user function
    is called with the 2 or 4 arguments decided here, at load.
    """
    fn = resolve_callback_reference(pipeline, reference)
    arity = _callback_arity(pipeline, reference, fn)

    def query_adapter(query: Any, table: Any, incremental: Any, engine: Any) -> Any:
        if inner is not None:
            query = inner(query, table, incremental, engine)
        if arity == 4:
            return fn(query, table, incremental, engine)
        return fn(query, table)

    return query_adapter


def callback_for(
    pipeline: str,
    raw: Optional[Dict[str, Any]],
    sources: List[str],
    builds_sql_query: bool,
    source_description: str,
    declared_sources: Optional[List[str]] = None,
    reference: Optional[str] = None,
    kind_label: Optional[str] = None,
    kind_note: Optional[str] = None,
) -> Optional[Callable]:
    """Parse a pipeline's ``row_filters`` and return its query callback.

    The one place both the component and the dev loader resolve filters, so
    the two paths cannot diverge. ``None`` means no filters. A pipeline that
    sets filters on a source that never builds a SQL query (a non-legacy
    source kind, or the filesystem driver) is refused: the filters would be
    ignored and the YAML would still read as filtered.

    ``declared_sources`` validates the table names when ``sources`` has been
    narrowed (``--tables``); a filter for a table outside the narrowing is
    then simply never applied.

    ``reference`` is a pipeline's ``query_callback``, ``"package.module:attr"``.
    It is resolved here, at load, and runs AFTER the row filters, receiving
    the filtered query. The returned callback always takes four parameters.

    ``kind_label`` names a source kind that has its own refusal wording (``lance``).
    """
    filters = parse_row_filters(pipeline, raw or {}, declared_sources or sources)
    if not filters and reference is None:
        return None
    if not builds_sql_query:
        field = "row_filters" if filters else "query_callback"
        if kind_label:
            reason = kind_note or "it builds no SQL query to filter"
            raise ValueError(
                f"pipeline '{pipeline}': {field} cannot apply to a {kind_label} source: "
                f"{reason}, so `pipelines.{pipeline}.{field}` "
                f"would be ignored. Remove it."
            )
        raise ValueError(
            f"pipeline '{pipeline}': {field} is set, but this source "
            f"({source_description}) does not build a SQL query to filter; "
            f"an ignored field is a trap. Remove it."
        )
    inner = build_query_callback(pipeline, filters)
    if reference is None:
        return inner
    return _compose(pipeline, reference, inner)
