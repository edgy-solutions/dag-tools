"""Callbacks the query_callback reference tests import by reference."""
from typing import Any

CALLS: list = []


def two_arg(query: Any, table: Any) -> Any:
    CALLS.append(("two", table.name))
    return query.where(table.c.id > 1)


def four_arg(query: Any, table: Any, incremental: Any, engine: Any) -> Any:
    CALLS.append(("four", table.name, incremental, engine))
    return query.where(table.c.id > 1)


def star_args(query: Any, *args: Any) -> Any:
    CALLS.append(("star", len(args)))
    return query


def defaulted(query: Any, table: Any, incremental: Any = None, engine: Any = None) -> Any:
    CALLS.append(("defaulted", incremental, engine))
    return query


def one_arg(query: Any) -> Any:
    return query


def three_required(query: Any, table: Any, incremental: Any) -> Any:
    return query


def keyword_only_required(query: Any, table: Any, *, extra: Any) -> Any:
    return query


NOT_CALLABLE = 5
