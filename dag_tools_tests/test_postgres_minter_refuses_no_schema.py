"""The Postgres minter refuses a ticket whose scope names no schema.

It used to fill ``public``: a grant on a table the writer may never have
written. The refusal is decided from the ticket, before any connection.
"""
from __future__ import annotations

from typing import Any, Dict, List

import psycopg2
import pytest

from dag_tools.domain_broker import sql_minting as sm

URN = "urn:li:dataset:(urn:li:dataPlatform:postgres,harbour.harbour.berths,PROD)"
SCOPE: Dict[str, str] = {
    "host": "pg.harbour.local", "port": "5432", "database": "ledger", "table": "berths",
}


class _Cursor:
    def __init__(self, statements: List[str]) -> None:
        self.statements = statements

    def __enter__(self) -> "_Cursor":
        return self

    def __exit__(self, *a: Any) -> bool:
        return False

    def execute(self, sql: str, params: Any = None) -> None:
        self.statements.append(sql)


class _Conn:
    autocommit = False

    def __init__(self, statements: List[str]) -> None:
        self.statements = statements

    def cursor(self) -> _Cursor:
        return _Cursor(self.statements)

    def close(self) -> None:
        pass


@pytest.fixture
def calls(monkeypatch: pytest.MonkeyPatch) -> Dict[str, List[Any]]:
    seen: Dict[str, List[Any]] = {"connects": [], "statements": []}

    def connect(**kw: Any) -> _Conn:
        seen["connects"].append(kw)
        return _Conn(seen["statements"])

    monkeypatch.setattr(psycopg2, "connect", connect)
    monkeypatch.setenv("PG_USER", "admin")
    monkeypatch.setenv("PG_PASSWORD", "pw")
    return seen


@pytest.mark.parametrize(
    "scope",
    [SCOPE, {**SCOPE, "schema": ""}, {**SCOPE, "schema": "  "}, {**SCOPE, "schema": None}],
    ids=["missing", "empty", "blank", "none"],
)
def test_no_schema_is_refused_before_any_connection(
    scope: Dict[str, str], calls: Dict[str, List[Any]]
) -> None:
    with pytest.raises(sm.MintingRefused) as excinfo:
        sm.mint_postgres(scope, URN, {})

    assert excinfo.value.reason == sm.NO_SCHEMA == "no_schema_coordinate"
    assert calls["connects"] == []


def test_control_a_named_schema_mints_in_that_schema(calls: Dict[str, List[Any]]) -> None:
    sm.mint_postgres({**SCOPE, "schema": "harbour"}, URN, {})

    assert len(calls["connects"]) == 1
    assert any("GRANT SELECT ON harbour.berths" in s for s in calls["statements"])
