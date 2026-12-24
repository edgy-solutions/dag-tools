"""The Postgres minter refuses a ticket that names no database.

It used to fall back to ``postgres``: a role minted in the wrong database, with
no error. The refusal is decided from the ticket, so it happens before any
connection and reaches the reader as a fixed reason.
"""
from __future__ import annotations

import asyncio
from typing import Any, Dict, List

import psycopg2
import pytest
from fastapi import HTTPException

from dag_tools.domain_broker import main as broker
from dag_tools.domain_broker import sql_minting as sm

URN = "urn:li:dataset:(urn:li:dataPlatform:postgres,harbour.public.berths,PROD)"
SCOPE: Dict[str, str] = {
    "host": "pg.harbour.local", "port": "5432", "schema": "public", "table": "berths",
}


class _Cursor:
    def __enter__(self) -> "_Cursor":
        return self

    def __exit__(self, *a: Any) -> bool:
        return False

    def execute(self, sql: str, params: Any = None) -> None:
        pass


class _Conn:
    autocommit = False

    def cursor(self) -> _Cursor:
        return _Cursor()

    def close(self) -> None:
        pass


@pytest.fixture
def connects(monkeypatch: pytest.MonkeyPatch) -> List[Dict[str, Any]]:
    """The keyword arguments of every ``psycopg2.connect`` call."""
    calls: List[Dict[str, Any]] = []

    def connect(**kw: Any) -> _Conn:
        calls.append(kw)
        return _Conn()

    monkeypatch.setattr(psycopg2, "connect", connect)
    monkeypatch.setenv("PG_USER", "admin")
    monkeypatch.setenv("PG_PASSWORD", "pw")
    return calls


def test_no_database_is_refused_before_any_connection(connects: List[Dict[str, Any]]) -> None:
    with pytest.raises(sm.MintingRefused) as excinfo:
        sm.mint_postgres(SCOPE, URN, {})

    assert excinfo.value.reason == sm.NO_DATABASE
    assert isinstance(excinfo.value, sm.MintingError)
    assert "credential" not in str(excinfo.value).lower()
    assert connects == []


@pytest.mark.parametrize(
    "scope, coordinates",
    [
        (SCOPE, {"database": ""}),
        ({**SCOPE, "database": ""}, {}),
        ({**SCOPE, "database": ""}, {"database": ""}),
    ],
    ids=["coordinates", "scope", "both"],
)
def test_a_blank_database_is_refused_like_a_missing_one(
    connects: List[Dict[str, Any]], scope: Dict[str, str], coordinates: Dict[str, Any]
) -> None:
    # A blank name passed on to the driver lets it pick the database itself:
    # the same fill-in, one layer down.
    with pytest.raises(sm.MintingRefused) as excinfo:
        sm.mint_postgres(scope, URN, coordinates)

    assert excinfo.value.reason == sm.NO_DATABASE
    assert connects == []


def test_control_the_top_level_database_wins_over_the_scope(
    connects: List[Dict[str, Any]],
) -> None:
    minted = sm.mint_postgres(
        {**SCOPE, "database": "harbour_scope"}, URN, {"database": "harbour_ledger"}
    )

    assert [c["dbname"] for c in connects] == ["harbour_ledger"]
    assert minted["database"] == "harbour_ledger"


@pytest.mark.parametrize(
    "scope, coordinates",
    [
        (SCOPE, {"database": "harbour_ledger"}),
        ({**SCOPE, "database": "harbour_ledger"}, {}),
    ],
    ids=["coordinates", "scope"],
)
def test_control_either_source_of_the_database_is_used(
    connects: List[Dict[str, Any]], scope: Dict[str, str], coordinates: Dict[str, Any]
) -> None:
    minted = sm.mint_postgres(scope, URN, coordinates)

    assert [c["dbname"] for c in connects] == ["harbour_ledger"]
    assert minted["database"] == "harbour_ledger"


def _resolve(monkeypatch: pytest.MonkeyPatch, extra: Dict[str, Any]) -> Dict[str, Any]:
    ticket: Dict[str, Any] = {
        "source_type": "postgres",
        "physical_uri": "postgres://pg.harbour.local:5432/public/berths",
        **extra,
    }
    monkeypatch.setitem(broker.LOCAL_ASSETS, URN, {"_routing_ticket": ticket})
    return asyncio.run(broker.resolve_asset(broker.ResolveRequest(urn=URN)))


def test_the_broker_reports_the_reason_and_nothing_else(
    monkeypatch: pytest.MonkeyPatch, connects: List[Dict[str, Any]]
) -> None:
    with pytest.raises(HTTPException) as excinfo:
        _resolve(monkeypatch, {})

    assert excinfo.value.status_code == 500
    # The whole body: no credentials and no STS hint.
    assert excinfo.value.detail == {"error": "no_database_coordinate"}
    assert connects == []


def test_control_the_same_ticket_with_a_database_is_minted(
    monkeypatch: pytest.MonkeyPatch, connects: List[Dict[str, Any]]
) -> None:
    resolved = _resolve(monkeypatch, {"database": "harbour_ledger"})

    assert resolved["credentials"]["database"] == "harbour_ledger"
    assert resolved["credentials"]["username"].startswith("mesh")
    assert [c["dbname"] for c in connects] == ["harbour_ledger"]
