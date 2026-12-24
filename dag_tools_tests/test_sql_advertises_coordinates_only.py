"""invincible-agent ADR-0044 -- the SQL IO manager advertises coordinates, never its credential.

``database`` stays, as a top-level coordinate: the Postgres minter reads
``coordinates["database"]`` and otherwise falls back to ``postgres``, so
dropping the echo without advertising it would silently re-point every minted
ticket at the wrong database. The control test proves that drop is detectable.
"""
from __future__ import annotations

from typing import Any, Dict, Iterator, List

import pytest

from dag_tools.domain_broker import main as broker
from dag_tools.io_managers.sql import ConfigurableSQLIOManager, SQLConfig, SQLIOManager

USER = "lighthouse_keeper"
PASSWORD = "mooring-rope-7731"
DATABASE = "harbour_ledger"


def _config(protocol: str) -> SQLConfig:
    return SQLConfig(
        protocol=protocol, host="db.harbour.internal", port=5432,
        database=DATABASE, username=USER, password=PASSWORD,
    )


def _ticket(kind: str, protocol: str) -> Dict[str, Any]:
    config = _config(protocol)
    manager: Any = SQLIOManager(config) if kind == "inner" else ConfigurableSQLIOManager(config=config)
    ticket = manager.physical_coordinates(["quay", "berths"])
    assert ticket is not None
    return ticket


def _values(node: Any) -> Iterator[Any]:
    if isinstance(node, dict):
        for k, v in node.items():
            yield k
            yield from _values(v)
    elif isinstance(node, (list, tuple, set)):
        for v in node:
            yield from _values(v)
    else:
        yield node


CASES = [(k, p) for k in ("inner", "factory") for p in ("postgresql", "clickhouse")]


@pytest.mark.parametrize("kind,protocol", CASES)
def test_ticket_carries_no_credential(kind: str, protocol: str) -> None:
    ticket = _ticket(kind, protocol)
    assert "credentials" not in ticket
    seen: List[Any] = list(_values(ticket))
    assert PASSWORD not in seen
    assert USER not in seen
    assert not any(isinstance(v, str) and (PASSWORD in v or USER in v) for v in seen)


@pytest.mark.parametrize("kind,protocol", CASES)
def test_ticket_carries_database_as_a_coordinate(kind: str, protocol: str) -> None:
    assert _ticket(kind, protocol)["database"] == DATABASE


@pytest.mark.parametrize("kind,protocol", CASES)
def test_broker_drops_nothing_and_keeps_database(
    monkeypatch: pytest.MonkeyPatch, kind: str, protocol: str
) -> None:
    monkeypatch.setattr(broker, "ECHOED_CREDENTIALS_DROPPED", {})
    clean = broker._sanitize_ticket(_ticket(kind, protocol), "harbour-producer")
    assert broker.ECHOED_CREDENTIALS_DROPPED == {}
    assert clean["database"] == DATABASE


class _Cursor:
    def __enter__(self) -> "_Cursor":
        return self

    def __exit__(self, *a: Any) -> bool:
        return False

    def execute(self, sql: str, params: Any = None) -> None:
        pass

    def fetchone(self) -> tuple:
        return (True,)


class _Conn:
    autocommit = False

    def cursor(self) -> _Cursor:
        return _Cursor()

    def close(self) -> None:
        pass


def _mint_database(monkeypatch: pytest.MonkeyPatch, ticket: Dict[str, Any]) -> str:
    import psycopg2

    monkeypatch.setenv("PG_USER", "admin")
    monkeypatch.setenv("PG_PASSWORD", "pw")
    monkeypatch.setenv("BROKER_CREDENTIAL_TTL_SEC", "900")
    calls: List[Dict[str, Any]] = []

    def fake_connect(**kw: Any) -> _Conn:
        calls.append(kw)
        return _Conn()

    monkeypatch.setattr(psycopg2, "connect", fake_connect)
    minter, scope_from = broker._MINTERS["postgres"]
    scope = ticket.get("scope") or scope_from(ticket["physical_uri"])
    minter(scope, "urn:harbour", ticket, {})
    assert len(calls) == 1
    return calls[0]["dbname"]


@pytest.mark.parametrize("kind", ["inner", "factory"])
def test_postgres_minter_targets_the_configured_database(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    clean = broker._sanitize_ticket(_ticket(kind, "postgresql"), "harbour-producer")
    assert _mint_database(monkeypatch, clean) == DATABASE


def test_control_a_ticket_without_database_falls_back_to_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clean = broker._sanitize_ticket(_ticket("inner", "postgresql"), "harbour-producer")
    clean.pop("database")
    assert _mint_database(monkeypatch, clean) == "postgres"
