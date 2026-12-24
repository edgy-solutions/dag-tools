"""invincible-agent ADR-0044 -- the SQL IO manager advertises coordinates, never its credential.

``database`` stays, as a top-level coordinate: the Postgres minter reads
``coordinates["database"]``, then the scope's, and refuses a ticket that names
neither (``no_database_coordinate``), so dropping the echo without advertising
it would refuse every minted ticket. The control test proves that drop is
detectable.

The key set is held by equality, not a subset, so a key added to the ticket
later is a decision someone makes here. ``mode`` is ``mint-role``, the ADR-0044
matrix value for a backend the broker mints a role for; the mixin's default for
a non-object-store backend stays ``producer-credential-unprotected``.
"""
from __future__ import annotations

from typing import Any, Dict, Iterator, List, Optional, Sequence
from urllib.parse import urlsplit

import pytest

from dag_tools.domain_broker import main as broker
from dag_tools.io_managers.mesh_publishing import MeshPublishable
from dag_tools.io_managers.sql import ConfigurableSQLIOManager, SQLConfig, SQLIOManager

USER = "lighthouse_keeper"
PASSWORD = "mooring-rope-7731"
DATABASE = "harbour_ledger"
HOST = "db.harbour.internal"
TICKET_KEYS = {"source_type", "physical_uri", "mode", "database"}


def _config(protocol: str, host: str = HOST) -> SQLConfig:
    return SQLConfig(
        protocol=protocol, host=host, port=5432,
        database=DATABASE, username=USER, password=PASSWORD,
    )


def _ticket(kind: str, protocol: str, host: str = HOST) -> Dict[str, Any]:
    config = _config(protocol, host)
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
def test_ticket_keys_are_exactly_the_coordinates(kind: str, protocol: str) -> None:
    assert set(_ticket(kind, protocol)) == TICKET_KEYS


@pytest.mark.parametrize("kind,protocol", CASES)
@pytest.mark.parametrize(
    "host", [HOST, f"{USER}@{HOST}", f"{USER}:{PASSWORD}@{HOST}"],
    ids=["plain", "user-at-host", "user-secret-at-host"],
)
def test_physical_uri_carries_no_userinfo(kind: str, protocol: str, host: str) -> None:
    parts = urlsplit(_ticket(kind, protocol, host)["physical_uri"])
    assert parts.username is None
    assert parts.password is None
    assert parts.hostname == HOST
    assert parts.port == 5432


@pytest.mark.parametrize("kind,protocol", CASES)
def test_ticket_mode_is_mint_role(kind: str, protocol: str) -> None:
    assert _ticket(kind, protocol)["mode"] == "mint-role"


class _BareDatabaseManager(MeshPublishable):
    """A manager that is not the SQL IO manager and sets no mode of its own."""

    def __init__(self, source_type: str) -> None:
        self._source_type = source_type

    def mesh_source_type(self, asset_key_path: Sequence[str]) -> str:
        return self._source_type

    def mesh_uri(self, asset_key_path: Sequence[str]) -> Optional[str]:
        return f"{self._source_type}://{HOST}:5432/quay/berths"


@pytest.mark.parametrize("source_type", ["postgres", "clickhouse"])
def test_control_the_mixin_default_mode_is_unchanged(source_type: str) -> None:
    ticket = _BareDatabaseManager(source_type).physical_coordinates(["quay", "berths"])
    assert ticket is not None
    assert ticket["mode"] == "producer-credential-unprotected"


def test_control_an_unknown_source_type_is_not_advertised() -> None:
    assert _BareDatabaseManager("harbour_db").physical_coordinates(["quay", "berths"]) is None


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
    assert clean["mode"] == "mint-role"
    assert set(clean) == TICKET_KEYS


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


def test_control_a_ticket_without_database_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from dag_tools.domain_broker.sql_minting import NO_DATABASE, MintingRefused

    clean = broker._sanitize_ticket(_ticket("inner", "postgresql"), "harbour-producer")
    clean.pop("database")
    with pytest.raises(MintingRefused) as refused:
        _mint_database(monkeypatch, clean)
    assert refused.value.reason == NO_DATABASE
