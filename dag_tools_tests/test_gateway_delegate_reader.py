"""The gateway reads its own rows of the committed delegate list, and nothing else grants.

What these pin, one test (or one small group) for each way the reader could be wrong:
  - only the rows with no door, or `door: gateway`, grant here; a row of another door never does;
  - the service and the route must match exactly; nothing is inferred from a similar name;
  - `assets.list` is its own route: a row naming `assets.authorize` grants nothing on it;
  - a route the published list does not mark `delegate_rows_may_name` is never granted;
  - an unset setting, a missing file and a malformed file all grant nothing, never raise, and
    say why at WARNING or ERROR with a reason code and never a row's content;
  - the file is read on every call.

The service names, routes and sentinels here are invented; the shape is the list's own.
"""
from __future__ import annotations

import logging
from pathlib import Path

import pytest

from dag_tools.central_gateway import delegates
from dag_tools.central_gateway.routes import delegatable_route_ids, route_ids

AUTHORIZE = "assets.authorize"
LIST = "assets.list"
INTERNAL = "broker.resolve"
SENTINEL = "svc:harbour-sentinel-row"


@pytest.fixture(autouse=True)
def fresh(monkeypatch):
    monkeypatch.delenv(delegates.FILE_ENV, raising=False)
    monkeypatch.setattr(delegates, "_last_report", None)


@pytest.fixture
def listed(monkeypatch, tmp_path):
    path = tmp_path / "gateway_delegates.yaml"
    monkeypatch.setenv(delegates.FILE_ENV, str(path))

    def write(text: str) -> Path:
        path.write_text(text, encoding="utf-8")
        return path

    return write


@pytest.fixture
def said(caplog):
    caplog.set_level(logging.DEBUG, logger="dag_tools.central_gateway.delegates")

    def lines(level: int):
        return [r.getMessage() for r in caplog.records
                if r.name == "dag_tools.central_gateway.delegates" and r.levelno == level]

    return lines


GOOD = """\
gateway_delegates:
  - service: svc:quay-reader
    routes: [assets.authorize]
    granted_by: harbour-board
    reason: reads on behalf of a person
  - service: svc:dock-bff
    door: bff
    routes: [assets.authorize, assets.list]
  - service: svc:pier-lister
    door: gateway
    routes: [assets.authorize, assets.list]
"""


def test_the_routes_these_tests_rely_on_are_published_as_they_assume():
    assert {AUTHORIZE, LIST} <= set(delegatable_route_ids())
    assert INTERNAL in route_ids() and INTERNAL not in delegatable_route_ids()


# -- what grants ---------------------------------------------------------------------------------

def test_control_a_gateway_row_grants_its_service_its_route(listed):
    listed(GOOD)
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is True


def test_a_service_with_no_row_is_not_a_delegate(listed):
    listed(GOOD)
    assert delegates.is_gateway_delegate("svc:anybody-else", AUTHORIZE) is False
    assert delegates.is_gateway_delegate("svc:anybody-else", LIST) is False


def test_a_row_of_another_door_never_grants_here(listed):
    listed(GOOD)
    assert delegates.is_gateway_delegate("svc:dock-bff", AUTHORIZE) is False
    assert delegates.is_gateway_delegate("svc:dock-bff", LIST) is False


def test_control_a_row_that_names_the_gateway_door_grants(listed):
    listed(GOOD)
    assert delegates.is_gateway_delegate("svc:pier-lister", AUTHORIZE) is True
    assert delegates.is_gateway_delegate("svc:pier-lister", LIST) is True


def test_an_authorize_row_grants_nothing_on_the_list_route(listed):
    listed(GOOD)
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is True
    assert delegates.is_gateway_delegate("svc:quay-reader", LIST) is False


def test_the_service_and_the_route_match_exactly(listed):
    listed(GOOD)
    for service in ("SVC:quay-reader", "svc:quay-reader ", "svc:quay", "quay-reader"):
        assert delegates.is_gateway_delegate(service, AUTHORIZE) is False, service
    for route in ("Assets.Authorize", "assets.authorize ", "assets", "assets.authorize.x"):
        assert delegates.is_gateway_delegate("svc:quay-reader", route) is False, route


def test_a_route_not_published_as_delegatable_is_never_granted(listed):
    listed("gateway_delegates:\n  - service: svc:quay-reader\n"
           f"    routes: [{INTERNAL}, gateway.register, assets.unpublished]\n")
    for route in (INTERNAL, "gateway.register", "assets.unpublished"):
        assert delegates.is_gateway_delegate("svc:quay-reader", route) is False, route


def test_the_door_value_matches_exactly(listed):
    listed("gateway_delegates:\n  - service: svc:quay-reader\n    door: Gateway\n"
           "    routes: [assets.authorize]\n")
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is False


def test_the_file_is_read_on_every_call(listed):
    listed(GOOD)
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is True
    listed("gateway_delegates: []\n")
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is False
    listed(GOOD)
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is True


def test_an_empty_list_grants_nothing_and_is_not_an_error(listed, said):
    listed("gateway_delegates: []\n")
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is False
    assert said(logging.ERROR) == [] and said(logging.WARNING) == []


# -- failures are closed, quiet about content, and never raise -----------------------------------

def test_no_setting_grants_nothing_with_a_warning(said):
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is False
    (line,) = said(logging.WARNING)
    assert delegates.FILE_ENV in line and delegates.NO_SETTING in line
    assert said(logging.ERROR) == []


def test_a_missing_file_grants_nothing_with_a_warning(monkeypatch, tmp_path, said):
    gone = tmp_path / "harbour-nowhere" / "gateway_delegates.yaml"
    monkeypatch.setenv(delegates.FILE_ENV, str(gone))
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is False
    (line,) = said(logging.WARNING)
    assert delegates.NO_FILE in line and "harbour-nowhere" not in line
    assert said(logging.ERROR) == []


def test_a_missing_file_grants_nothing_even_for_a_service_it_once_listed(listed, said):
    path = listed(GOOD)
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is True
    path.unlink()
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is False


def test_a_directory_in_place_of_the_file_grants_nothing_with_an_error(monkeypatch, tmp_path, said):
    unreadable = tmp_path / "harbour-unreadable"
    unreadable.mkdir()
    monkeypatch.setenv(delegates.FILE_ENV, str(unreadable))
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is False
    (line,) = said(logging.ERROR)
    assert delegates.UNREADABLE in line
    assert str(unreadable) not in line and "harbour-unreadable" not in line


MALFORMED = {
    "unparseable": (f"gateway_delegates:\n  - service: {SENTINEL}\n    routes: [assets.authorize\n",
                    delegates.UNPARSEABLE),
    "a top-level list": (f"- service: {SENTINEL}\n  routes: [assets.authorize]\n",
                         delegates.NOT_A_MAPPING),
    "an empty file": ("", delegates.NOT_A_MAPPING),
    "no rows key": (f"delegates:\n  - service: {SENTINEL}\n", delegates.NO_ROWS_LIST),
    "rows a mapping": (f"gateway_delegates:\n  service: {SENTINEL}\n", delegates.NO_ROWS_LIST),
    "a row not a mapping": (f"gateway_delegates:\n  - {SENTINEL}\n", delegates.BAD_ROW),
    "routes a string": (f"gateway_delegates:\n  - service: {SENTINEL}\n    routes: assets.authorize\n",
                        delegates.BAD_ROW),
    "a route not a string": (f"gateway_delegates:\n  - service: {SENTINEL}\n    routes: [7]\n",
                             delegates.BAD_ROW),
    "no service": ("gateway_delegates:\n  - routes: [assets.authorize]\n", delegates.BAD_ROW),
    "a blank door": (f"gateway_delegates:\n  - service: {SENTINEL}\n    door: ''\n"
                     "    routes: [assets.authorize]\n", delegates.BAD_ROW),
}


@pytest.mark.parametrize("case", sorted(MALFORMED))
def test_a_malformed_file_grants_nothing_with_an_error_and_a_code(listed, said, case):
    text, code = MALFORMED[case]
    listed(text)
    assert delegates.is_gateway_delegate(SENTINEL, AUTHORIZE) is False
    (line,) = said(logging.ERROR)
    assert code in line and delegates.FILE_ENV in line
    assert "harbour-sentinel" not in line and "gateway_delegates.yaml" not in line


def test_one_bad_row_makes_the_whole_file_grant_nothing(listed, said):
    listed(GOOD + "  - service: svc:quay-reader\n    routes: assets.list\n")
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is False
    assert delegates.is_gateway_delegate("svc:pier-lister", LIST) is False
    (line,) = said(logging.ERROR)
    assert delegates.BAD_ROW in line


def test_the_reason_is_said_once_per_change_of_reason(listed, said):
    listed("- not a mapping\n")
    for _ in range(3):
        assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is False
    assert len(said(logging.ERROR)) == 1
    listed(GOOD)
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is True
    listed("- not a mapping\n")
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is False
    assert len(said(logging.ERROR)) == 2


def test_the_reader_never_raises(monkeypatch, listed, said):
    listed(GOOD)

    def broken():
        raise RuntimeError("harbour-sentinel-detail")

    monkeypatch.setattr(delegates, "delegatable_route_ids", broken)
    assert delegates.is_gateway_delegate("svc:quay-reader", AUTHORIZE) is False
    (line,) = said(logging.ERROR)
    assert "RuntimeError" in line and "harbour-sentinel" not in line
