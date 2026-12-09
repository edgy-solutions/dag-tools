"""A trailing ``Z`` parses as UTC on every supported Python, at every call site.

Python 3.11's ``datetime.fromisoformat`` accepts ``2024-03-01T12:00:00Z``;
3.10's refuses it. The library's floor is 3.10, and the first 3.10 CI run
failed on exactly this (a contract mapping's timestamp column). These tests
pin the helper and each place the library parses an ISO timestamp.
"""

from __future__ import annotations

import sys
from datetime import datetime, timezone

import pytest

from dag_tools.asset_wrappers.row_filters import RowFilter
from dag_tools.contract_mapping.emit import coerce_value
from dag_tools.contract_mapping.mapping import ordering_literal_kind
from dag_tools.utils.isotime import parse_iso_datetime

Z_TEXT = "2024-03-01T12:00:00Z"
UTC_NOON = datetime(2024, 3, 1, 12, 0, tzinfo=timezone.utc)


def test_trailing_z_is_utc():
    assert parse_iso_datetime(Z_TEXT) == UTC_NOON
    assert parse_iso_datetime(Z_TEXT).utcoffset() == timezone.utc.utcoffset(None)


def test_other_spellings_pass_through_unchanged():
    assert parse_iso_datetime("2024-03-01T12:00:00+00:00") == UTC_NOON
    assert parse_iso_datetime("2024-03-01T12:00:00").tzinfo is None


def test_refusals_are_still_value_errors():
    with pytest.raises(ValueError):
        parse_iso_datetime("not a timestamp")


@pytest.mark.skipif(sys.version_info < (3, 11), reason="compares with 3.11's own fromisoformat")
def test_agrees_with_the_newer_stdlib():
    assert parse_iso_datetime(Z_TEXT) == datetime.fromisoformat(Z_TEXT)


def test_contract_mapping_timestamp_column():
    assert coerce_value(Z_TEXT, "timestamp", "w") == UTC_NOON


def test_ordering_literal_kind():
    assert ordering_literal_kind(Z_TEXT, "a test literal") == "datetime"


def test_row_filter_binds_the_literal_as_utc():
    assert RowFilter(column="c", op=">=", value=Z_TEXT).value == UTC_NOON


@pytest.mark.skipif(sys.version_info >= (3, 11), reason="3.11+ accepts Z natively")
def test_control_plain_fromisoformat_refuses_z_on_this_python():
    """Shows the helper is doing the work here, not the standard library."""
    with pytest.raises(ValueError):
        datetime.fromisoformat(Z_TEXT)
