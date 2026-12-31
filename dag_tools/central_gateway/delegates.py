"""The gateway's reader of the committed delegate list.

A verified service token may name a person on a route only if the list grants that service
that route. The list is one YAML file shared by several readers, each of which reads only its
own rows. This one reads the rows with no ``door`` or with ``door: gateway``; a row of any other
door never grants here. The match is exact, on the verified ``svc:`` claim and on the route id,
and a route counts only if ``gateway_routes.json`` marks it ``delegate_rows_may_name``. A row
for ``assets.authorize`` grants nothing on ``assets.list``: the table cannot say "weaker".

The file's path comes from ``GATEWAY_DELEGATES_FILE`` and the file is read on every call, so a
changed list takes effect without a restart. Every failure is closed and none raises: an unset
setting or a missing file is an empty list, said at WARNING; an unreadable or malformed file is
an empty list too, said at ERROR with the error's type and a reason code. A malformed file
grants nothing at all, not even its well-formed rows. No log line carries a path, a service or
any other row content.

The shape read::

    gateway_delegates:
      - service: svc:<name>
        routes: [<route id>, ...]
        door: gateway          # optional; absent means gateway
"""
from __future__ import annotations

import logging
import os
from typing import Any, FrozenSet, List, Optional, Tuple

# Two layouts, as in identity.py: the deployed image is flat `/app`; the tests import the package.
try:
    from .routes import delegatable_route_ids  # package layout - the test suite
except ImportError:  # pragma: no cover - exercised only by the flattened container layout
    from routes import delegatable_route_ids  # type: ignore[no-redef]  # flat /app layout

logger = logging.getLogger(__name__)

FILE_ENV = "GATEWAY_DELEGATES_FILE"
DOOR = "gateway"
ROWS_KEY = "gateway_delegates"

# Reason codes. Each names what is wrong, never what the file says.
NO_SETTING = "no_setting"
NO_FILE = "no_file"
UNREADABLE = "unreadable"
UNPARSEABLE = "unparseable"
NO_PARSER = "no_yaml_parser"
NOT_A_MAPPING = "not_a_mapping"
NO_ROWS_LIST = "rows_not_a_list"
BAD_ROW = "row_not_well_formed"

Grant = Tuple[str, str]

_last_report: Optional[str] = None


class _Malformed(Exception):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def _report(level: int, code: str, error_type: str = "") -> None:
    """Say why the list is empty, once per change of reason, so a per-call read is not a flood."""
    global _last_report
    if code == _last_report:
        return
    _last_report = code
    cause = f" ({error_type})" if error_type else ""
    logger.log(
        level,
        "delegates: %s %s%s; the gateway's delegate list is empty, so no service is a delegate",
        FILE_ENV, code, cause,
    )


def _is_name(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _rows(raw: Any) -> List[dict]:
    if not isinstance(raw, dict):
        raise _Malformed(NOT_A_MAPPING)
    rows = raw.get(ROWS_KEY)
    if not isinstance(rows, list):
        raise _Malformed(NO_ROWS_LIST)
    for row in rows:
        if not isinstance(row, dict):
            raise _Malformed(BAD_ROW)
        routes = row.get("routes")
        if not _is_name(row.get("service")) or not isinstance(routes, list):
            raise _Malformed(BAD_ROW)
        if not all(_is_name(route) for route in routes):
            raise _Malformed(BAD_ROW)
        if "door" in row and not _is_name(row["door"]):
            raise _Malformed(BAD_ROW)
    return rows


def _grants(rows: List[dict]) -> FrozenSet[Grant]:
    pairs = set()
    for row in rows:
        if row.get("door", DOOR) != DOOR:
            continue
        for route in row["routes"]:
            pairs.add((row["service"], route))
    return frozenset(pairs)


def load_gateway_grants() -> FrozenSet[Grant]:
    """The (service, route) pairs the gateway's rows grant, read from the file now."""
    global _last_report
    path = os.getenv(FILE_ENV, "").strip()
    if not path:
        _report(logging.WARNING, NO_SETTING)
        return frozenset()
    try:
        with open(path, encoding="utf-8") as handle:
            text = handle.read()
    except FileNotFoundError:
        _report(logging.WARNING, NO_FILE)
        return frozenset()
    except (OSError, UnicodeDecodeError) as exc:
        _report(logging.ERROR, UNREADABLE, type(exc).__name__)
        return frozenset()
    try:
        import yaml  # here, so an image without the parser still starts, and refuses delegates
    except ImportError as exc:
        _report(logging.ERROR, NO_PARSER, type(exc).__name__)
        return frozenset()
    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        _report(logging.ERROR, UNPARSEABLE, type(exc).__name__)
        return frozenset()
    try:
        rows = _rows(raw)
    except _Malformed as exc:
        _report(logging.ERROR, exc.code)
        return frozenset()
    _last_report = None
    return _grants(rows)


def is_gateway_delegate(service: str, route: str) -> bool:
    """Does the list grant ``service`` the right to name a person on ``route``? Never raises."""
    try:
        if route not in delegatable_route_ids():
            return False
        return (service, route) in load_gateway_grants()
    except Exception as exc:  # noqa: BLE001 - fail closed
        logger.error("delegates: the reader failed (%s); not a delegate", type(exc).__name__)
        return False
