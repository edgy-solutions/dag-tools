"""Cursor windows for a bulk read: where to start, how to cut, what to store.

Pure arithmetic on dates and datetimes (naive values are read as UTC, as
:func:`plan_window` reads them). The start and the cap come from
``incremental_plan``; nothing here re-implements them.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Any, List, Optional

from dag_tools.asset_wrappers.incremental_plan import plan_window, shift_instant
from dag_tools.asset_wrappers.snowflake_plan import Window


def _check(name: str, value: Any, like: Any) -> None:
    if not isinstance(value, date):
        raise TypeError(f"cursor {name} must be a date or datetime, got {type(value).__name__}")
    if isinstance(value, datetime) != isinstance(like, datetime):
        raise TypeError(f"cursor {name} and the source minimum mix a date and a datetime")


def _now_like(now: datetime, like: Any) -> Any:
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    if isinstance(like, datetime):
        if like.tzinfo is None:
            return now.astimezone(timezone.utc).replace(tzinfo=None)
        return now.astimezone(like.tzinfo)
    return now.astimezone(timezone.utc).date()


def _add_days(value: Any, days: int) -> Any:
    if isinstance(value, datetime):
        return shift_instant(value, timedelta(days=days))
    return value + timedelta(days=days)


def plan_windows(
    stored: Any,
    source_min: Any,
    source_max: Any,
    now: datetime,
    lookback_days: Optional[float] = None,
    cursor_cap: bool = False,
    window_days: Optional[int] = None,
    horizon_days: Optional[int] = None,
) -> List[Window]:
    """The windows to read, in order; the last is open-ended unless the source is empty.

    Closed windows ``[lo, hi)`` of ``window_days`` run from the start up to
    ``min(source_max, today + horizon_days)``; one open window follows, so a row
    far beyond the horizon is read, not dropped. Without ``window_days`` there
    is one open window from the start.
    """
    if source_min is None or source_max is None:
        return []
    _check("minimum", source_min, source_min)
    _check("maximum", source_max, source_min)
    if window_days is not None and window_days < 1:
        raise ValueError(f"window_days must be at least 1, got {window_days}")
    if horizon_days is not None and horizon_days < 0:
        raise ValueError(f"horizon_days must not be negative, got {horizon_days}")
    if stored is None:
        start = source_min
    else:
        _check("stored value", stored, source_min)
        start = plan_window(stored, now, lookback_days, cursor_cap).window_start
    if start > source_max:
        return []
    if window_days is None:
        return [Window(start, None)]
    stop = source_max
    if horizon_days is not None:
        stop = min(stop, _add_days(_now_like(now, source_min), horizon_days))
    windows: List[Window] = []
    lo = start
    while True:
        hi = _add_days(lo, window_days)
        if hi > stop:
            break
        windows.append(Window(lo, hi))
        lo = hi
    if lo <= source_max:
        windows.append(Window(lo, None))
    return windows


def value_to_store(loaded_max: Any, now: datetime, cursor_cap: bool = False) -> Any:
    """The cursor to keep after a load: the loaded maximum, capped at now when asked."""
    if loaded_max is None:
        return None
    return plan_window(loaded_max, now, None, cursor_cap).clamped
