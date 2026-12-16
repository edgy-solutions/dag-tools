"""Cursor arithmetic for incremental reads: the cap and the re-read window.

Pure functions, no Dagster and no dlt, so any source kind can reuse them and
they are tested without a database.

Given the cursor value a pipeline has stored, "now", a look-back in days and
whether to cap, :func:`plan_window` returns

* ``clamped``: the stored value, moved back to "now" when it is ahead of it and
  the cap is on. Same type as the stored value; timezone-aware when it is.
* ``window_start``: ``clamped`` minus the look-back. Rows at or after it are
  re-read, and in window mode replaced.

Only date and datetime cursors can be capped or looked back. Anything else
raises ``TypeError``, so a setting that cannot apply is refused, not ignored.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional

SECONDS_PER_DAY = 86400


@dataclass(frozen=True)
class WindowPlan:
    """Result of :func:`plan_window`."""

    clamped: Any
    was_clamped: bool
    window_start: Any


def is_temporal(value: Any) -> bool:
    """True for a date or datetime (a datetime is a date subclass)."""
    return isinstance(value, date)


def lag_for(value: Any, lookback_days: float) -> float:
    """dlt's ``lag`` for a look-back: seconds for a datetime cursor, days for a date."""
    if isinstance(value, datetime):
        return lookback_days * SECONDS_PER_DAY
    if isinstance(value, date):
        return lookback_days
    raise TypeError(f"a look-back needs a date or datetime cursor, got {type(value).__name__}")


def _limit_like(stored: Any, now: datetime) -> Any:
    """``now`` as a plain value comparable with ``stored`` (naive values are read as UTC)."""
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    if isinstance(stored, datetime):
        if stored.tzinfo is None:
            return now.astimezone(timezone.utc).replace(tzinfo=None)
        return now.astimezone(stored.tzinfo)
    return now.astimezone(timezone.utc).date()


def _plain(value: Any) -> Any:
    """The stdlib value with the same fields: a difference of two of them is an exact timedelta.

    A pendulum difference is a calendar interval, and adding it back across
    decades can land a day off.
    """
    if isinstance(value, datetime):
        return datetime(
            value.year, value.month, value.day, value.hour, value.minute,
            value.second, value.microsecond, value.tzinfo,
        )
    return date(value.year, value.month, value.day)


def plan_window(
    stored: Any,
    now: datetime,
    lookback_days: Optional[float] = None,
    cap_now: bool = False,
) -> WindowPlan:
    """Clamp ``stored`` to ``now`` (when ``cap_now``) and subtract the look-back."""
    if (cap_now or lookback_days) and not is_temporal(stored):
        raise TypeError(
            f"a cursor cap or look-back needs a date or datetime, got {type(stored).__name__}"
        )
    clamped, was_clamped = stored, False
    if cap_now:
        limit = _limit_like(stored, now)
        if limit < stored:
            # Adding the difference keeps the stored value's own class
            # (a pendulum DateTime stays one) and its timezone.
            clamped, was_clamped = stored + (_plain(limit) - _plain(stored)), True
    start = clamped
    if lookback_days:
        start = clamped - timedelta(days=lookback_days)
    return WindowPlan(clamped=clamped, was_clamped=was_clamped, window_start=start)
