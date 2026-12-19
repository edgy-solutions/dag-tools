"""Cursor arithmetic for incremental reads: the cap and the re-read window.

Pure functions, no Dagster and no dlt, so any source kind can reuse them and
they are tested without a database.

Given the cursor value a pipeline has stored, "now", a look-back in days and
whether to cap, :func:`plan_window` returns

* ``clamped``: the stored value, moved back to "now" when it is ahead of it and
  the cap is on. Same type as the stored value; timezone-aware when it is.
* ``window_start``: ``clamped`` minus the look-back, as instants. Rows at or after it are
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


def require_whole_days(lookback_days: float, where: str = "a date cursor") -> None:
    """Refuse a fractional look-back on a date: dlt and Python disagree on what it means."""
    if float(lookback_days) != int(lookback_days):
        raise ValueError(
            f"lookback_days must be a whole number of days on {where}, got {lookback_days!r}; "
            "only a datetime cursor takes a fraction"
        )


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


def _utc_fields(value: Any) -> Any:
    """``value`` as a stdlib datetime in UTC (naive values are read as UTC), fields only.

    Two of these subtract exactly, because they share one fixed offset.
    """
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc)
    return _plain(value).replace(tzinfo=None)


def shift_instant(value: datetime, delta: timedelta) -> datetime:
    """``value`` moved by an exact ``delta`` of elapsed time, in its own class and timezone.

    A stdlib aware datetime adds a timedelta to the wall clock, which across a
    daylight-saving change is not the elapsed time; a pendulum one adds elapsed
    time. Whichever this is, the result is the instant ``value + delta``.
    """
    candidate = value + delta
    if value.tzinfo is None or _utc_fields(candidate) == _utc_fields(value) + delta:
        return candidate
    return (value.astimezone(timezone.utc) + delta).astimezone(value.tzinfo)


def plan_window(
    stored: Any,
    now: datetime,
    lookback_days: Optional[float] = None,
    cap_now: bool = False,
) -> WindowPlan:
    """Clamp ``stored`` to ``now`` (when ``cap_now``) and subtract the look-back.

    Both steps are exact on instants, which is what dlt's own ``lag`` does: a
    datetime moves back by ``lookback_days * 86400`` seconds of elapsed time, in
    its own class and timezone. A date moves back by whole days, so a date
    cursor refuses a look-back that is not a whole number of days.
    """
    if (cap_now or lookback_days) and not is_temporal(stored):
        raise TypeError(
            f"a cursor cap or look-back needs a date or datetime, got {type(stored).__name__}"
        )
    if lookback_days and not isinstance(stored, datetime):
        require_whole_days(lookback_days)
    clamped, was_clamped = stored, False
    if cap_now:
        limit = _limit_like(stored, now)
        if limit < stored:
            if isinstance(stored, datetime):
                clamped = shift_instant(stored, _utc_fields(limit) - _utc_fields(stored))
            else:
                clamped = stored + (limit - _plain(stored))
            was_clamped = True
    start = clamped
    if lookback_days:
        if isinstance(clamped, datetime):
            start = shift_instant(clamped, -timedelta(seconds=lookback_days * SECONDS_PER_DAY))
        else:
            start = clamped - timedelta(days=int(lookback_days))
    return WindowPlan(clamped=clamped, was_clamped=was_clamped, window_start=start)
