"""``plan_window`` computes on instants, the way dlt's own ``lag`` does.

The window delete's lower bound and the lower bound of dlt's re-read must be
the same instant, or rows are duplicated (the delete starts later) or lost
(the delete starts earlier). The cap must land exactly on "now" for the same
reason: a row arriving later in the same hour must still be above the next start.
"""
from __future__ import annotations

import datetime as dt
import inspect
from datetime import timezone
from zoneinfo import ZoneInfo

import pendulum
import pytest

# Private on purpose: this is the function dlt's query uses for the lower bound,
# so it is the reference the window start must equal. The signature differs by
# dlt version; ``date_type`` is passed only where it exists.
from dlt.extract.incremental.lag import _apply_lag_to_value

from dag_tools.asset_wrappers.incremental_plan import plan_window

NY = "America/New_York"
_TAKES_DATE_TYPE = "date_type" in inspect.signature(_apply_lag_to_value).parameters


def _instant(value):
    if isinstance(value, dt.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def _dlt_start(stored, lookback):
    # dlt's lag: seconds for a datetime cursor, days for a date.
    lag = lookback * 86400 if isinstance(stored, dt.datetime) else lookback
    if _TAKES_DATE_TYPE:
        date_type = dt.datetime if isinstance(stored, dt.datetime) else dt.date
        return _apply_lag_to_value(lag, stored, max, date_type)
    return _apply_lag_to_value(lag, stored, max)


def _datetimes(year, month, day, hour):
    """One wall-clock moment as every kind of value a cursor can come back as."""
    return {
        "naive": dt.datetime(year, month, day, hour),
        "fixed-offset": dt.datetime(year, month, day, hour, tzinfo=timezone(dt.timedelta(hours=-5))),
        "pendulum-utc": pendulum.datetime(year, month, day, hour, tz="UTC"),
        "pendulum-ny": pendulum.datetime(year, month, day, hour, tz=NY),
        "zoneinfo-ny": dt.datetime(year, month, day, hour, tzinfo=ZoneInfo(NY)),
    }


KINDS = list(_datetimes(2026, 1, 1, 12))
# Both sides of both 2026 US changes (Mar 8 and Nov 1), with a look-back that crosses each.
MOMENTS = [(2026, 3, 3, 12), (2026, 3, 10, 12), (2026, 3, 10, 1), (2026, 10, 28, 12),
           (2026, 11, 3, 12), (2026, 11, 3, 0), (2026, 12, 1, 12), (2026, 7, 1, 12)]


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("moment", MOMENTS)
@pytest.mark.parametrize("lookback", [1, 1.5, 7])
def test_a_datetime_window_start_is_the_instant_dlt_re_reads_from(kind, moment, lookback):
    stored = _datetimes(*moment)[kind]
    plan = plan_window(stored, dt.datetime(2030, 1, 1, tzinfo=timezone.utc), lookback)
    assert _instant(plan.window_start) == _instant(_dlt_start(stored, lookback))
    assert type(plan.window_start) is type(stored)
    assert plan.window_start.tzinfo == stored.tzinfo


@pytest.mark.parametrize("stored", [dt.date(2026, 3, 10), dt.date(2026, 11, 2), dt.date(2026, 1, 1),
                                    pendulum.date(2026, 3, 10)])
@pytest.mark.parametrize("lookback", [1, 7, 2.0])
def test_a_date_window_start_is_the_day_dlt_re_reads_from(stored, lookback):
    plan = plan_window(stored, dt.datetime(2030, 1, 1, tzinfo=timezone.utc), lookback)
    assert plan.window_start == _dlt_start(stored, lookback)


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("stored_moment,now", [
    ((2026, 12, 1, 12), dt.datetime(2026, 10, 20, 12, tzinfo=timezone.utc)),   # clamp lands in EDT
    ((2026, 4, 1, 12), dt.datetime(2026, 3, 1, 12, tzinfo=timezone.utc)),      # clamp lands in EST
    ((2026, 12, 1, 12), dt.datetime(2026, 11, 1, 5, 30, tzinfo=timezone.utc)),  # just before the fall change
    ((2026, 12, 1, 12), dt.datetime(2026, 11, 1, 6, 30, tzinfo=timezone.utc)),  # just after it
    ((2026, 12, 1, 12), dt.datetime(2026, 3, 8, 6, 30, tzinfo=timezone.utc)),   # before the spring change
    ((2026, 12, 1, 12), dt.datetime(2026, 3, 8, 7, 30, tzinfo=timezone.utc)),   # after it
    ((2026, 12, 1, 12), dt.datetime(2026, 5, 1, 12, 0, 0, 123456, tzinfo=timezone.utc)),
])
def test_the_cap_lands_on_now_as_an_instant(kind, stored_moment, now):
    stored = _datetimes(*stored_moment)[kind]
    plan = plan_window(stored, now, None, cap_now=True)
    assert plan.was_clamped
    assert _instant(plan.clamped) == _instant(now)
    assert type(plan.clamped) is type(stored)
    assert plan.clamped.tzinfo == stored.tzinfo


@pytest.mark.parametrize("kind", KINDS)
def test_the_cap_then_look_back_is_an_instant_from_now(kind):
    stored = _datetimes(2026, 12, 1, 12)[kind]
    now = dt.datetime(2026, 11, 3, 12, tzinfo=timezone.utc)
    plan = plan_window(stored, now, 7, cap_now=True)
    assert _instant(plan.window_start) == _instant(now) - dt.timedelta(days=7)


# ----------------------------------------- a date takes whole days only


@pytest.mark.parametrize("stored", [dt.date(2026, 3, 10), pendulum.date(2026, 3, 10)])
def test_a_fractional_look_back_on_a_date_is_refused(stored):
    with pytest.raises(ValueError, match="whole number of days"):
        plan_window(stored, dt.datetime(2030, 1, 1, tzinfo=timezone.utc), 1.5)


def test_a_whole_float_look_back_on_a_date_is_accepted():
    plan = plan_window(dt.date(2026, 3, 10), dt.datetime(2030, 1, 1, tzinfo=timezone.utc), 2.0)
    assert plan.window_start == dt.date(2026, 3, 8)


def test_a_fractional_look_back_on_a_datetime_is_accepted():
    plan = plan_window(dt.datetime(2026, 3, 10, 12), dt.datetime(2030, 1, 1, tzinfo=timezone.utc), 1.5)
    assert plan.window_start == dt.datetime(2026, 3, 9)
