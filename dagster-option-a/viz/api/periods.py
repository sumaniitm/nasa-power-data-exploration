"""Calendar logic: what "current" means, month labels and coverage. No I/O, so it is unit-tested directly."""

from __future__ import annotations

import calendar
import datetime as dt
from dataclasses import dataclass
from zoneinfo import ZoneInfo

FIRST_MONTH = dt.date(2010, 1, 1)  # first partition of the pipeline


def today_in(tz: str, now: dt.datetime | None = None) -> dt.date:
    """Today's date in the display time zone (Asia/Kolkata by default)."""
    now = now or dt.datetime.now(dt.timezone.utc)
    return now.astimezone(ZoneInfo(tz)).date()


def month_start(d: dt.date) -> dt.date:
    return d.replace(day=1)


def days_in_month(month: dt.date) -> int:
    return calendar.monthrange(month.year, month.month)[1]


@dataclass(frozen=True)
class CurrentPeriod:
    month: dt.date          # first day of the month to show
    is_fallback: bool       # True when the calendar month has no data yet


def current_period(today: dt.date, data_through: dt.date | None) -> CurrentPeriod:
    """The calendar month of `today`, or the latest month with data if this month has none yet.

    The pipeline's newest day is usually 1-3 days behind, so on the 1st or 2nd of a month
    the new month can still be empty; then we show the previous month and say so.
    """
    this_month = month_start(today)
    if data_through is None or data_through >= this_month:
        return CurrentPeriod(this_month, False)
    return CurrentPeriod(month_start(data_through), True)


def coverage(month: dt.date, days: int, data_through: dt.date | None) -> tuple[dt.date, dt.date]:
    """First and last day covered by `days` days of data in `month`.

    Days arrive in order (the pipeline fills a month from day 1), so coverage is
    1..days; data_through caps it for the month in progress.
    """
    last = month + dt.timedelta(days=max(days, 1) - 1)
    if data_through is not None and month <= data_through < last:
        last = data_through
    return month, last


def month_label(month: dt.date) -> str:
    return month.strftime("%B %Y")


def coverage_label(month: dt.date, days: int, data_through: dt.date | None) -> str:
    """e.g. '1–17 Dec (17 of 31 days)' for a partial month, '1–31 Dec' for a complete one."""
    first, last = coverage(month, days, data_through)
    total = days_in_month(month)
    span = f"{first.day}–{last.day} {month:%b}" if last.day > 1 else f"1 {month:%b}"
    return span if days >= total else f"{span} ({days} of {total} days)"
