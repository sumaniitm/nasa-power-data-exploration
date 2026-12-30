import datetime as dt

from api import periods as P


def test_today_in_ist_rolls_over_before_utc():
    # 19:00 UTC on 30 Nov is 00:30 IST on 1 Dec
    now = dt.datetime(2026, 11, 30, 19, 0, tzinfo=dt.timezone.utc)
    assert P.today_in("Asia/Kolkata", now) == dt.date(2026, 12, 1)
    assert P.today_in("UTC", now) == dt.date(2026, 11, 30)


def test_current_period_normal_and_fallback():
    assert P.current_period(dt.date(2026, 12, 18), dt.date(2026, 12, 17)) == P.CurrentPeriod(dt.date(2026, 12, 1), False)
    # 1 Dec, newest data still 30 Nov -> show November, flagged
    assert P.current_period(dt.date(2026, 12, 1), dt.date(2026, 11, 30)) == P.CurrentPeriod(dt.date(2026, 11, 1), True)
    # no data at all -> calendar month (the API then answers 404 'no data yet')
    assert P.current_period(dt.date(2026, 12, 1), None) == P.CurrentPeriod(dt.date(2026, 12, 1), False)


def test_coverage_and_labels():
    dec = dt.date(2026, 12, 1)
    assert P.coverage(dec, 17, dt.date(2026, 12, 17)) == (dec, dt.date(2026, 12, 17))
    assert P.coverage_label(dec, 17, dt.date(2026, 12, 17)) == "1–17 Dec (17 of 31 days)"
    nov = dt.date(2026, 11, 1)
    assert P.coverage_label(nov, 30, dt.date(2026, 12, 17)) == "1–30 Nov"
    assert P.coverage_label(dt.date(2024, 2, 1), 29, dt.date(2026, 12, 17)) == "1–29 Feb"
    assert P.coverage_label(dec, 1, dt.date(2026, 12, 1)) == "1 Dec (1 of 31 days)"
    assert P.month_label(dec) == "December 2026"
    assert P.days_in_month(dt.date(2024, 2, 1)) == 29
