"""Annual equity calendar, based on NSE/CMTR/78111 and BSE 20261222-8."""
import json
from datetime import date, datetime, timedelta

from titan.common.calendar_gate import (
    DEFAULT_CALENDAR_DIR, IST, RunMode, evaluate_calendar_gate, next_trading_day,
    previous_trading_day,
)
from titan.ingest import bse_bhavcopy, nse_reports
from titan.storage.eod_history import session_window

CLOSED = {"01-26", "03-10", "03-22", "03-26", "04-14", "04-15", "04-19", "05-17", "06-16", "10-29"}
WEEKEND = {"03-06", "05-01", "08-15", "09-04", "10-02", "10-09", "10-30", "11-14", "12-25"}


def snapshot():
    return json.loads((DEFAULT_CALENDAR_DIR / "nse_bse_2027.json").read_text())


def test_exchange_publications_and_weekends():
    cal = snapshot()
    assert cal["official"] is True and cal["status"] == "official" and cal["year"] == 2027
    assert cal["source"].endswith("/20261222-8/20261222-8.html")
    assert cal["nse_sources"][0].endswith("/CMTR78111.pdf")
    assert cal["nse_sources"][0] in nse_reports.CALENDAR_SOURCES
    assert len(cal["holidays"]) == 10
    assert set(cal["holidays"]) == set(cal["holiday_names"]) == {"2027-" + d for d in CLOSED}
    assert set(cal["weekend_holidays"]) == {"2027-" + d for d in WEEKEND}
    assert all(date.fromisoformat(day).weekday() >= 5 for day in cal["weekend_holidays"])


def test_all_equity_dates_and_rolling_history():
    holidays = set(map(date.fromisoformat, snapshot()["holidays"]))
    sessions = []
    for i in range(365):
        day = date(2027, 1, 1) + timedelta(days=i)
        regular = day.weekday() < 5 and day.isoformat()[5:] not in CLOSED
        if regular:
            sessions.append(day)
        for mode in (RunMode.MORNING_SCAN, RunMode.EVENING_DISCOVERY,
                     RunMode.POST_MARKET_REVIEW, RunMode.WEEKLY_REVIEW):
            gate = evaluate_calendar_gate(mode, str(day))
            assert gate.is_trading_day == regular and gate.exchange_calendar_checked
            assert not gate.is_special_session and "PROVISIONAL" not in gate.notes
        assert nse_reports.is_session(day) == regular
        now = datetime(day.year, day.month, day.day, 19, tzinfo=IST)
        assert bse_bhavcopy.targets(now, None, holidays, {2027}) == sessions[-1:]
        assert session_window(day, 20)[:len(sessions)] == sessions[-20:][::-1]
    assert len(sessions) == 251


def test_announced_muhurat_requires_separate_verification():
    cal = snapshot()
    pending = date(2027, 10, 29)
    assert cal["special_sessions"] == []
    assert list(cal["pending_special_sessions"]) == [str(pending)]
    assert cal["pending_special_sessions"][str(pending)]["hours_ist"] is None
    holidays, special = set(), {pending, date(2026, 11, 8)}
    bse_bhavcopy._apply_pending_sessions(cal, holidays, special)
    assert special == {date(2026, 11, 8)} and holidays == {pending}
    assert bse_bhavcopy.targets(datetime(2027, 10, 29, 21, tzinfo=IST), None,
                               holidays, {2027}, special) == [date(2027, 10, 28)]
    assert next_trading_day("2027-10-28") == "2027-11-01"


def test_cross_year_and_consecutive_holidays():
    assert previous_trading_day("2027-01-01") == "2026-12-31"
    assert next_trading_day("2026-12-31") == "2027-01-01"
    assert session_window(date(2027, 1, 1), 2) == [date(2027, 1, 1), date(2026, 12, 31)]
    assert len(session_window(date(2027, 1, 1), 20)) == 20
    assert next_trading_day("2027-04-13") == "2027-04-16"
    assert nse_reports.next_session(date(2027, 4, 16)) == date(2027, 4, 20)


def test_early_morning_uses_previous_completed_regular_session():
    cal = snapshot()
    holidays = set(map(date.fromisoformat, cal["holidays"]))
    for today, prior in (("2027-01-01", "2026-12-31"), ("2027-01-27", "2027-01-25"),
                         ("2027-04-16", "2027-04-13"), ("2027-11-01", "2027-10-28")):
        early = datetime.fromisoformat(today + "T07:28:00+05:30")
        previous = date.fromisoformat(prior)
        assert nse_reports.select_date(early)[0] == previous
        assert bse_bhavcopy.targets(early, None, holidays, {2026, 2027}) == [previous]
