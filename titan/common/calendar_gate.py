from __future__ import annotations

import csv
import json
import logging
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from titan.schemas.sop_v3_models import CalendarGateStatus, RunMode

logger = logging.getLogger(__name__)
IST = ZoneInfo("Asia/Kolkata")
DEFAULT_CALENDAR_DIR = Path(__file__).resolve().parents[1] / "calendars"

MODE_CUTOFF_TIMES: dict[RunMode, str] = {
    RunMode.EVENING_DISCOVERY: "22:00:00+05:30",
    RunMode.MORNING_SCAN: "08:30:00+05:30",
    RunMode.POST_MARKET_REVIEW: "16:30:00+05:30",
    RunMode.WEEKLY_REVIEW: "08:00:00+05:30",
}


def load_exchange_calendar(
    calendar_dir: Path = DEFAULT_CALENDAR_DIR,
) -> tuple[dict[str, str], set[str], list[str]]:
    """
    Load NSE/BSE holidays (YYYY-MM-DD -> description) and verified special sessions
    from canonical JSON/CSV files in titan/calendars/.

    Supports:
    - Canonical structured JSON: {"year": 2026, "holidays": [...], "special_sessions": [...], "holiday_names": {...}}
    - Flat dict JSON: {"YYYY-MM-DD": "Description"}
    - List JSON: [{"date": "YYYY-MM-DD", "description": "..."}]
    - CSV with date/session_date and description/holiday columns
    """
    holidays: dict[str, str] = {}
    special_sessions: set[str] = set()
    loaded_files: list[str] = []

    if not calendar_dir.exists():
        return holidays, special_sessions, loaded_files

    for json_file in sorted(calendar_dir.glob("*.json")):
        loaded_files.append(json_file.name)
        payload = json.loads(json_file.read_text(encoding="utf-8"))
        if isinstance(payload, dict):
            if isinstance(payload.get("holidays"), list):
                names = payload.get("holiday_names") or {}
                for dt_str in payload["holidays"]:
                    iso = str(dt_str)[:10]
                    if len(iso) == 10 and iso[4] == "-" and iso[7] == "-":
                        holidays[iso] = str(names.get(iso, "Exchange Holiday"))
            if isinstance(payload.get("special_sessions"), list):
                for dt_str in payload["special_sessions"]:
                    iso = str(dt_str)[:10]
                    if len(iso) == 10 and iso[4] == "-" and iso[7] == "-":
                        special_sessions.add(iso)
            for k, v in payload.items():
                if len(k) == 10 and k[4] == "-" and k[7] == "-":
                    holidays[k] = str(v)
        elif isinstance(payload, list):
            for row in payload:
                if isinstance(row, dict) and "date" in row:
                    holidays[str(row["date"])[:10]] = str(row.get("description", "Exchange Holiday"))

    for csv_file in sorted(calendar_dir.glob("*.csv")):
        loaded_files.append(csv_file.name)
        with csv_file.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                dt_val = (row.get("date") or row.get("session_date") or "").strip()
                if len(dt_val) >= 10:
                    holidays[dt_val[:10]] = (
                        row.get("description") or row.get("holiday") or "Exchange Holiday"
                    ).strip()

    return holidays, special_sessions, loaded_files



def _load_calendar_year_metadata(
    calendar_dir: Path = DEFAULT_CALENDAR_DIR,
) -> tuple[set[int], set[int]]:
    """Return (covered_years, provisional_years) across JSON/CSV calendar files."""
    covered_years: set[int] = set()
    provisional_years: set[int] = set()
    if not calendar_dir.exists():
        return covered_years, provisional_years

    for json_file in sorted(calendar_dir.glob("*.json")):
        payload = json.loads(json_file.read_text(encoding="utf-8"))
        if isinstance(payload, dict):
            yr_val = payload.get("year")
            if isinstance(yr_val, int):
                covered_years.add(yr_val)
                if str(payload.get("status", "")).lower() == "provisional" or payload.get("official") is False:
                    provisional_years.add(yr_val)
            for dt_str in (payload.get("holidays") or []):
                iso = str(dt_str)[:10]
                if len(iso) == 10 and iso[:4].isdigit():
                    covered_years.add(int(iso[:4]))
            for dt_str in (payload.get("special_sessions") or []):
                iso = str(dt_str)[:10]
                if len(iso) == 10 and iso[:4].isdigit():
                    covered_years.add(int(iso[:4]))
            for k in payload.keys():
                if len(k) == 10 and k[4] == "-" and k[7] == "-" and k[:4].isdigit():
                    covered_years.add(int(k[:4]))
        elif isinstance(payload, list):
            for row in payload:
                if isinstance(row, dict) and "date" in row:
                    iso = str(row["date"])[:10]
                    if len(iso) == 10 and iso[:4].isdigit():
                        covered_years.add(int(iso[:4]))

    for csv_file in sorted(calendar_dir.glob("*.csv")):
        with csv_file.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                dt_val = (row.get("date") or row.get("session_date") or "").strip()
                if len(dt_val) >= 4 and dt_val[:4].isdigit():
                    covered_years.add(int(dt_val[:4]))

    return covered_years, provisional_years


def previous_trading_day(
    session_date: str,
    calendar_dir: Path = DEFAULT_CALENDAR_DIR,
) -> str:
    """Resolve the most recent NSE/BSE trading day strictly prior to session_date."""
    holidays, special_sessions, _loaded = load_exchange_calendar(calendar_dir)
    cursor = date.fromisoformat(session_date) - timedelta(days=1)
    for _ in range(14):
        iso = cursor.isoformat()
        if (cursor.weekday() < 5 and iso not in holidays) or (iso in special_sessions):
            return iso
        cursor -= timedelta(days=1)
    return (date.fromisoformat(session_date) - timedelta(days=1)).isoformat()


def next_trading_day(
    session_date: str,
    calendar_dir: Path = DEFAULT_CALENDAR_DIR,
) -> str:
    """Resolve the next NSE/BSE trading day strictly after session_date."""
    holidays, special_sessions, _loaded = load_exchange_calendar(calendar_dir)
    cursor = date.fromisoformat(session_date) + timedelta(days=1)
    for _ in range(14):
        iso = cursor.isoformat()
        if (cursor.weekday() < 5 and iso not in holidays) or (iso in special_sessions):
            return iso
        cursor += timedelta(days=1)
    return (date.fromisoformat(session_date) + timedelta(days=1)).isoformat()


def next_trading_day(
    session_date: str,
    calendar_dir: Path = DEFAULT_CALENDAR_DIR,
) -> str:
    """Resolve the next NSE/BSE trading day strictly after session_date."""
    holidays, special_sessions, _loaded = load_exchange_calendar(calendar_dir)
    cursor = date.fromisoformat(session_date) + timedelta(days=1)
    for _ in range(14):
        iso = cursor.isoformat()
        if (cursor.weekday() < 5 and iso not in holidays) or (iso in special_sessions):
            return iso
        cursor += timedelta(days=1)
    return (date.fromisoformat(session_date) + timedelta(days=1)).isoformat()


def next_trading_day(
    session_date: str,
    calendar_dir: Path = DEFAULT_CALENDAR_DIR,
) -> str:
    """Resolve the next NSE/BSE trading day strictly after session_date."""
    holidays, special_sessions, _loaded = load_exchange_calendar(calendar_dir)
    cursor = date.fromisoformat(session_date) + timedelta(days=1)
    for _ in range(14):
        iso = cursor.isoformat()
        if (cursor.weekday() < 5 and iso not in holidays) or (iso in special_sessions):
            return iso
        cursor += timedelta(days=1)
    return (date.fromisoformat(session_date) + timedelta(days=1)).isoformat()


def next_trading_day(
    session_date: str,
    calendar_dir: Path = DEFAULT_CALENDAR_DIR,
) -> str:
    """Resolve the next NSE/BSE trading day strictly after session_date."""
    holidays, special_sessions, _loaded = load_exchange_calendar(calendar_dir)
    cursor = date.fromisoformat(session_date) + timedelta(days=1)
    for _ in range(14):
        iso = cursor.isoformat()
        if (cursor.weekday() < 5 and iso not in holidays) or (iso in special_sessions):
            return iso
        cursor += timedelta(days=1)
    return (date.fromisoformat(session_date) + timedelta(days=1)).isoformat()


def load_exchange_holidays(
    calendar_dir: Path = DEFAULT_CALENDAR_DIR,
) -> tuple[dict[str, str], list[str]]:
    """Backward-compatible helper returning (holidays_map, loaded_files)."""
    holidays, _special, loaded_files = load_exchange_calendar(calendar_dir)
    return holidays, loaded_files


def evaluate_calendar_gate(
    mode: RunMode,
    session_date: str | None = None,
    *,
    is_special_session: bool = False,
    special_session_trigger_verified: bool = False,
    explicit_cutoff_ist: str | None = None,
    calendar_dir: Path = DEFAULT_CALENDAR_DIR,
) -> CalendarGateStatus:
    """SOP-02: Verify exchange calendar, trading session eligibility, and special-session trigger before scanning."""
    now_ist = datetime.now(IST)
    target_dt = date.fromisoformat(session_date) if session_date else now_ist.date()
    iso_date = target_dt.isoformat()

    holidays, special_sessions, loaded_files = load_exchange_calendar(calendar_dir)
    is_weekend = target_dt.weekday() >= 5
    holiday_desc = holidays.get(iso_date)

    # Verified special session declared in the canonical official exchange calendar
    calendar_verified_special = iso_date in special_sessions
    effective_special = is_special_session or calendar_verified_special
    effective_special_verified = (
        special_session_trigger_verified if is_special_session else calendar_verified_special
    )

    is_regular_trading = (not is_weekend) and (holiday_desc is None)
    is_trading_day = is_regular_trading or (effective_special and effective_special_verified)

    if explicit_cutoff_ist:
        cutoff_ist = explicit_cutoff_ist
    elif mode in MODE_CUTOFF_TIMES:
        cutoff_ist = f"{iso_date}T{MODE_CUTOFF_TIMES[mode]}"
    else:
        cutoff_ist = now_ist.isoformat()

    covered_years, provisional_years = _load_calendar_year_metadata(calendar_dir)
    year_uncovered = bool(loaded_files) and (target_dt.year not in covered_years)
    year_provisional = target_dt.year in provisional_years

    notes_parts: list[str] = []
    if loaded_files:
        notes_parts.append(f"Calendar files checked: {', '.join(loaded_files)}")
    else:
        notes_parts.append("Weekday/weekend calendar checked (no custom holiday JSON/CSV loaded yet)")

    if year_uncovered:
        msg = f"UNVERIFIED YEAR {target_dt.year}: No official NSE/BSE calendar file loaded (SOP-02 disclosure)"
        logger.warning("%s", msg)
        notes_parts.append(msg)
    elif year_provisional:
        msg = f"PROVISIONAL {target_dt.year} calendar in use; replace once official NSE/BSE circular is published (SOP-02 disclosure)"
        logger.warning("%s", msg)
        notes_parts.append(msg)

    if effective_special and effective_special_verified:
        notes_parts.append("Special session verified trigger active")
    elif effective_special and not effective_special_verified:
        notes_parts.append("Special session flagged but trigger unverified (fail-closed)")
    elif holiday_desc:
        notes_parts.append(f"Non-trading holiday: {holiday_desc}")
    elif is_weekend:
        notes_parts.append(f"Weekend ({target_dt.strftime('%A')})")
    else:
        notes_parts.append("Regular NSE/BSE trading session")

    return CalendarGateStatus(
        session_date=iso_date,
        is_trading_day=is_trading_day,
        is_special_session=effective_special,
        special_session_trigger_verified=effective_special_verified,
        exchange_calendar_checked=not year_uncovered,
        start_time_ist=now_ist.isoformat(),
        cutoff_time_ist=cutoff_ist,
        completion_time_ist=None,
        notes="; ".join(notes_parts),
    )


def mark_completed(gate: CalendarGateStatus) -> CalendarGateStatus:
    """Stamp completion_time_ist separately from start_time_ist (SOP-02)."""
    return gate.model_copy(update={"completion_time_ist": datetime.now(IST).isoformat()})
