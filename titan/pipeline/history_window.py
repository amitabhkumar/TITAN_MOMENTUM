"""Report coverage of two consecutive MA50 windows independently of listings."""
from titan.storage.eod_history import session_window


def record_window(result, signal_day, verified):
    """File-level evidence only. Per-listing continuity and action checks still apply."""
    expected = session_window(signal_day, 51)
    for venue in ("NSE", "BSE"):
        actual = verified.get(venue, set())
        missing = [day for day in expected if day not in actual]
        count = len(expected) - len(missing)
        detail = f"{venue} MA50 crossover source sessions through {signal_day}: {count}/51"
        result.sources.append(detail)
        if count != 51 or not expected or expected[0] != signal_day:
            absent = ", ".join(map(str, missing)) or "incomplete trading calendar"
            result.gaps.append(f"{detail}. Missing {absent}")

