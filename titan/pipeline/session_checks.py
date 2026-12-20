"""Instrument-specific next-session reconciliation. Evidence stays distinct from permission."""
from collections import defaultdict
from datetime import date


def dated_snapshot(row, target):
    return (row.get("target_date") == target
            and row.get("reg1_effective_date", target) == target
            and (row.get("gsm_esm_constraints") or {}).get("effective_date", target) == target)


def target_index(rows, target):
    """A new series is a recheck, never authority to switch the original listing."""
    date.fromisoformat(target)
    index = defaultdict(list)
    for r in rows:
        snap = r.get("master_snapshot") or {}
        key = (r.get("symbol"), r.get("series"))
        if (dated_snapshot(r, target) and key == (snap.get("symbol"), snap.get("series"))
                and snap.get("isin") and (snap.get("raw_codes") or {}).get("DelFlg") == "N"):
            index[(key[0], snap["isin"])].append(r)
    return index


def review(index, symbol, isin, series):
    records = index.get((symbol, isin), [])
    if len(records) != 1:
        return ("Ambiguous target series" if records else "Missing dated instrument"), None
    row, = records
    if series != row["series"]:
        return "Series change. Obtain target listing and session terms", row
    master = row["master_snapshot"]
    if (row.get("gsm_esm_constraints") or {}).get("blockers"):
        return "Effective surveillance block. Verify session terms", row
    if master.get("session_mode") == "PERIODIC_CALL_AUCTION":
        return "Check auction timetable and eligibility separately from the normal market", row
    if master.get("blockers"):
        return "Check master restrictions and any later notices", row
    return "Recheck applicable notices, band and session status", row


def same_listing(data, sec):
    key = (sec.ticker, sec.series)
    ref = getattr(data, "master_isins", {}).get(key)
    return key not in getattr(data, "conflicts", set()) and (not ref or ref == sec.isin)

