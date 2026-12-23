"""Index unresolved evidence in a digest, without editing the research or the frozen report."""
from collections import Counter, defaultdict
import re

from titan.pipeline.session_evidence import digest


def _known(value):
    return isinstance(value, str) and bool(re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", value))


def _key(row, technical=False):
    if technical:
        # Only the generated final observation timestamp may move. Compare typed bars separately.
        row = dict(row, event_summary=re.sub(
            r" Observed \d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?[+-]\d{2}:\d{2}\.$",
            "", row["event_summary"]))
    sec = row["security"]
    return digest([row.get(k) for k in ("source", "source_record_id", "public_time", "attachment",
                                        "lineage_id", "event_summary", "exact_unanswered_question")]
                  + [sec.get(k) for k in ("exchange", "ticker", "series", "isin", "issuer_name")])


def _index(rows):
    result = {r["pending_id"]: r for r in rows}
    if not all(result) or len(result) != len(rows):
        raise ValueError("Ambiguous pending ID")
    return result


def _make(report, research, session):
    live = _index([r.model_dump(mode="json") for r in report.pending_items])
    prior = _index(research.get("carried_open", []))
    integrated = research.get("status") == "INTEGRATED"
    work = research["current_worklist"] if integrated else {}
    reused = work.get("reused_ids", [])
    required = work.get("review_required", {k: ["pending"] for k in live})
    if (len(set(reused)) != len(reused) or set(reused) & (required.keys() | prior.keys())
            or (set(reused) | required.keys()) != live.keys()):
        raise ValueError("Incomplete current accounting")
    signals = {o.signal_id: o for o in report.momentum_scan.observations} if report.momentum_scan else {}
    old_signals = research.get("parent_signals", {})
    aliases = work.get("deal_review_aliases", {}) if integrated else research.get("parent_deal_links", {})
    if (not aliases.keys() <= required.keys() or not set(aliases.values()) <= prior.keys()
            or set(aliases.values()) & live.keys() or len(set(aliases.values())) != len(aliases)):
        raise ValueError("Invalid deal mapping")
    links = defaultdict(list)
    records = {}
    for pid in required:
        row = live[pid]
        source, sec = row["source"], row["security"]
        key = aliases.get(pid, pid)
        if key in records:
            raise ValueError("Ambiguous review key")
        record = {"id": key, "current": pid, "source_key": _key(row, row["event_id"] in signals), "related": [],
                  "identity_hold": not _known(sec.get("isin")), "state": "PENDING"}
        if row["event_id"] in signals:
            if source in ("BSE_ANNOUNCEMENTS", "NSE_BULK_BLOCK_DEALS"):
                raise ValueError("Ambiguous signal")
            if required[pid] == ["check access"] and pid in work.get("access_only_ids", []):
                record["group"] = "Access only"
                snap = (session.get("access_only") or {}).get(pid, {})
                if (session.get("status") == "COMPARED" and snap.get("unchanged") is True
                        and sec["exchange"] == "NSE" and not record["identity_hold"]
                        and re.fullmatch("[0-9a-f]{64}", snap.get("sha", ""))):
                    record["state"] = "UNCHANGED_SNAPSHOT_ONLY"
            else:
                record["group"] = "Market and linked events"
        elif source in ("BSE_ANNOUNCEMENTS", "NSE_BULK_BLOCK_DEALS"):
            record["group"] = "Company filing" if source == "BSE_ANNOUNCEMENTS" else "Ownership"
            if not record["identity_hold"]:
                links[sec["isin"]].append(pid)
        else:
            record["group"] = "Other"
        records[key] = record
    for record in records.values():
        if record["group"] in ("Market and linked events", "Access only"):
            sec = live[record["current"]]["security"]
            record["related"] = sorted(links.get(sec["isin"], []))
            if record["related"]:
                record.update(group="Market and linked events", state="PENDING")
    for pid, row in prior.items():
        key = pid
        if pid in records:
            record = records[pid]
            current = live[record["current"]]
            # Only the independently checked deal alias may bridge an unresolved listing.
            if record["current"] in aliases:
                if (row["source"] != "NSE_BULK_BLOCK_DEALS" or current["source"] != row["source"]
                        or row["source_record_id"] != current["source_record_id"]
                        or row["security"]["ticker"] != current["security"]["ticker"]
                        or not record["identity_hold"]):
                    raise ValueError("Deal reference mismatch")
                record["parent"] = pid
                continue
            same_signal = row["event_id"] not in old_signals and current["event_id"] not in signals
            if row["event_id"] in old_signals and current["event_id"] in signals:
                same_signal = (current["event_id"] == row["event_id"] and
                               digest(signals[current["event_id"]].model_dump(mode="json"))
                               == old_signals[row["event_id"]])
            sec = row["security"]
            same_unresolved_deal = (
                row["source"] == "NSE_BULK_BLOCK_DEALS" and sec["exchange"] == "NSE"
                and sec["ticker"] and sec["ticker"] != "UNKNOWN"
                and sec["isin"] == "UNRESOLVED:" + sec["ticker"] and sec["series"] == "UNKNOWN"
                and all(re.fullmatch(r"\d{4}-\d{2}-\d{2}/(?:bulk|block)_deals/\d+", ref)
                        for ref in (row["source_record_id"] or "").split("|")))
            if (same_signal and record["source_key"] == _key(row, row["event_id"] in old_signals)
                    and current["source_record_id"]
                    and (not record["identity_hold"] or same_unresolved_deal)):
                record["parent"] = pid
                continue
            key = "parent/" + pid
        if key in records:
            raise ValueError("Parent collision")
        records[key] = {"id": key, "parent": pid, "source_key": _key(row, row["event_id"] in signals), "group": "Parent only",
                        "state": "PENDING", "identity_hold": not _known(row["security"].get("isin")),
                        "related": []}
    if ({r.get("parent") for r in records.values() if "parent" in r} != prior.keys()
            or {r.get("current") for r in records.values() if "current" in r} != required.keys()):
        raise ValueError("Unaccounted source")
    return {"status": "INDEXED", "parent_status": research.get("status", "NO_PARENT_INPUT"),
            "current_count": len(live), "prior_open": len(prior), "prior_evidence_only": len(reused),
            "review_count": len(records), "groups": dict(Counter(i["group"] for i in records.values())),
            "related_count": sum(len(i["related"]) for i in records.values()), "records": list(records.values())}


def register(report, research, session):
    """Every link points to a current ID. The parent and current namespaces stay distinct."""
    result = {"access_clearance": False, "forecast_credit": False, "decisions_issued": 0,
              "scope": "Pending source index only. Same ISIN links are context, never an event merger."}
    try:
        result.update(_make(report, research or {}, session or {}))
    except (ValueError, AttributeError, KeyError, TypeError, OverflowError, RecursionError):
        result.update(status="HELD", retain_all_pending=True)
    return result
