"""Create an isolated SOP data-review pair from a completed export, without publishing a call."""
from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections import Counter, defaultdict
from pathlib import Path


def _masters(access, session, signal):
    master = access.get("master", {})
    if (access.get("target_date") != session or access.get("report_date") != signal
            or master.get("status") != "VALIDATED_DOWNLOAD" or master.get("file_date") != signal):
        return {}
    seen = defaultdict(set)
    for rec in access.get("records", []):
        m = rec.get("master_snapshot") or {}
        pair = (rec.get("symbol"), rec.get("series"))
        if (rec.get("target_date") == session and pair == (m.get("symbol"), m.get("series"))
                and m.get("raw_codes", {}).get("DelFlg") == "N"):
            seen[pair].add(m.get("isin"))
    return {k: next(iter(v)) for k, v in seen.items() if len(v) == 1}


def group_evidence(decisions, access, session, signal):
    """Retain opposing events separately. Do not count one issuer multiple times or fill slots."""
    master = _masters(access, session, signal)
    groups = {}
    unresolved = []
    for d in decisions:
        security = d["security"]
        ticker, series = security["ticker"], security["series"]
        isin = security.get("isin", "")
        proof = master.get((ticker, series)) if security["exchange"] == "NSE" else None
        if isin == "NSE:" + ticker and proof:
            isin = proof
        if not re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", isin or "") or (proof and isin != proof):
            unresolved.append(d["decision_id"])
            continue
        group = groups.setdefault(isin, {"isin": isin, "events": [], "review_required": True})
        event = {k: d.get(k) for k in ("decision_id", "event_id", "lineage_id", "verified_facts", "public_timing",
                                       "materiality_level", "materiality_denominator", "surprise_status",
                                       "strongest_opposing_case", "unresolved_evidence", "inherited_open_warnings")}
        event.update(ticker=ticker, series=series, exchange=security["exchange"],
                     read_level="Structured evidence only", source_direction=d.get("direction"),
                     access_label=(d.get("access_status") or {}).get("label") or "Unknown")
        group["events"].append(event)
    for group in groups.values():
        directions = {e["source_direction"] for e in group["events"]}
        group["opposing_directions"] = {"Bullish", "Bearish"} <= directions
    return {"issuers": list(groups.values()), "unique_issuers": len(groups), "event_count": len(decisions),
            "unresolved_decision_ids": unresolved}


def compact_review(digest, access):
    """Keep accounting and questions, leaving verbose source rows in the original export."""
    meta = digest["run_metadata"]
    signal = meta["price_session"]["expected"]
    scan = digest["momentum_scan"]
    if scan.get("signal_session") != signal or meta["price_session"].get("gaps"):
        raise ValueError("Price session cannot be reconciled")
    triage = digest["triage_summary"]
    accounting = triage["accounting"]
    pending = triage["pending_items"]
    if (len({p["pending_id"] for p in pending}) != len(pending)
            or len(pending) != accounting["pending_items"]
            or sum(accounting[k] for k in ("pending_items", "routine_items", "assessed_items")) != accounting["unique_items"]
            or accounting["raw_items"] < accounting["unique_items"]):
        raise ValueError("Unreconciled item counts or duplicate pending IDs")
    questions = Counter(p["exact_unanswered_question"] for p in pending)
    if any(not q or not q.strip() for q in questions):
        raise ValueError("Missing pending question")
    decisions = triage["headline_decisions"] + triage["flagged_decisions"]
    return {
        "schema_version": "TITAN_SOP_V3_REVIEW_1.0", "sop_version": digest["sop_version"],
        "forecast_eligible": False, "completeness": "PRELIMINARY",
        "reference_run": {k: meta[k] for k in ("run_id", "session_date", "price_session", "cutoff_time_ist", "watermarks")},
        "routes_as_recorded": digest["routes_coverage"], "item_accounting": accounting,
        "issuer_review": group_evidence(decisions, access, meta["session_date"], signal),
        "pending_by_source": Counter(p["source"] for p in pending),
        "pending_questions": dict(questions), "sector_map_coverage": digest["sector_map_coverage"],
        "momentum": {k: scan[k] for k in ("cutoff", "signal_session", "listing_count", "max_history", "gaps",
                                          "metric_counts", "provisional_metric_counts")},
        "market_context": {k: v for k, v in digest["market_context"].items() if k != "indices_snapshot"},
        "audit_note": "Keep the original export for per-item questions and source evidence. No forecast issued.",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("processed", type=Path)
    parser.add_argument("access_evidence", type=Path)
    parser.add_argument("review", type=Path, help="New directory for the review only")
    args = parser.parse_args()
    name = "sop_v3_latest_session_digest.json"
    recall_name = "sop_v3_recall_summary.json"
    source = (args.processed / name).read_bytes()
    recall = (args.processed / recall_name).read_bytes()
    review = compact_review(json.loads(source), json.loads(args.access_evidence.read_bytes()))
    if json.loads(recall)["latest_session_date"] != review["reference_run"]["session_date"]:
        raise ValueError("Mismatched recall summary")
    review["full_export_sha256"] = hashlib.sha256(source).hexdigest()
    args.review.mkdir(parents=True, exist_ok=False)
    (args.review / recall_name).write_bytes(recall)
    (args.review / name).write_text(json.dumps(review, allow_nan=False, ensure_ascii=False), encoding="utf-8")


if __name__ == "__main__":
    main()
