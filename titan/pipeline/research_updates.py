"""Read a private, immutable review of the verified evening parent.

This changes only the research worklist. The source report, decisions, access,
route coverage, scoring, forecast accounting and outcome ledger are never edited.
"""
from __future__ import annotations

import gzip
import hashlib
import io
import json
import logging
import re
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal

from titan.pipeline.morning import parent_frozen_by_cutoff
from titan.schemas.sop_v3_models import RunMode

LOG = logging.getLogger(__name__)
MAX_BYTES = 32 * 1024 * 1024
HASH = r"[a-f0-9]{64}"


def _check(ok, reason):
    if not ok:
        raise ValueError(reason)


def _distinct(pairs):
    out = dict(pairs)
    _check(len(out) == len(pairs), "duplicate key")
    return out


def _index(items, key):
    out = {key(i): i for i in items}
    _check(len(out) == len(items) and all(out), "ambiguous identity")
    return out


def _time(value):
    stamp = datetime.fromisoformat(value)
    _check(stamp.utcoffset() is not None, "missing timezone")
    return stamp


def _obs(report):
    return _index(report.momentum_scan.observations, lambda o: o.signal_id) if report.momentum_scan else {}


def _validated(doc, parent, receipt, published, target):
    _check(doc["mode"] == "SUPPLEMENT" and doc["version"] == "TITAN MOMENTUM SOP V3.0 Revision 1"
           and doc["signal"] == parent.calendar_gate.session_date and doc["target"] == target
           and doc["run_id"] and doc["parent"]["production"]["json_receipt"]["json_sha256"] == receipt.json_sha256
           and doc["parent"]["production"]["json_receipt"]["artifact_basename"] == receipt.artifact_basename,
           "review scope")
    _check(all(doc[k] is False for k in ("forecast_created", "forecast_credit", "prior_forecasts_modified"))
           and all(doc[k] == [] for k in ("headline", "flagged", "selections")), "research only")
    recorded = _time(doc["recorded_ist"])
    issued = _time(receipt.verified_at_ist)
    _check(issued <= recorded <= published, "review chronology")
    original = _index(parent.pending_items, lambda p: p.pending_id)
    rows = doc["research_updates"]["changes"]
    reviews = _index(rows, lambda x: x["parent_pending_id"])
    _index(rows, lambda x: x["decision_id"])
    _check(reviews.keys() == original.keys() and len(rows) == parent.accounting.pending_items, "incomplete review")
    observations = _obs(parent)
    for pid, x in reviews.items():
        p = original[pid]
        s = p.security
        _check((x["parent_decision_id"], x["event_id"], x["lineage_id"], x["record_id"],
                x["issuer"], x["venue"], x["symbol"], x["original_series"], x["original_isin"],
                x["question"], x["why"], x["public_time"], x["signal_date"]) ==
               (p.decision_id, p.event_id, p.lineage_id, p.source_record_id,
                s.issuer_name, s.exchange, s.ticker, s.series, s.isin, p.exact_unanswered_question,
                p.why_it_matters, p.public_time, doc["signal"]), "parent mismatch")
        _check(issued <= _time(x["reviewed_ist"]) <= recorded
               and _time(x["retrieved_ist"]) <= _time(x["reviewed_ist"])
               and re.fullmatch(HASH, x["source_sha256"])
               and all(isinstance(x[k], str) and x[k].strip() for k in (
                   "decision_id", "source_url", "evidence", "next_check", "mechanism", "countercase",
                   "invalidation_or_proof", "comparison"))
               and x["forecast_credit"] == "False" and x["holding_confirmed"] == "False", "review evidence")
        decision = x["disposition"]
        _check(x["access"] in {"Unknown", "Constrained", "Unavailable", "No known special constraint"}
               and x["gross_delivery"] in {"True", "False"}, "access evidence")
        _check(decision in {"Pending", "Assessed", "Rejected thesis"}
               and x["placement"] == ("Rejected thesis" if decision == "Rejected thesis"
                                      else "Developing / restriction register"), "unsupported disposition")
        if decision == "Pending":
            continue
        # Ownership questions and unknown instruments cannot close through a price signal.
        obs = observations[p.event_id]
        e = obs.evidence
        _check(p.event_id == p.source_record_id == p.lineage_id and x["route"] in {"Momentum", "Hybrid"}
               and (s.isin, s.series) == (x["isin"], x["series"]) and re.fullmatch(r"IN[A-Z0-9]{10}", s.isin)
               and (e.isin, e.exchange, e.ticker, e.series, e.signal_session)
               == (s.isin, s.exchange, s.ticker, s.series, doc["signal"])
               and x["triggers"].split() == obs.model_dump(mode="json")["triggers"]
               and Decimal(x["close"]) == Decimal(str(e.close)) and str(e.volume) == x["volume"],
               "signal mismatch")
    return reviews


def _changes(staged, unmatched):
    """Never treat unavailable disclosure evidence as proof of no change."""
    flags = defaultdict(set)
    if staged is None:
        flags["*"].add("missing inputs")
        return flags
    if staged.bse_announcement_evidence.get("status") not in {"VERIFIED_ZERO", "VERIFIED_EXPORT"}:
        flags["*"].add("unverified disclosure window")
    for row in staged.bse_announcements:
        code = str(row.get("SCRIP_CD") or "").strip()
        sec = staged.bse_announcement_listings.get(code)
        if sec and re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", sec.isin or ""):
            flags[sec.isin].add("filing")
            continue
        news = str(row.get("NEWSID") or "").strip()
        if (staged.bse_announcement_evidence.get("status") != "VERIFIED_EXPORT"
                or not re.fullmatch(r"\d{6}", code)
                or not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", news)):
            flags["*"].add("unverified filing identity")
            continue
        # An unlinked notice is a separate unresolved question. Keep a global
        # decision hold without asserting that every issuer made this filing.
        name = str(row.get("SLONGNAME") or "").strip()
        unmatched.append({"scrip_code": code, "news_id": news, "issuer": name})
        flags[code].add("possible filing")
        if name and _company(name):
            flags["issuer:" + _company(name)].add("possible filing")
    for row in staged.ca_events:
        keys = {k.strip().lower(): str(v or "").strip() for k, v in row.items()}
        # Corporate actions can be reported with the previous ISIN.
        identifiers = {keys.get(k) for k in ("isin", "symbol", "ticker")} - {"", None}
        for key in identifiers or {"*"}:
            flags[key].add("corporate action")
    for trade in staged.nse_deals:
        flags[getattr(trade, "symbol", "") or "*"].add("deal")
    return flags


def _filings(doc, reviews):
    # A pre-cutoff notice recovered after the parent run may not be in the next export.
    items = doc.get("supplemental_filings", [])
    _check(isinstance(items, list) and len(items) == doc.get("supplemental_count", 0), "filing count")
    _index(items, lambda item: item["news_id"])
    for item in items:
        ids = item["pending_ids"]
        _check(isinstance(ids, list) and ids and len(set(ids)) == len(ids)
               and set(ids) <= reviews.keys()
               and item["forecast_credit"] is False and item["source"].startswith("https://")
               and item["finding"].strip() and item["basis"].strip()
               and (item["sha256"] is None or re.fullmatch(HASH, item["sha256"]))
               and _time(item["published_ist"]) <= _time(doc["cutoff"]) <= _time(doc["recorded_ist"]),
               "invalid additional filing")
    return items


def _company(name):
    return re.sub(r"(?:limited|ltd)$", "", re.sub(r"[^a-z0-9]", "", name.casefold()))


def _deal_key(p):
    # A symbol or issuer name alone never links two unresolved questions.
    if p.source != "NSE_BULK_BLOCK_DEALS" or p.security.exchange != "NSE":
        return None
    refs = (p.source_record_id or "").split("|")
    match = re.search(r"(?:bulk|block)_deals #\d+ ", p.event_summary)
    if (not match or not p.security.ticker or p.security.ticker == "UNKNOWN"
            or not all(re.fullmatch(r"\d{4}-\d{2}-\d{2}/(?:bulk|block)_deals/\d+", ref)
                       for ref in refs)):
        return None
    return p.security.ticker, p.source_record_id, p.event_summary[match.start():]


def _deal_aliases(previous, current):
    old = defaultdict(list)
    fresh = defaultdict(list)
    for group, rows in ((old, previous), (fresh, current)):
        for p in rows:
            key = _deal_key(p)
            if key:
                group[key].append(p)
    aliases = {}
    for key in old.keys() & fresh.keys():
        if len(old[key]) != 1 or len(fresh[key]) != 1:
            continue
        before, after = old[key][0], fresh[key][0]
        if (before.pending_id != after.pending_id and re.fullmatch(r"INE[A-Z0-9]{8}[0-9]", before.security.isin)
                and after.security.isin == "UNRESOLVED:" + after.security.ticker
                and after.security.series == "UNKNOWN"):
            # Both raw IDs and the new identity question survive. No security
            # fields or access labels are copied across the series transition.
            aliases[after.pending_id] = before.pending_id
    return aliases


def _worklist(parent, reviews, current, staged, filings):
    old = _index(parent.pending_items, lambda p: p.pending_id)
    previous = _obs(parent)
    fresh = _obs(current)
    unmatched = []
    flags = _changes(staged, unmatched)
    for filing in filings:
        for pid in filing["pending_ids"]:
            flags[old[pid].security.isin].add("supplemental filing")
    reused, review = [], {}
    current_rows = _index(current.pending_items, lambda p: p.pending_id)
    for pid, p in current_rows.items():
        if p.event_id not in fresh:
            flags[p.security.isin].add("other evidence")
    for pid, p in current_rows.items():
        if pid not in reviews or reviews[pid]["disposition"] == "Pending":
            review[pid] = ["new or pending"]
            continue
        x = reviews[pid]
        s = p.security
        reasons = flags["*"] | flags[s.isin] | flags[s.ticker]
        reasons |= flags["issuer:" + _company(s.issuer_name or "")]
        # Only observation time may differ. The complete typed evidence must agree.
        if (p.model_dump(exclude={"event_summary"}) != old[pid].model_dump(exclude={"event_summary"})
                or p.event_summary.rsplit(" Observed ", 1)[0] != old[pid].event_summary.rsplit(" Observed ", 1)[0]
                or fresh.get(p.event_id) != previous.get(p.event_id)):
            reasons.add("signal changed")
        access = staged.access_by_symbol_series.get((s.ticker, s.series)) if staged else None
        if (x["target_series"] != s.series or x["access_change"] or x["band_change"]
                or x["access"] != "Unknown" or x["gross_delivery"] != "False"
                or (access and (access.label.value != "Unknown" or access.tft_gross_delivery
                                or access.circuit_locked or access.asm_gsm_esm_stage or access.price_band))):
            reasons.add("check access")
        if reasons:
            review[pid] = sorted(reasons)
        else:
            reused.append(pid)
    aliases = _deal_aliases([old[k] for k in old if reviews[k]["disposition"] == "Pending"],
                            current_rows.values())
    # Keep regulatory verification open. Do not re-read an unchanged price
    # assessment solely because an independent access check remains.
    access_only = [pid for pid, reasons in review.items() if reasons == ["check access"]]
    return {"reused_ids": reused, "review_required": review, "current_pending": len(current_rows),
            "access_only_ids": access_only,
            "unmatched_filings": unmatched, "unresolved_identity_hold": bool(unmatched),
            "reuse_scope": "Prior evidence only. No trading permission or forecast credit.",
            "deal_review_aliases": aliases}


def load_parent_research(*, client, parent, raw, receipt, cutoff, target, current, staged):
    """One manifest lookup, at most one download. Fail closed without changing discovery."""
    fallback = {}
    stage = "VERIFY_PARENT"
    try:
        from titan.common.calendar_gate import previous_trading_day
        # A verified closed-day evening can carry open questions across a
        # weekend. Never import its answers as a market-session review.
        signal = previous_trading_day(target)
        evening = parent.calendar_gate.session_date
        _check(signal <= evening < target and parent.mode == RunMode.EVENING_DISCOVERY
               and parent_frozen_by_cutoff(
            parent, raw, receipt, receipt.json_file_id, cutoff), "unverified parent")
        _check(len(_index(parent.pending_items, lambda p: p.pending_id))
               == parent.accounting.pending_items, "incomplete parent")
        fallback = {"parent_run_id": parent.run_id, "parent_sha256": receipt.json_sha256,
                    "retain_all_pending": True, "access_clearance": False, "forecast_credit": False,
                    "carried_open": [p.model_dump(mode="json") for p in parent.pending_items]}
        prefix = f"sop_v3_research_{receipt.json_sha256}_"
        source = dict(parent_session=evening, target=target, read_cutoff=cutoff.isoformat(),
                      parent_file_id=receipt.json_file_id, parent_pending_count=len(parent.pending_items),
                      expected_prefix=prefix)
        fallback["review_diagnostic"] = source
        if signal != evening:
            LOG.warning("Closed-day evening %s after price session %s. Retaining pending only.", evening, signal)
            source["reason"] = "CLOSED_DAY_PARENT"
            return {"status": "NO_REVIEW", **fallback}
        stage = "INDEX_PARENT_SIGNALS"
        from titan.pipeline.session_evidence import digest
        previous = _obs(parent)
        fallback["parent_signals"] = {
            row.event_id: digest(previous[row.event_id].model_dump(mode="json"))
            for row in parent.pending_items if row.event_id in previous}
        fallback["parent_deal_links"] = _deal_aliases(parent.pending_items, current.pending_items)
        stage = "LIST_REVIEWS"
        files = [f for f in client.list_files(client.ensure_folder("processed"))
                 if f["name"].startswith(prefix)]
        source["matches"] = len(files)
        if not files:
            source["reason"] = "NO_MATCHING_REVIEW"
            LOG.warning("No matching private parent review. Retained %d pending.", len(parent.pending_items))
            return {"status": "NO_REVIEW", **fallback}
        stage = "UNIQUE_REVIEW"
        _check(len(files) == 1, "conflicting reviews")
        item = files[0]
        stage = "VERIFY_PUBLICATION_TIME"
        published = _time(item["modifiedTime"])
        _check(published <= cutoff, "review after cutoff")
        stage = "VERIFY_FILENAME"
        expected = item["name"][len(prefix):]
        _check(re.fullmatch(HASH + r"\.json\.gz", expected), "invalid name")
        stage = "DOWNLOAD_AND_DECOMPRESS"
        with gzip.GzipFile(fileobj=io.BytesIO(client.download_bytes(item["id"]))) as stream:
            content = stream.read(MAX_BYTES + 1)
        stage = "VERIFY_CHECKSUM"
        digest = hashlib.sha256(content).hexdigest()
        _check(len(content) <= MAX_BYTES and digest + ".json.gz" == expected, "review checksum")
        stage = "PARSE_JSON"
        doc = json.loads(content, object_pairs_hook=_distinct)
        stage = "VALIDATE_PARENT_AND_REVIEW"
        rows = _validated(doc, parent, receipt, published, target)
        stage = "VALIDATE_FILINGS"
        filings = _filings(doc, rows)
        stage = "BUILD_WORKLIST"
        counts = Counter(x["disposition"] for x in rows.values())
        fields = ("decision_id", "disposition", "parent_decision_id", "event_id", "reviewed_ist",
                  "evidence", "countercase", "invalidation_or_proof", "next_check")
        return {
            "status": "INTEGRATED", "scope": "Prior research only. Never grants access or forecast credit.",
            "parent_run_id": parent.run_id, "parent_sha256": receipt.json_sha256,
            "review_run_id": doc["run_id"], "source_sha256": digest, "source_file_id": item["id"],
            "available_at": published.isoformat(), "read_cutoff": cutoff.isoformat(),
            "review_diagnostic": dict(source, reason="MATCH_VERIFIED"),
            "dispositions": dict(counts), "forecast_credit": False,
            "access_clearance": False,
            "assessments": {pid: {k: x[k] for k in fields} for pid, x in rows.items()
                            if x["disposition"] != "Pending"},
            "carried_open": [p.model_dump(mode="json") for p in parent.pending_items
                             if rows[p.pending_id]["disposition"] == "Pending"],
            "supplemental_filings": filings,
            "current_worklist": _worklist(parent, rows, current, staged, filings),
        }
    except Exception as exc:
        fallback.setdefault("review_diagnostic", {})["reason"] = stage
        LOG.warning("Parent research rejected at %s (%s). Retain the complete pending queue.",
                    stage, type(exc).__name__)
        return {"status": "REJECTED", "error_type": type(exc).__name__, "retain_all_pending": True, **fallback}
