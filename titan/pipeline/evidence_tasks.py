"""Group pending source checks without deciding ownership or access."""
from collections import Counter, defaultdict
from datetime import datetime
import json
import re
from zoneinfo import ZoneInfo

from titan.common.calendar_gate import next_trading_day
from titan.features.restrictions import TFT_SERIES_BY_EXCHANGE
from titan.pipeline.session_evidence import digest


def _notice_index(rows, signal, cutoff):
    by_isin = defaultdict(list)
    counts = Counter(x.get("news_id") for x in rows)
    held = Counter()
    for row in rows:
        text = " ".join(row.get(k) or "" for k in ("subject", "exchange_summary"))
        if re.search(r"closure of (?:the )?trading window", row.get("subject") or "", re.I):
            continue
        if not re.search(r"\bSAST\b|insider trading|shareholding|reg(?:ulation|\.)?\s*(?:29|7)\s*\(2\)", text, re.I):
            continue
        try:
            stamp = datetime.fromisoformat(row["news_dt"])
            if not stamp.tzinfo:
                stamp = stamp.replace(tzinfo=ZoneInfo("Asia/Kolkata"))
            if stamp > cutoff or stamp.astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat() < signal:
                held["Outside window"] += 1
                continue
        except (KeyError, TypeError, ValueError):
            held["Invalid timestamp"] += 1
            continue
        if (not row.get("news_id") or counts[row["news_id"]] != 1 or
                not re.fullmatch(r"\d{6}", row.get("scrip_code") or "") or
                not re.fullmatch(r"INE[A-Z0-9]{8}[0-9]", row.get("isin") or "") or
                row.get("symbol_match") == "company_name"):
            held["Unverified notice"] += 1
            continue
        by_isin[row["isin"]].append({k: row.get(k) for k in ("news_id", "scrip_code", "news_dt", "attachment")})
    return by_isin, dict(held)


def _deal_index(deals):
    ordinals = Counter()
    index = defaultdict(dict)
    for item in deals:
        prefix = f"{item.deal_date}/{item.deal_type}"
        ordinals[prefix] += 1
        ref = f"{prefix}/{ordinals[prefix]}"
        index[(item.deal_date, item.symbol.strip().upper())][ref] = item
    return index


def _deal(item, deals, signal, leads):
    sec = item.security
    refs = (item.source_record_id or "").split("|")
    matches = deals.get((signal, sec.ticker), {})
    if not matches or len(refs) != len(matches) or set(refs) != matches.keys():
        return {"state": "SOURCE_HOLD"}
    legs, labels = [], []
    for ref in refs:
        row = matches[ref]
        ordinal = ref.split("/")[-1]
        label = (f"{row.deal_type} #{ordinal} {row.client_name} {row.side} "
                 f"{row.quantity:,} units @ {row.trade_price}")
        if (row.deal_type not in ("bulk_deals", "block_deals") or not row.client_name.strip()
                or row.side not in ("BUY", "SELL") or row.quantity <= 0):
            return {"state": "SOURCE_HOLD"}
        labels.append(label)
        legs.append({"ref": ref, "client": row.client_name, "side": row.side, "quantity": row.quantity})
    if not item.event_summary.endswith(" " + " | ".join(labels)):
        return {"state": "SOURCE_HOLD"}
    known = (sec.exchange == "NSE" and sec.series not in ("UNKNOWN", "", None)
             and re.fullmatch(r"INE[A-Z0-9]{8}[0-9]", sec.isin or ""))
    return {"state": "HOLDINGS_REQUIRED" if known else "IDENTITY_HOLD", "legs": legs,
            "notice_leads": leads.get(sec.isin, []) if known else []}


def _tasks(report, staged, register, session, rows, cutoff):
    if register["status"] != "INDEXED" or len(register["records"]) != register["review_count"]:
        raise ValueError("Incomplete register")
    signal, target = session["signal"], session["target"]
    if (signal >= target or not cutoff.tzinfo or next_trading_day(signal) != target
            or cutoff.astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat() not in (signal, target)):
        raise ValueError("Invalid window")
    live = {i.pending_id: i for i in report.pending_items}
    signals = {o.signal_id: o.evidence for o in report.momentum_scan.observations} if report.momentum_scan else {}
    if len(live) != len(report.pending_items) or (report.momentum_scan and len(signals) != len(report.momentum_scan.observations)):
        raise ValueError("Ambiguous report")
    entries, _ = getattr(staged, "nse_access_comparison", None) or ({}, {})
    alternatives = defaultdict(list)
    for k in entries:
        symbol, series, isin = json.loads(k)
        alternatives[symbol, isin].append(series)
    leads, rejected = _notice_index(rows, signal, cutoff)
    deals = _deal_index(getattr(staged, "nse_deals", []) or [])
    ids, current = set(), set()
    checks = defaultdict(list)
    technical, ownership = {}, {}
    for rec in register["records"]:
        key = rec["id"]
        if not key or key in ids:
            raise ValueError("Ambiguous ID")
        ids.add(key)
        if not rec.get("current"):
            continue
        if rec["current"] in current:
            raise ValueError("Ambiguous source")
        current.add(rec["current"])
        item = live[rec["current"]]
        sec = item.security
        if rec["group"] == "Ownership":
            if item.source != "NSE_BULK_BLOCK_DEALS":
                raise ValueError("Wrong source")
            ownership[key] = _deal(item, deals, signal, leads)
            continue
        if rec["group"] not in ("Access only", "Market and linked events"):
            continue
        ev = signals[item.event_id]
        fields = ("exchange", "ticker", "series", "isin")
        if ev.signal_session != signal or any(getattr(ev, f) != getattr(sec, f) for f in fields):
            raise ValueError("Mismatched signal")
        listing = json.dumps([sec.ticker, sec.series, sec.isin], separators=(",", ":"))
        snap = entries.get(listing) if sec.exchange == "NSE" else None
        mode = "NO_EXACT_SNAPSHOT"
        alt = []
        if snap:
            if (not re.fullmatch("[a-f0-9]{64}", snap["sha"])
                    or snap["normal_market"] not in {"Unavailable", "Unknown", "Constrained"}
                    or not isinstance(snap["open"], list)):
                raise ValueError("Invalid snapshot")
            mode = "EXACT_SNAPSHOT_ONLY"
            pending = snap["open"] or ["LIVE_STATUS_REQUIRED"]
        elif sec.exchange == "NSE":
            alt = sorted(alternatives.get((sec.ticker, sec.isin), []))
            pending = ["SERIES_CHANGE_REVIEW" if alt else "EXACT_LISTING_REQUIRED"]
        else:
            pending = ["VENUE_SESSION_REQUIRED"]
        technical[key] = {"state": mode, "snapshot_sha": snap["sha"] if snap else None,
                          "other_series_reference_only": alt,
                          "series_tft_flag": sec.series in TFT_SERIES_BY_EXCHANGE.get(sec.exchange, set()),
                          "linked": rec["related"]}
        for reason in sorted(set(pending)):
            if not isinstance(reason, str) or not reason.strip():
                raise ValueError("Missing reason")
            checks[(sec.exchange, reason)].append(key)
    return {"status": "INDEXED", "signal": signal, "target": target, "register_sha": digest(register),
            "technical": technical, "ownership": ownership, "notice_holds": rejected,
            "source_checks": [{"venue": v, "check": k, "ids": sorted(items)}
                              for (v, k), items in sorted(checks.items())]}


def evidence_tasks(report, staged, register, session, rows, cutoff):
    """Derived index only. A failed join never drops or changes the underlying review."""
    result = {"retain_all_pending": True, "access_clearance": False, "forecast_credit": False,
              "decisions_issued": 0, "scope": "Source checks only. Same-issuer notices are leads. "
              "Keep bulk and block records separate. Verify every listing individually."}
    try:
        result.update(_tasks(report, staged, register, session, rows, cutoff))
    except (KeyError, TypeError, ValueError, AttributeError, RecursionError, OverflowError, OSError, RuntimeError):
        result.update(status="HELD")
    return result
