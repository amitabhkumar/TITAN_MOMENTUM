"""Read-only follow-up for processed exports. Never issue or change a decision."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from hashlib import sha256
import json
import math
import re
from zoneinfo import ZoneInfo

UTC_OFFSET = ZoneInfo("Asia/Kolkata")
PREFIX = "sop_v3_open_questions_"
HASH = r"[0-9a-f]{64}"
ISIN = r"IN[A-Z0-9]{9}[0-9]"
SERIES = {"NSE": {"EQ", "BE", "BZ", "SM", "ST", "SZ"},
          "BSE": {"A", "B", "T", "X", "XT", "Z", "ZP", "P", "M", "MT", "MS"}}


def _require(condition):
    if not condition:
        raise ValueError("Inconsistent follow-up evidence")


def _distinct(items):
    value = dict(items)
    _require(len(items) == len(value))
    return value


def _timestamp(value):
    stamp = datetime.fromisoformat(value)
    _require(stamp.utcoffset() is not None)
    return stamp


def load_questions(client, cutoff):
    """One file in the existing private processed folder. Conflicts keep the queue on hold."""
    if client is None:
        return {"status": "NO_CLIENT"}
    try:
        _require(cutoff.utcoffset() is not None)
        files = client.list_files(client.ensure_folder("processed"))
        matches = [f for f in files if f["name"].startswith(PREFIX)]
        if not matches:
            return {"status": "NO_INPUT"}
        [item] = matches
        published = _timestamp(item["modifiedTime"])
        _require(published <= cutoff)
        _require(re.fullmatch(PREFIX + HASH + r"\.json", item["name"]))
        raw = client.download_bytes(item["id"])
        digest = sha256(raw).hexdigest()
        _require(len(raw) <= 2_000_000 and item["name"] == PREFIX + digest + ".json")
        data = json.loads(raw, object_pairs_hook=_distinct)
        _require(data["schema"] == 1 and data["scope"] == "OPEN_QUESTIONS_ONLY")
        _require(re.fullmatch(HASH, data["parent_sha256"]))
        recorded = _timestamp(data["recorded_at"])
        _require(recorded <= published and type(data["count"]) is int
                 and isinstance(data["questions"], list) and data["count"] == len(data["questions"]))
        seen = set()
        questions = []
        for row in data["questions"]:
            _require(set(row) == {"id", "isin", "ticker", "kind", "source", "question", "required"})
            _require(all(isinstance(x, str) and x.strip() and len(x) <= 4096 for x in row.values()))
            _require(re.fullmatch(ISIN, row["isin"]) and row["id"] not in seen)
            _require(row["kind"] in ("Issuer", "Ownership", "Settlement"))
            seen.add(row["id"])
            questions.append(row)
        from titan.pipeline.primary_evidence import collect
        ledger = {"status": "LOADED", "sha256": digest, "parent_sha256": data["parent_sha256"],
                "recorded_at": recorded.isoformat(), "published": published.isoformat(),
                "questions": questions}
        # A source lookup failure must never erase a validated inventory.
        try:
            ledger["primary"] = collect(client, files, ledger, cutoff)
            from titan.pipeline.case_sources import independent
            independent(client, files, ledger, cutoff)
        except Exception as exc:
            ledger["primary"] = {"status": "SOURCE_HELD", "issues": [], "resolved": {},
                                 "broker_notes": [], "reason": type(exc).__name__}
        return ledger
    except Exception as exc:
        return {"status": "HELD", "reason": type(exc).__name__}


def _follow(ledger, rows, cutoff):
    """Only flag new notices. A match by ISIN is not proof of a transaction or a reply."""
    info = {k: v for k, v in ledger.items() if k != "questions"}
    if ledger["status"] != "LOADED":
        return info
    start = _timestamp(ledger["recorded_at"])
    _require(start <= _timestamp(ledger["published"]) <= cutoff)
    watch = defaultdict(list)
    for q in ledger["questions"]:
        watch[q["isin"]].append(q)
    counts = Counter(str(row.get("news_id") or "").strip().casefold() for row in rows)
    earlier = defaultdict(list)
    found = defaultdict(list)
    invalid = 0
    for row in rows:
        isin = row.get("isin")
        if isin not in watch:
            continue
        key = row.get("news_id")
        try:
            at = datetime.fromisoformat(row["news_dt"])
            if at.utcoffset() is None:
                at = at.replace(tzinfo=UTC_OFFSET)
            if at > cutoff or at.astimezone(UTC_OFFSET).date() < start.astimezone(UTC_OFFSET).date():
                continue
            _require(isinstance(key, str) and key.strip() and key == key.strip() and counts[key.casefold()] == 1 and re.fullmatch(r"\d{6}", row["scrip_code"]))
            _require(row.get("symbol_match") == "ISIN" and row.get("exchange") in SERIES)
        except (ValueError, KeyError, TypeError):
            invalid += 1
            continue
        for q in watch[isin]:
            if key.casefold() == q["source"].casefold():
                continue
            (found if at > start else earlier)[q["id"]].append(key)
    verified = ledger.get("primary") or {}
    resolved = verified.get("resolved", {})
    pending = [q for q in ledger["questions"] if q["id"] not in resolved]
    _require(len(pending) + len(resolved) == len(ledger["questions"]))
    return {**info, "pending": len(pending), "items": pending,
            "input_count": len(ledger["questions"]), "resolved_count": len(resolved),
            "new_notice_ids_by_question": dict(found), "ambiguous_rows": invalid,
            "same_day_before_registration": dict(earlier),
            "scope": "Prior questions only. Match earlier announcements by ID without treating them as new. "
                     "A notice is a lead only. No access or forecast change."}


def _partition(payload):
    register = payload["review_register"]
    _require(register["status"] == "INDEXED")
    parent = payload["triage_summary"].get("parent_research") or {}
    integrated = parent.get("status") == "INTEGRATED"
    previous = parent.get("assessments", {}) if integrated else {}
    work = parent.get("current_worklist", {}) if integrated else {}
    groups = defaultdict(list)
    ids = set()
    for row in register["records"]:
        key = row["id"]
        _require(key and key not in ids)
        ids.add(key)
        current = row.get("current")
        known = previous.get(current, {})
        reasons = set(work.get("review_required", {}).get(current, []))
        if row["group"] in ("Access only", "Market and linked events"):
            if (current == key and known.get("disposition") in ("Assessed", "Rejected thesis")
                    and reasons and not reasons.intersection({"signal changed", "new or pending"})):
                only = reasons == {"check access"} and not row["related"] and not row["identity_hold"]
                category = "access_only" if only else "prior_research_with_additional_checks"
            else:
                category = "technical_review"
        else:
            category = {"Ownership": "ownership", "Company filing": "filings",
                        "Parent only": "parent_only"}.get(row["group"], "other")
        groups[category].append(key)
    _require(len(ids) == register["review_count"])
    return {"status": "INDEXED", "record_count": len(ids), "by_check": dict(groups),
            "counts": {k: len(v) for k, v in groups.items()},
            "scope": "Review IDs include unresolved access and linked evidence. "
                     "Retain original decisions and check all changed evidence."}


def _ownership(tasks):
    """Never double count a public bulk and block overlap or net different instruments."""
    if tasks.get("status") != "INDEXED":
        return {"status": "HELD"}
    summary = {}
    for key, case in tasks["ownership"].items():
        if case["state"] != "HOLDINGS_REQUIRED":
            summary[key] = {"state": case["state"]}
            continue
        clients = defaultdict(Counter)
        seen = set()
        sessions = set()
        for leg in case["legs"]:
            ref = leg["ref"]
            _require(ref not in seen and leg["quantity"] > 0 and leg["side"] in ("BUY", "SELL"))
            seen.add(ref)
            day, rest = ref.split("/", 1)
            kind, ordinal = rest.rsplit("/", 1)
            _require(kind in ("block_deals", "bulk_deals", "BSE/bulk", "BSE/block"))
            _require(ordinal.isdigit() and int(ordinal) > 0 and datetime.fromisoformat(day).date().isoformat() == day)
            sessions.add(day)
            clients[leg["client"]][kind, leg["side"]] += leg["quantity"]
        if len(sessions) != 1:
            summary[key] = {"state": "SESSION_HOLD"}
            continue
        balances = []
        for name, amounts in clients.items():
            kinds = {k for k, _ in amounts}
            single = len(kinds) == 1
            balances.append({"name": name, "sources": sorted(kinds),
                             "reported_difference": (sum(n if side == "BUY" else -n
                                                         for (_, side), n in amounts.items())
                                                     if single else None),
                             "overlap_review": not single})
        summary[key] = {"state": case["state"], "clients": balances}
    return {"status": "INDEXED", "records": summary, "position_verified": False}



def _checked(function, *args):
    try:
        return function(*args)
    except Exception as exc:
        return {"status": "HELD", "reason": type(exc).__name__}


def review_pass(payload, ledger, cutoff):
    rows = payload.get("incoming_evidence", {}).get("bse_announcements", {}).get("rows", [])
    return {"history": _checked(_follow, ledger, rows, cutoff),
            "current": _checked(_partition, payload),
            "ownership": _checked(_ownership, payload.get("evidence_tasks", {}))}


def _number(value):
    return value is not None and not isinstance(value, bool) and math.isfinite(float(value))


def _price_check(staged, expected, venue, rows):
    """Account for staged rows once per venue, including cross-listed and held listings."""
    def identity(row):
        return (row.symbol if venue == "NSE" else row.scrip_code, row.series)

    duplicates = Counter(identity(row) for row in rows if row.session_date == expected)
    holds = getattr(staged, "momentum_holds", None) or set()
    history = getattr(staged, "momentum_by_listing", {})
    counters = Counter()
    metrics = Counter()
    exceptions = defaultdict(list)
    breadth = Counter()
    ordinary = set()
    for row in rows:
        symbol, series = identity(row)
        label = [symbol, series]
        if row.session_date != expected or row.bar.session_date != expected:
            exceptions["session"].append(label)
            continue
        if duplicates[symbol, series] != 1:
            exceptions["duplicate"].append(label)
            continue
        if (series not in SERIES[venue] or symbol.endswith(("-RE", "-RT"))
                or (venue == "NSE" and symbol in staged.etf_symbols)):
            counters["other_series_or_fund"] += 1
            continue
        if venue == "NSE":
            matches = staged.deal_listing_isins.get((expected, symbol, series), set())
            code = next(iter(matches)) if len(matches) == 1 else ""
        else:
            code = row.isin
        if not re.fullmatch(ISIN, code or ""):
            exceptions["unresolved_identity"].append(label)
            continue
        if not code.startswith("INE") or code[7:9] != "01":
            counters["outside_ordinary_isin"] += 1
            continue
        if not symbol or (venue, symbol, series) in holds:
            exceptions["quarantine"].append(label)
            continue
        volume, close = row.bar.volume, row.bar.close
        if _number(volume) and volume == 0:
            counters["no_trade"] += 1
            continue
        if not (row.validation.is_valid and _number(volume) and volume > 0
                and _number(close) and close > 0):
            exceptions["invalid_bar"].append(label)
            continue
        ev = history.get((venue, symbol, series, code, expected))
        if ev and (ev.close != close or ev.volume != volume or
                   (ev.exchange, ev.ticker, ev.series, ev.isin, ev.signal_session)
                   != (venue, symbol, series, code, expected)):
            exceptions["history_conflict"].append(label)
            continue
        ordinary.add(code)
        ref = ev.previous_close if ev else row.prev_close
        if _number(ref) and ref > 0:
            counters["with_reference"] += 1
            breadth["up" if close > ref else "down" if close < ref else "flat"] += 1
        else:
            exceptions["reference_required"].append(label)
        if ev and ev.adjustment_verified:
            for field in ("rvol20", "delivery_vs_20d_mean_ratio", "ma50",
                          "prior_high_20d", "prior_high_50d"):
                value = getattr(ev, field, None)
                if _number(value) and value >= 0:
                    metrics[field] += 1
        delivery = ev.delivery_pct if ev else None
        if delivery is None and venue == "NSE":
            delivery = getattr(row, "delivery_pct", None)
        if _number(delivery) and 0 <= delivery <= 100:
            metrics["delivery_pct"] += 1
    _require(sum(counters.values()) + sum(map(len, exceptions.values())) == len(rows))
    return ({"input": len(rows), "counts": dict(counters), "breadth": dict(breadth),
             "exceptions": dict(exceptions), "metrics": dict(metrics)}, ordinary)


def market_pass(staged, payload):
    price = payload["run_metadata"]["price_session"]
    expected = price["expected"]
    _require(isinstance(expected, str) and datetime.fromisoformat(expected).date().isoformat() == expected)
    venues, codes = {}, set()
    for venue in SERIES:
        result = _checked(_price_check, staged, expected, venue,
                          getattr(staged, venue.lower() + "_equity_rows", []))
        if isinstance(result, dict):
            venues[venue] = result
        else:
            venues[venue], seen = result
            codes.update(seen)
    incoming = payload.get("incoming_evidence", {})
    ann = incoming.get("bse_announcements", {})
    dealing = [incoming.get(name, {}).get("total_count") for name in ("bulk_deals", "block_deals")]
    measures = {}
    for field in ("rvol20", "delivery_pct", "delivery_vs_20d_mean_ratio", "ma50",
                  "prior_high_20d", "prior_high_50d"):
        measures[field] = {v: r.get("metrics", {}).get(field, 0) for v, r in venues.items()}
    routes = {
        "1": {"price_session": expected, "unique_traded_isins": len(codes),
              "load_gaps": price.get("gaps", []), "by_venue": venues},
        "2": {"adjusted_rvol20": measures["rvol20"]},
        "3": {"delivery": measures["delivery_pct"], "ratio": measures["delivery_vs_20d_mean_ratio"]},
        "4": {"ma50": measures["ma50"], "high20": measures["prior_high_20d"],
              "high50": measures["prior_high_50d"], "check_52_week_source": True},
        "5": {"unique_notices": ann.get("total_unique"),
              "capture": (ann.get("acquisition") or {}).get("status")},
        "6": {"bulk_rows": dealing[0], "block_rows": dealing[1],
              "check_holdings_pledges_and_settlement": True},
        "7": {"status": "NO_VERIFIED_FEED"},
        "8": {"membership_keys": len(payload.get("index_memberships") or {}),
              "membership_holds": len(payload.get("index_membership_holds") or []),
              "check_peer_and_global_coverage": True},
        "9": {"actions": (incoming.get("corporate_actions") or {}).get("total_count"),
              "band_changes": len((incoming.get("price_band_changes") or {}).get("records") or []),
              "restriction_scan": (incoming.get("surveillance_restrictions") or {}).get(
                  "total_securities_scanned"), "session": payload.get("nse_session_evidence", {}).get("status")},
    }
    return {"status": "OBSERVED" if all(v.get("input") for v in venues.values()) else "HELD",
            "routes": routes, "scope": "Staged coverage only. No route completion inferred. "
            "Prices use the supplied reference. Check new issues and corporate actions separately."}


def follow_up(payload, staged, ledger, cutoff):
    """Use independent, read-only passes. A failed pass can never grant clearance."""
    with ThreadPoolExecutor(max_workers=2) as pool:
        review = pool.submit(_checked, review_pass, payload, ledger or {"status": "NO_INPUT"}, cutoff)
        market = pool.submit(_checked, market_pass, staged, payload)
        review_data, market_data = review.result(), market.result()
        if market_data.get("routes"):
            from titan.pipeline.reference_checks import reconcile
            first = market_data["routes"]["1"]
            series = first["by_venue"].get("NSE", {})
            first["dated_identity"] = _checked(reconcile, staged, first["price_session"],
                                                cutoff, series.get("exceptions", {}))
        evidence = review_data.get("history", {}).get("primary", {})
        notes = evidence.get("broker_notes", [])
        if notes and "routes" in market_data:
            market_data["routes"]["7"] = {"status": "PARTIAL", "original_notes": notes,
                                           "complete_universe_verified": False}
        return {"schema": 1, "review": review_data, "market": market_data,
                "access_clearance": False, "forecast_credit": False, "decisions_issued": 0}
