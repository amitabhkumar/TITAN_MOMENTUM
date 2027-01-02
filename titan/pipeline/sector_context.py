"""Dated issuer comparisons. Index membership, historical labels and operating peers are distinct."""
from collections import Counter, defaultdict
from datetime import datetime
from math import isfinite
from statistics import median
from zoneinfo import ZoneInfo

from titan.pipeline.route_audit import turnover20, valid_price
from titan.pipeline.scan_validation import identity, same

IST = ZoneInfo("Asia/Kolkata")
WINDOWS = (1, 3, 5, 20)
SCOPE = ("Historical classifications only. Cohort medians are descriptive, not sector indices. "
         "No current classification, operating comparability, route completion or trading credit.")
BASIS = ("Same venue, series and historical basic industry. Up to three nearest prior-20-session "
         "median reported turnovers, excluding signal day. Equal-weight median of adjusted price changes.")
ERRORS = (ArithmeticError, AttributeError, LookupError, TypeError, ValueError)


def capture(history, listings, checks):
    """Keep comparable returns while the independent adjusted source book is still available."""
    try:
        book = history.reference
        if (not book or checks.get("status") != "Measured" or checks["session"] != history.signal_session
                or str(book.dates[0]) != history.signal_session):
            return {}
        dates = book.dates[:21]
        if any(d <= p for d, p in zip(dates, dates[1:])):
            return {}
        counts = Counter(r.isin for r in listings)
        rows = {}
        for r in listings:
            key = identity(r)
            tag = "/".join(key)
            audited = checks["measurements"].get(tag, {})
            if (not r.adjustment_verified or counts[r.isin] != 1 or key not in book.verified
                    or r.signal_session != history.signal_session or not valid_price(audited.get("1"), r)):
                continue
            bars = book.window(key)[:21]
            if (len(bars) < 2 or [b.day for b in bars] != list(dates[:len(bars)])
                    or not same(bars[0].close, r.close) or not same(bars[1].close, r.previous_close)
                    or not all(b.volume > 0 and 0 < b.low <= b.close <= b.high and isfinite(b.high)
                               for b in bars)):
                continue
            changes = {str(n): (bars[0].close / bars[n].close - 1) * 100 for n in WINDOWS if len(bars) > n}
            entry = dict(returns=changes)
            amounts = history.reported_values.get(key, {})
            ratio = turnover20(amounts, bars)
            # Signal-day activity cannot choose the members of the comparison group.
            if ratio is not None and same(ratio, audited.get("2", {}).get("reported_value_ratio20")):
                entry.update(prior_median_inr=median(amounts[b.day] for b in bars[1:]), ratio=ratio)
            rows[tag] = entry
        return dict(session=history.signal_session, fingerprint=checks["fingerprint"], rows=rows,
                    prior_sessions={str(n): str(dates[n]) for n in WINDOWS if n < len(dates)})
    except ERRORS as exc:
        return {"hold": type(exc).__name__}


def _summary(rows, keys, name):
    result = {"label": name, "windows": {}}
    for n in map(str, WINDOWS):
        values = [rows[k]["returns"][n] for k in keys if n in rows[k]["returns"]]
        if len(values) >= 2:
            result["windows"][n] = dict(count=len(values), median_pct=median(values),
                                        advancing=sum(v > 0 for v in values), falling=sum(v < 0 for v in values))
    return result


def build(doc, staged):
    """Expose the observed denominators separately. Never fill missing constituents from old sectors."""
    output = dict(status="UNAVAILABLE", scope=SCOPE, forecast_credit=False, trade_clearance=False)
    try:
        hist = doc.get("historical_industry") or {}
        scan = doc.get("momentum_scan") or {}
        levels = doc.get("four_levels") or {}
        members = doc.get("index_memberships") or {}
        coverage = dict(nse_equity_rows=getattr(staged, "nse_reference_count", 0),
                        nse_index_symbols=len(members), nse_memberships=sum(map(len, members.values())),
                        nse_historical_symbols=len(hist["matches"]) if hist.get("status") == "HISTORICAL_ONLY" else 0,
                        screened_listings=scan.get("listing_count", 0))
        output["coverage"] = coverage
        if not scan:
            return dict(output, reason="No fresh momentum scan")
        session = scan["signal_session"]
        checks = scan["validation"]["route_checks"]
        measured = getattr(staged, "sector_windows", None) or {}
        if (levels.get("status") != "HISTORICAL_ONLY" or session != levels.get("signal_session")
                or checks.get("status") != "Measured" or checks.get("session") != session
                or measured.get("session") != session or not checks.get("fingerprint")
                or measured.get("fingerprint") != checks["fingerprint"]):
            return dict(output, reason="Missing or unbound historical reference or price window")
        cutoff = datetime.fromisoformat(scan["cutoff"])
        available = datetime.fromisoformat(levels["available"])
        if (cutoff.utcoffset() is None or available.utcoffset() is None
                or available > cutoff or session > cutoff.astimezone(IST).date().isoformat()):
            return dict(output, reason="Reference outside the observation window")
        refreshed = levels.get("refresh") or {}
        holds = {r["isin"] for r in refreshed.get("review", {}).values() if r.get("isin")}
        rows, names = {}, {}
        groups = defaultdict(list)
        for venue, sym, series, isin in levels["listings"]:
            row = levels["by_isin"][isin]
            key = "/".join((venue, sym, series, isin))
            if key not in measured["rows"] or isin in holds:
                continue
            recorded = datetime.fromisoformat(row["recorded"])
            if (recorded.utcoffset() is None or recorded > available
                    or recorded.astimezone(IST).date().isoformat() > session):
                continue
            sector = "/".join((venue, series, row["sector_code"]))
            industry = "/".join((venue, series, row["basic_code"]))
            entry = dict(measured["rows"][key], sector=sector, industry=industry)
            for code, label in ((sector, row["sector"]), (industry, row["basic_industry"])):
                groups[code].append(key)
                names[code] = label
            rows[key] = entry
        for key, entry in rows.items():
            basis = entry.get("prior_median_inr")
            if not basis:
                continue
            candidates = [k for k in groups[entry["industry"]] if k != key and rows[k].get("prior_median_inr")]
            if candidates:
                entry["peers"] = sorted(candidates, key=lambda k: (abs(rows[k]["prior_median_inr"] - basis), k))[:3]
        coverage.update(historical_listing_links=len(levels["listings"]), comparable_listings=len(rows),
                        with_peers=sum(bool(r.get("peers")) for r in rows.values()),
                        technical_observations=len(scan["observations"]),
                        observations_with_peers=sum(bool(rows.get("/".join(s["evidence"][k]
                            for k in ("exchange", "ticker", "series", "isin")), {}).get("peers"))
                            for s in scan["observations"]))
        return dict(output, status="HISTORICAL_ONLY" if rows else "UNAVAILABLE", signal_session=session,
                    fingerprint=checks["fingerprint"], basis=BASIS, reference_sha256=levels["reference_sha256"],
                    available=levels["available"], prior_sessions=measured["prior_sessions"],
                    groups={k: _summary(rows, keys, names[k]) for k, keys in groups.items()}, listings=rows)
    except ERRORS as exc:
        return dict(output, reason="Cohort join held", error=type(exc).__name__)


def signal_contexts(doc):
    """Bind only in-scan, same-series, historical comparators to the supplemental technical review."""
    context = doc.get("sector_evidence") or {}
    result = {}
    try:
        scan = doc["momentum_scan"]
        checks = scan["validation"]["route_checks"]
        if (context.get("status") != "HISTORICAL_ONLY" or context["signal_session"] != scan["signal_session"]
                or context["fingerprint"] != checks["fingerprint"]
                or context["reference_sha256"] != doc["four_levels"]["reference_sha256"]):
            return {}
        rows, groups = context["listings"], context["groups"]
        for signal in scan["observations"]:
            e = signal["evidence"]
            ident = [e[k] for k in ("exchange", "ticker", "series", "isin")]
            tag = "/".join(ident)
            row = rows.get(tag, {})
            if not row.get("peers"):
                continue
            peers = []
            for k in row["peers"]:
                p = rows[k]
                venue, ticker, series, isin = k.split("/")
                if (p["industry"] != row["industry"] or p["sector"] != row["sector"]
                        or venue != ident[0] or series != ident[2] or isin == ident[3]):
                    raise ValueError("Comparator mismatch")
                peers.append(dict(exchange=venue, ticker=ticker, series=series, isin=isin,
                                  prior_median_inr=p["prior_median_inr"], returns=p["returns"]))
            industry, sector = groups[row["industry"]], groups[row["sector"]]
            result[signal["signal_id"]] = dict(
                session=scan["signal_session"], identity=ident, hold=False, periods=row["returns"],
                move=row["returns"]["1"], peer_set=peers, basis=BASIS, turnover_quality="Observed",
                ratio=row["ratio"], industry=industry["label"], industry_medians=industry["windows"],
                sector=sector["label"], historical_sector_medians=sector["windows"],
                reference_sha256=context["reference_sha256"])
    except ERRORS:
        return {}
    return result
