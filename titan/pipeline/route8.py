"""Route 8 research only. Read existing exchange receipts. Never infer access or index membership."""
from __future__ import annotations

import math
import re
from collections import Counter, defaultdict
from datetime import date, datetime, time
from pathlib import Path
from statistics import median
from urllib.parse import urlparse

from titan.common.calendar_gate import IST, previous_trading_day
from titan.ingest.nse_market_data import parse_indices_close_csv
from titan.ingest.prior_close import checked_price_file
from titan.pipeline.route8_state import (
    CONTEXT, EXCEPTIONS, FEED, REFERENCE_SHA, WINDOWS, digest, encode, processed, read, stamp, write,
)
from titan.pipeline.peer_results import common_basis
from titan.pipeline.peer_selection import characteristics, choose, context20, issuer
from titan.schemas.sop_v3_models import RouteStatus
from titan.storage.eod_history import session_window

W = tuple(map(str, WINDOWS))
CUES = ("policy", "commodity", "fx", "overseas", "peer_results", "sector_leadership")
BROAD = ("NIFTY 50", "NIFTY MIDCAP 100", "NIFTY SMALLCAP 100", "INDIA VIX")


BENCHMARK = {
    "Automobile and Auto Components": "Nifty Auto",
    "Chemicals": "Nifty Chemicals",
    "Consumer Durables": "Nifty Consumer Durables",
    "Fast Moving Consumer Goods": "Nifty FMCG",
    "Financial Services": "Nifty Financial Services",
    "Healthcare": "Nifty Healthcare Index",
    "Information Technology": "Nifty IT",
    "Media, Entertainment & Publication": "Nifty Media",
    "Metals & Mining": "Nifty Metal",
    "Oil, Gas & Consumable Fuels": "Nifty Oil & Gas",
    "Realty": "Nifty Realty",
}

ADDITIONAL_SECTORS = {
    "Capital Goods": "Nifty Capital Goods",
    "Construction": "Nifty Construction",
    "Consumer Services": "Nifty Consumer Services",
    "Power": "Nifty Power",
    "Services": "Nifty Commercial & Transport Services",
    "Telecommunication": "Nifty Telecommunications",
}

BENCHMARK.update(ADDITIONAL_SECTORS)
BENCHMARK.update({"Textiles": "BSE 500 Textiles", "Utilities": "BSE Utilities",
                  "Diversified": "BSE 500 Diversified", "Construction Materials": "BSE 500 Construction Materials"})
ALTERNATIVES = {"Consumer Durables": "BSE 500 Consumer Durables", "Realty": "BSE 500 Realty",
                "Oil, Gas & Consumable Fuels": "BSE Energy"}


def number(x):
    return type(x) in (int, float) and math.isfinite(x)


def positive(x):
    return number(x) and x > 0


def valid_receipt(x, cutoff):
    return (isinstance(x["url"], str) and urlparse(x["url"]).scheme == "https" and bool(urlparse(x["url"]).hostname)
            and bool(re.fullmatch("[0-9a-f]{64}", x["sha256"]))
            and stamp(x["published"]) <= stamp(x["available"]) <= cutoff)


def inputs(folder, day, cutoff, errors):
    # These are upstream evidence records, not a network fetch or an LLM assertion.
    if not (folder / FEED).exists():
        return {}
    try:
        d = read(folder / FEED)
        if d["day"] != day or stamp(d["as_of"]) > cutoff or d["retrospective_only"] is not False:
            raise ValueError("Wrong day, future or retrospective evidence")
        if not all(isinstance(d.get(k, {}), dict) for k in ("indices", "reviews", "cues", "classifications", "peer_profiles")):
            raise ValueError("Invalid Route 8 feed")
        return d
    except EXCEPTIONS as exc:
        errors.append(f"Supplement withheld. {str(exc)[:120]}")
        return {}


def index_closes(data, sessions, cutoff, feed, gaps):
    prices, evidence = {}, {}
    health = getattr(data, "history_health", {})
    for offset in (0, *WINDOWS):
        day = sessions[offset]
        dt = date.fromisoformat(day)
        close = datetime.combine(dt, time(15, 30), IST)
        values, proofs = {}, []
        if health:
            proof = health.get("receipts", {}).get(day, {}).get("indices", {})
            if proof.get("available_at") and close <= stamp(proof["available_at"]) <= cutoff:
                values.update(data.index_history.get(day, {}))
                proofs.append(proof)
        else:
            support = processed(data).parent / "eod_history" / "support"
            if (support / day).is_dir():
                try:
                    import json
                    at = (support / "available_at").read_text()
                    name = dt.strftime("ind_close_all_%d%m%Y.csv")
                    ref = json.loads((support / "sources.json").read_bytes())[day+"/"+name]
                    body = (support / day / name).read_bytes()
                    if (not close <= stamp(at) <= cutoff or digest(body) != ref["sha256"] or
                            ref["url"] != "https://nsearchives.nseindia.com/content/indices/"+name):
                        raise ValueError("Unverified archive")
                    from titan.ingest.nse_market_data import validate
                    validate(body, "indices", dt)
                    values = {k: r.close_value for k, r in parse_indices_close_csv(body).items()}
                    proofs.append(dict(sha256=ref["sha256"], available_at=at))
                except EXCEPTIONS:
                    gaps.append(f"Unverified index archive on {day}")
            folders = [data.staging_dir.parent.parent/"ingest-eod"/day,
                       processed(data).parent/"eod_history"/"NSE"/day]
            if not offset:
                folders.append(data.staging_dir)
            for folder in dict.fromkeys(folders):
                try:
                    body, at = checked_price_file(folder/"nse_market_data", dt.strftime("ind_close_all_%d%m%Y.csv"),
                                                  "indices", dt, cutoff)
                    if stamp(at) < close:
                        continue
                    h = digest(body)
                    if proofs and proofs[0]["sha256"] != h:
                        gaps.append(f"Conflicting NSE index copies on {day}")
                        values, proofs = {}, []
                        break
                    values = {k: r.close_value for k, r in parse_indices_close_csv(body).items()}
                    proofs.append(dict(sha256=h, available_at=at))
                except EXCEPTIONS:
                    continue
        for name, item in feed.get("indices", {}).get(day, {}).items():
            try:
                if (name != name.upper() or item["day"] != day or not positive(item["close"])
                        or not valid_receipt(item, stamp(feed["as_of"])) or stamp(item["available"]) < close):
                    raise ValueError("Unverified index")
                if name in values and values[name] != item["close"]:
                    values.pop(name)
                    raise ValueError("Conflicting close")
                values[name] = item["close"]
                proofs.append(dict(name=name, **item))
            except EXCEPTIONS:
                gaps.append(f"Withheld supplemental close for {name} on {day}")
        prices[day] = {k: v for k, v in values.items() if positive(v)}
        evidence[day] = proofs
    return prices, evidence


def index_windows(prices, sessions):
    out = {}
    for name, last in prices[sessions[0]].items():
        prior = [prices[sessions[n]].get(name) for n in WINDOWS]
        if not all(positive(v) for v in prior[:3]):
            continue
        out[name] = dict(inputs=[last, *prior],
                         pct={k: 100 * (last/v - 1) for k, v in zip(W, prior) if positive(v)})
    return out


def sector(path, indices):
    if path[5] == "Banks":
        return "Nifty Bank"
    if (path[6] == "IN010203001" and path[5] == path[7] == "Cement & Cement Products"
            and "NIFTY CEMENT" in indices):
        return "Nifty Cement"
    name = BENCHMARK.get(path[3], "")
    if name.upper() in indices:
        return name
    return ALTERNATIVES.get(path[3], name)


def amounts(data, day):
    result = {}
    for r in data.nse_equity_rows:
        if r.bar.session_date == day and positive(r.turnover_lacs):
            result["NSE", r.symbol, r.series] = r.turnover_lacs * 100000
    for r in data.bse_equity_rows:
        if r.bar.session_date == day and positive(r.turnover_value):
            result["BSE", r.scrip_code, r.series] = r.turnover_value
    return result


def nearby(stock, names, universe):
    return list(choose(stock, names, universe))


def required_windows(row):
    if not row or not 1 <= len(row["peers"]) <= 3:
        return False
    return all(all(number(v.get(k)) for k in W[:3]) for v in
               [row["sector_excess_pp"], row["nifty50_excess_pp"],
                *(peer["excess_pp"] for peer in row["peers"].values())])


def excess(stock, other):
    return {k: stock[k]-other[k] for k in W if k in stock and k in other} if other else {}


def comparisons(data, scan, sessions, indices):
    universe, basic, forest = {}, defaultdict(list), []
    counts = Counter(r.isin for r in scan.listings)
    day = sessions[0]
    traded = amounts(data, day)
    for r in scan.listings:
        i = r.isin
        key = (r.exchange, r.ticker, r.series)
        pct = data.route8_returns.get((*key, i), {})
        limited = getattr(data, "route8_limited", {}).get((*key, i)) if not r.adjustment_verified else None
        if limited:
            pct = limited["pct"]
        if (r.signal_session != day or (not r.adjustment_verified and not limited) or counts[i] != 1 or
                i not in data.route8_ref or not all(number(pct.get(k)) for k in W[:3])):
            continue
        pct = {k: v for k, v in pct.items() if number(v)}
        path = data.route8_ref[i]
        universe[i] = dict(listing=list(key), pct=pct, path=path, amount=traded.get(key),
                           facts=getattr(data, 'peer_facts', {}).get(i, {}))
        if limited:
            universe[i]["action_free_from"] = limited["floor"]
            continue  # Subject only. Never add restricted observations to the peer pool.
        basic[path[6]].append(i)
        if path[3] == "Forest Materials":
            forest.append(i)
    result = {}
    broad = indices.get("NIFTY 50", {}).get("pct")
    for i, own in universe.items():
        path, stock = own["path"], own["pct"]
        name = sector(path, indices)
        benchmark = indices.get(name.upper(), {}).get("pct")
        selection = choose(i, basic[path[6]], universe)
        peers = {p: universe[p] for p in selection}
        controls = {}
        if path[3] == "Forest Materials" and "action_free_from" not in own:
            others = {issuer(p): p for p in sorted(forest) if issuer(p) != issuer(i)}
            if len(others) >= 3:
                controls = {p: universe[p]["pct"] for p in others.values()}
                name = "Forest Materials, other issuers' median (not an index)"
        # Optional context is separate from the reviewed primary comparison and its key.
        extra = context20(i, basic[path[6]], universe, selection)
        key = digest(encode([day, i, own, name, benchmark, broad, peers, controls, selection, "peer-selection-r25"]))
        if controls:
            benchmark = {k: median(v[k] for v in controls.values()) for k in W
                         if all(k in v for v in controls.values())}
        result[i] = dict(key=key, day=day, listing=own["listing"], path=path, stock=stock,
                         sector=name, sector_pct=benchmark, sector_excess_pp=excess(stock, benchmark),
                         group_isins=list(controls), nifty50_pct=broad, nifty50_excess_pp=excess(stock, broad),
                         context20=extra, action_free_from=own.get("action_free_from"),
                         selection=selection, peers={p: dict(listing=v["listing"], pct=v["pct"], excess_pp=excess(stock, v["pct"]))
                                for p, v in peers.items()})
    return result


def check_review(x, isin, row, feed):
    """A screen is never an operating conclusion. Bind a review to one exact price comparison."""
    try:
        at = stamp(feed["as_of"])
        if (x["key"] != row["key"] or x["isin"] != isin or x["day"] != row["day"]
                or not x["reason"].strip() or not valid_receipt(x, at)):
            return False
        if x["decision"] == "withhold":
            return bool(x["reopen_on"].strip())
        if row.get("action_free_from"):
            return False  # Short-window observations do not clear the adjustment hold.
        if x["decision"] != "reviewed" or not x["company_vs_sector"].strip() or not required_windows(row):
            return False
        subjects = x["results"]
        peers = row["peers"]
        if (set(subjects) != {isin, *peers} or not common_basis(subjects) or not 1 <= len(peers) <= 3
                or len({issuer(k) for k in (isin, *peers)}) != 1 + len(peers)):
            return False
        if any(not str(k).strip() for k in peers):
            return False
        end = date.fromisoformat(x["quarter_end"])
        return (end <= date.fromisoformat(row["day"]) and x["period_confirmed"] is True
                and len({v["basis"] for v in subjects.values()}) == 1
                and all(v["isin"] == k and v["quarter_end"] == str(end) and v["currency_unit"] == "INR crore"
                        and v["basis"] in ("Standalone", "Consolidated") and v["fit"].strip()
                        and number(v["sales"]) and number(v["net"]) and valid_receipt(v, stamp(x["available"]))
                        and stamp(v["published"]).date() >= end for k, v in subjects.items()))
    except EXCEPTIONS:
        return False


def check_cues(feed, day, cutoff, gaps):
    start = stamp(day+"T00:00:00+05:30")
    accepted = {}
    for k in CUES:
        try:
            x = feed["cues"][k]
            if (valid_receipt(x, stamp(feed["as_of"])) and x["scope"].strip() and x["finding"].strip()
                    and stamp(x["from"]) <= start and start <= stamp(x["through"]) <= stamp(x["available"])
                    and x["continuous"] is True):
                accepted[k] = x
        except EXCEPTIONS:
            continue
    end = min((stamp(x["through"]) for x in accepted.values()), default=None)
    if len(accepted) != len(CUES):
        gaps.append("Missing source coverage for " + ", ".join(k for k in CUES if k not in accepted))
        return accepted, None
    if end < cutoff:
        gaps.append("Source window ended early")
    return accepted, end.isoformat()


def attested_changes(data, feed, cutoff, gaps):
    """Carry unchanged paths only with dated exchange coverage from the pinned reference."""
    if "classification_delta" not in feed:
        return {}, set()
    try:
        base = stamp(data.route8_ref_time)
        evidence = feed["classification_delta"]
        coverage, changed = {}, set()
        for venue, domain in (("NSE", "nseindia.com"), ("BSE", "bseindia.com")):
            x = evidence[venue]
            host = (urlparse(x["url"]).hostname or "").lower()
            raw = x["report"]
            if (not (host == domain or host.endswith("." + domain)) or raw["venue"] != venue
                    or not valid_receipt(x, stamp(feed["as_of"])) or x["sha256"] != digest(encode(raw))
                    or raw["reference_sha256"] != REFERENCE_SHA
                    or raw["scope"] != "All reference ISINs" or raw["continuous"] is not True
                    or not stamp(raw["from"]) <= base <= cutoff <= stamp(raw["through"]) <= stamp(x["available"])
                    or not isinstance(raw["changed"], list)
                    or not all(re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", i) for i in raw["changed"])
                    or raw["count"] != len(set(raw["changed"])) or len(raw["changed"]) != raw["count"]):
                raise ValueError("Incomplete or mismatched industry history")
            coverage[venue] = x["sha256"]
            changed.update(raw["changed"])
        current = {i: dict(reference=REFERENCE_SHA, unchanged=coverage) for i in data.route8_ref
                   if i not in changed and i not in getattr(data, "route8_additions", {}).get("rows", {})}
        return current, changed
    except EXCEPTIONS:
        gaps.append("Unverified industry change records. Individual checks retained.")
        return {}, set()


def current_paths(data, day, feed, cutoff, gaps):
    """Use validated live profiles or a dated independent attestation of the same taxonomy path."""
    current, changed = attested_changes(data, feed, cutoff, gaps)
    for i in changed & data.route8_ref.keys():
        data.route8_ref.pop(i)
        gaps.append(f"{i} changed industry needs review")
    blob = getattr(data, "classification_blob", None)
    blob_sha = digest(blob) if blob else None
    for i, path in data.route8_ref.items():
        v = getattr(data, "classifications", {}).get(i, {})
        try:
            if (getattr(data, "classification_blob", None) and
                    [v[k] for k in ("macro", "sector", "industry", "basic_industry")] == path[1::2]
                    and stamp(day+"T00:00:00+05:30") <= stamp(v["observed"]) <= stamp(data.classification_time) <= cutoff
                    and v.get("classification_state") in ("Verified", "Accepted")):
                current[i] = dict(master_sha256=blob_sha, observed=v["observed"])
        except EXCEPTIONS:
            continue
    for i, v in feed.get("classifications", {}).items():
        try:
            host = (urlparse(v["url"]).hostname or "").lower()
            domain = {"NSE": "nseindia.com", "BSE": "bseindia.com"}[v["exchange"]]
            if (not (host == domain or host.endswith("." + domain)) or not valid_receipt(v, stamp(feed["as_of"])) or v["day"] != day or v["isin"] != i
                    or v["exchange"] not in ("NSE", "BSE") or v["verified"] is not True):
                raise ValueError("Missing classification receipt")
            if (v["path"] != data.route8_ref.get(i)
                    or stamp(v["available"]) < stamp(day+"T00:00:00+05:30")):
                data.route8_ref.pop(i, None)
                current.pop(i, None)
                raise ValueError("Changed classification needs separate review")
            current[i] = v
        except EXCEPTIONS:
            gaps.append(f"Unverified or conflicting path for {i}")
    return current


def run(data, triage, scheduled, cutoff):
    scan = triage.momentum_scan
    day = scan.signal_session
    sessions = [str(d) for d in session_window(date.fromisoformat(day))]
    expected = (previous_trading_day(data.session_date)
                if data.staging_dir.parent.name == "ingest-morning" else data.session_date)
    if (day != expected or len(sessions) < 21 or sessions[0] != day or cutoff < stamp(day+"T15:30:00+05:30")
            or scan.cutoff != cutoff or cutoff > scheduled):
        raise ValueError("Unverified signal day or scan cutoff")
    folder, gaps = processed(data), list(data.route8_errors)
    path = folder / CONTEXT
    version = digest(Path(__file__).read_bytes() + Path(__file__).with_name("peer_selection.py").read_bytes()
                     + Path(__file__).with_name("peer_results.py").read_bytes())
    if day < data.route8_ref_day:
        raise ValueError("Reference postdates price session")
    if path.exists():
        try:
            saved = read(path)
            if saved["day"] > day or stamp(saved["as_of"]) > cutoff:
                path = folder / ("sop_v3_route8_asof_" + digest(encode([day, cutoff.isoformat()]))[:16]+".json")
        except EXCEPTIONS:
            gaps.append("Prior output failed integrity check. Independent current inputs used.")
    feed = inputs(folder, day, cutoff, gaps)
    prior = set(data.route8_ref)
    current = current_paths(data, day, feed, cutoff, gaps)
    prices, evidence = index_closes(data, sessions, cutoff, feed, gaps)
    idx = index_windows(prices, sessions)
    characteristics(data, day, cutoff, feed, gaps, valid_receipt)
    rows = comparisons(data, scan, sessions, idx)
    work = dict(price_date=day, listings=scan.listing_count, indices=len(idx), comparisons=len(rows))
    required = {r.evidence.isin for r in scan.observations}
    unresolved = 0
    for attr in ("candidates", "headline_decisions", "flagged_decisions", "developing_restriction_items"):
        for c in getattr(triage, attr, []):
            sec = getattr(c, "security", None)
            if sec and sec.isin and getattr(sec, "identity_state", "Verified") == "Verified":
                required.add(sec.isin)
            else:
                unresolved += 1
    for p in triage.pending_items:
        if p.is_consequential:
            if p.security.isin and getattr(p.security, "identity_state", "Verified") == "Verified":
                required.add(p.security.isin)
            else:
                unresolved += 1
    missing = sorted(i for i in required if not required_windows(rows.get(i)))
    short = sorted(i for i in required - set(missing)
                   if any("20" not in values for values in
                          [rows[i]["sector_excess_pp"], rows[i]["nifty50_excess_pp"],
                           *(v["excess_pp"] for v in rows[i]["peers"].values())]))
    participants = {s.isin for s in scan.listings}
    conflicts = (prior - data.route8_ref.keys()) | {
        e.split()[0] for e in data.route8_errors if e.endswith(" conflicting industry evidence")}
    path_review = {
        "changed_or_conflicting": sorted(participants & conflicts),
        "outside_reference": sorted(participants - data.route8_ref.keys() - conflicts),
        "awaiting_confirmation": sorted((participants & data.route8_ref.keys()) - current.keys()),
    }
    unconfirmed = participants - current.keys()
    if unconfirmed:
        gaps.append(f"{len(unconfirmed)} listings without current classification confirmation. Historical screens only.")
    reviews = {i: x for i, x in feed.get("reviews", {}).items()
               if i in rows and check_review(x, i, rows[i], feed)}
    pending = sorted(required - reviews.keys())
    declined = sorted(i for i in required if reviews.get(i, {}).get("decision") == "withhold")
    reviewed = sorted(i for i in required if reviews.get(i, {}).get("decision") == "reviewed")
    # A documented exclusion resolves an inference, not a financial comparison.
    if len(pending) + len(declined) + len(reviewed) != len(required):
        raise ValueError("Review accounting mismatch")
    if missing or unresolved:
        gaps.append(f"{len(missing)} missing price comparisons, {unresolved} unresolved identities")
    if pending:
        gaps.append(f"{len(pending)} required operating reviews outstanding")
    if cutoff != scheduled:
        gaps.append("Scheduled cutoff has not been covered")
    if len(sessions) < 60 or getattr(data, "history_health", {}).get("core_files_verified") is False:
        gaps.append("History coverage incomplete")
    if not scan.listings or scan.gaps or data.price_load_errors or scan.listing_count != len(scan.listings):
        gaps.append("Price scope has limitations. See scan receipts")
    mapped = sum(r.isin in data.route8_ref for r in scan.listings)
    if mapped < len(scan.listings):
        gaps.append(f"{len(scan.listings)-mapped} listings outside verified reference")
    broad = {k: idx[k]["pct"] for k in BROAD if k in idx}
    changes = sorted(([v["pct"]["1"], k] for k, v in idx.items()
                      if k in {n.upper() for n in BENCHMARK.values()}), reverse=True)
    eq = [r for r in scan.listings if r.exchange == "NSE" and r.signal_session == day
          and r.adjustment_verified and positive(r.previous_close)]
    breadth = dict(advances=sum(r.close > r.previous_close for r in eq),
                   declines=sum(r.close < r.previous_close for r in eq), eligible=len(eq),
                   scope="Verified NSE listings with previous close")
    if len(broad) != len(BROAD) or not changes or not eq:
        gaps.append("Broad, sector or breadth evidence incomplete")
    cues, end = check_cues(feed, day, cutoff, gaps)
    if not rows:
        gaps.append("No verified aligned security returns")
    status = "Partial" if gaps else "Done"
    summary = dict(day=day, status=status, current_paths=len(participants & current.keys()), scheduled=scheduled.isoformat(), as_of=cutoff.isoformat(),
                   verified_through=end, mapped=mapped, required=len(required), missing=len(missing),
                   operating_pending=len(pending), unknown_identities=unresolved, gaps=gaps,
                   market=broad, breadth=breadth, sector_changes_1d=changes, reference=REFERENCE_SHA,
                   reference_day=data.route8_ref_day, reference_scope=data.route8_scope,
                   reference_available=data.route8_ref_time)
    summary["operating_reviewed"] = len(reviewed)
    summary["operating_withheld"] = len(declined)
    summary["incomplete_optional_20"] = len(short)
    summary["comparison_coverage_135"] = len(required) - len(missing)
    summary["peer_basis"] = dict(Counter(sel["scale"] for i in required if i in rows
                                         for sel in rows[i]["selection"].values()))
    summary["classification_review_counts"] = {k: len(v) for k, v in path_review.items()}
    payload = dict(summary, reference_additions=getattr(data, "route8_additions", {}), classification_review=path_review, classification_receipts=current, engine=version, indices=idx, evidence=evidence, rows=rows, cues=cues,
                   peer_sources=data.peer_sources, classification_delta=feed.get("classification_delta"),
                   reviews=reviews, required_isins=sorted(required), missing_isins=missing, pending_isins=pending, reviewed_isins=reviewed, withheld_isins=declined, short_20=short,
                   sessions=sessions[:21], use="Price screens only unless separately reviewed. No trading permission.")
    sha = write(path, payload)
    if read(path) != payload:
        raise ValueError("Comparison readback failed")
    data.route8_packet = payload
    return dict(summary, work=work, context_file=path.name, sha256=sha)


def integrate(data, triage, routes, scheduled, cutoff):
    """Update just route 8. A failed context must never promote a report."""
    route = next(r for r in routes if r.route_id == 8)
    data.route8_packet = None
    try:
        if not getattr(data, "route8_ref", {}) or not triage.momentum_scan or not triage.momentum_scan.listings:
            raise ValueError("Verified four-layer reference or signal data missing")
        summary = run(data, triage, scheduled, cutoff)
    except EXCEPTIONS as exc:
        summary = dict(status="Unavailable", mapped=0, day=None, as_of=cutoff.isoformat(),
                       verified_through=None, gaps=[*getattr(data, "route8_errors", []), str(exc)[:180]])
    data.route8_summary = summary
    route.status = RouteStatus(summary["status"])
    route.source = "Route 8 | " + (" | ".join(summary["gaps"])[:600] or "Verified dated sources and reviews")
    route.scope = f"ISIN sector and peer screens, market and global cues. Mapped {summary['mapped']} listings."
    route.window = f"Price {summary['day']}. Cue coverage through {summary['verified_through'] or 'unverified'}."
    return summary

