"""Evidence coverage for a declared universe. Preserve the original status and all holds."""
from collections import Counter
from datetime import date
from math import isfinite, isclose
import re

from titan.pipeline.window_evidence import annotate


def numeric(value):
    return type(value) in (int, float) and isfinite(value)


def valid_value(key, item, signal):
    if not isinstance(item, dict):
        return False
    if key == "1":
        try:
            before, now, change = (item[k] for k in ("prior_close", "close", "change_pct"))
            return (all(numeric(n) for n in (before, now, change)) and min(before, now) > 0
                    and date.fromisoformat(item["prior_session"]) < date.fromisoformat(signal)
                    and isclose(change, 100*(now/before-1), rel_tol=1e-8, abs_tol=1e-7))
        except (KeyError, ValueError, TypeError):
            return False
    if key == "2":
        v = item.get("reported_value_ratio20")
        return numeric(v) and v > 0
    if key == "3":
        pct, ratio = item.get("delivery_pct"), item.get("quantity_ratio20")
        return numeric(pct) and 0 <= pct <= 100 and numeric(ratio) and ratio >= 0
    if key == "structure":
        return (type(item.get("prior_sessions")) is int and item["prior_sessions"] >= 50
                and numeric(item.get("ma20")) and item["ma20"] > 0)
    return (numeric(item.get("prior_high_52w")) and item["prior_high_52w"] > 0
            and type(item.get("breakout_52w")) is bool)


def market_scope(scan):
    """Measure individual routes without treating a missing comparison as zero or an exclusion."""
    val = scan.get("validation") or {}
    proof = val.get("route_checks") or {}
    total = scan.get("listing_count")
    rows = proof.get("measurements") or {}
    checked = proof.get("checked") or {}
    day = scan.get("signal_session")
    issues = []
    if not (type(total) is int and total > 0 and day and proof.get("status") == "Measured"
            and day == val.get("signal_session") == proof.get("session")
            and total == val.get("expected_primary") == val.get("supplied") == proof.get("universe")
            and proof.get("all_keys") is True and isinstance(rows, dict) and len(rows) <= total
            and re.fullmatch("[0-9a-f]{64}", proof.get("fingerprint") or "")):
        return {k: dict(checked=None, outstanding=None, issues=["unverified_population"])
                for k in ("1", "2", "3", "4")}
    bad = set()
    isins = Counter()
    for ident in rows:
        parts = ident.split("/")
        if (len(parts) != 4 or parts[0] not in ("NSE", "BSE") or not all(parts)
                or not re.fullmatch("IN[A-Z0-9]{9}[0-9]", parts[-1])):
            bad.add(ident)
        else:
            isins[parts[-1]] += 1
    for ident in rows:
        if isins[ident.split("/")[-1]] != 1:
            bad.add(ident)
    if val.get("unmatched_symbols"):
        issues.append("unmatched_exchange_symbols")
    if val.get("provisional") or val.get("held") or val.get("verified") != total:
        issues.append("unverified_population_members")
    if bad:
        issues.append("ambiguous_measurement_keys")
    coverage = {}
    for key in ("1", "2", "3", "4", "structure"):
        by_venue = Counter()
        problems = list(issues)
        for ident, record in rows.items():
            if ident in bad or ident in (val.get("held") or {}) or not isinstance(record, dict) or key not in record:
                continue
            if not valid_value(key, record[key], day):
                problems.append("invalid_value")
                continue
            if key == "4" and (not valid_value("structure", record.get("structure"), day)
                               or record["structure"].get("annual_verified") is not True):
                problems.append("unverified_annual_history")
                continue
            by_venue[ident.split("/")[0]] += 1
        count = sum(by_venue.values())
        if checked.get(key, 0) != count:
            problems.append("count_mismatch")
        if count != total:
            problems.append("unmeasured_listings")
        if key == "4" and (count != total or (proof.get("annual_prior_sessions") or 0) < 50):
            problems.append("unverified_annual_history")
        coverage[key] = dict(checked=count, declared=total, outstanding=total-count,
                             by_exchange=dict(by_venue), issues=sorted(set(problems)))
    annotate(coverage, scan, proof, val.get("held") or {})
    return coverage


def issuer_only(bindings):
    """Provide a research queue without promoting a historical identifier to a trading key."""
    rows = {}
    for code, binding in bindings.items():
        reasons = binding.get("holds") or []
        if not reasons and binding.get("isin"):
            continue
        rows[code] = dict(issuer=binding.get("issuer"), observed=binding.get("day"),
                          scope="ISSUER_ONLY", security_isin=None, price_join=False,
                          reasons=sorted(set(reasons or ["missing_identifier"])),
                          trade_clearance=False)
    return rows
