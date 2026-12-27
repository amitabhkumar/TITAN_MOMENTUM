"""Window-specific evidence for coverage reporting only. No eligibility decisions."""
from collections import Counter
from hashlib import sha256
import json
from math import fsum, isfinite
import re


def number(x):
    return type(x) in (int, float) and isfinite(x)


def components(bars, matches):
    """Called after session, book, adjustment, identity and shared-value checks."""
    if any(a.day <= b.day for a, b in zip(bars, bars[1:])):
        return {}
    out = {}
    current = bars[0]
    if (type(current.delivery) is int and 0 <= current.delivery <= current.volume
            and matches("delivery_pct")):
        out["delivery_pct"] = 100 * current.delivery / current.volume
    if (len(bars) >= 21 and all(b.volume > 0 for b in bars[:21])
            and matches("rvol20", "volume_20d_high", "prior_max_volume_20d")):
        out["rvol20"] = current.volume * 20 / sum(b.volume for b in bars[1:21])
    for n in (20, 50):
        if len(bars) < n or not all(
                all(number(v) for v in (b.low, b.close, b.high)) and 0 < b.low <= b.close <= b.high
                for b in bars[:n]):
            continue
        if n == 20 or matches("ma50"):
            out[f"ma{n}"] = fsum(b.close for b in bars[:n]) / n
        if (len(bars) > n and all(number(v) for v in (bars[n].low, bars[n].close, bars[n].high))
                and 0 < bars[n].low <= bars[n].close <= bars[n].high
                and matches(*(f"{field}_{n}d" for field in
                              ("prior_low", "prior_high", "breakout", "breakdown")))):
            prior = bars[1:n+1]
            out[f"range{n}"] = [min(b.low for b in prior), max(b.high for b in prior)]
    return out


def seal(session, fingerprint, rows):
    payload = json.dumps([session, fingerprint, rows], sort_keys=True,
                         separators=(",", ":"), allow_nan=False)
    return sha256(payload.encode()).hexdigest()


def plausible(name, x):
    if name.startswith("range"):
        return (isinstance(x, list) and len(x) == 2 and all(number(v) for v in x)
                and 0 < x[0] <= x[1])
    if name == "delivery_pct":
        return number(x) and 0 <= x <= 100
    return number(x) and x > 0


def annotate(coverage, scan, proof, held):
    """Expose the components without changing route counts, gates or source status."""
    short = coverage.pop("structure")
    coverage["4"].update(shorter_window_checked=short["checked"], windows_20_50=short,
                         required_window="52 weeks")
    total = scan["listing_count"]
    legacy = "components" not in proof and "components_sha256" not in proof
    rows = proof.get("components")
    if legacy:
        rv = scan.get("verified_rvol20_by_listing")
        if not isinstance(rv, dict):
            return
        rows = {k: {"rvol20": v} for k, v in rv.items()}
    else:
        try:
            valid = (isinstance(rows, dict) and seal(proof["session"], proof["fingerprint"], rows)
                     == proof.get("components_sha256"))
        except (ValueError, TypeError):
            valid = False
        if not valid:
            for key in ("2", "3", "4"):
                coverage[key]["issues"].append("unverified_components")
            return
    keys = set(rows) | set(proof.get("measurements") or {})
    if (len(keys) > total or any(not isinstance(k, str) or
            not re.fullmatch(r"(?:NSE|BSE)/[^/]+/[^/]+/IN[A-Z0-9]{9}[0-9]", k) for k in keys)
            or len({k.split("/")[-1] for k in keys}) != len(keys)
            or any(not isinstance(rec, dict) for rec in rows.values())):
        for key in ("2", "3", "4"):
            coverage[key]["issues"].append("ambiguous_component_keys")
        return
    for name, route in (("rvol20", "2"), ("delivery_pct", "3"), ("ma20", "4"),
                        ("ma50", "4"), ("range20", "4"), ("range50", "4")):
        if legacy and name != "rvol20":
            continue
        counts = Counter()
        issues = set()
        for ident, record in rows.items():
            if name not in record or ident in held:
                continue
            if not plausible(name, record[name]):
                issues.add("invalid_component")
                continue
            counts[ident.split("/")[0]] += 1
        checked = sum(counts.values())
        for expected in (scan.get("metric_counts"), scan["validation"].get("matched_counts")):
            if isinstance(expected, dict) and name in expected and expected[name] != checked:
                issues.add("component_count_mismatch")
        if checked != total:
            issues.add("unmeasured_listings")
        coverage[route][name] = dict(checked=checked, declared=total, outstanding=total-checked,
                                     by_exchange=dict(counts), issues=sorted(issues),
                                     source="saved_listing_rvol" if legacy else "adjusted_source_book")
        if issues - {"unmeasured_listings"}:
            coverage[route]["issues"].append("component_validation_failed")
