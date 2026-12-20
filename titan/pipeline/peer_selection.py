"""SOP V3 section on peers. Evidence for comparability is separate from price performance."""
import csv
import io
import json
import math
import re
from datetime import date
from urllib.parse import urlparse

from titan.pipeline.route8_state import EXCEPTIONS, digest, encode, stamp


def issuer(isin):
    return isin[:7] if isin.startswith("INE") else isin


def positive(value):
    return type(value) in (int, float) and math.isfinite(value) and value > 0


def master_sizes(folder, day, cutoff):
    """Read one existing Active Equity snapshot. Never backfill a morning with tonight's master."""
    meta = json.loads((folder / "manifest.json").read_bytes())
    export, = meta["exports"]
    rec, = (r for r in export["files"] if r["file"] == "security_master.csv")
    raw = (folder / rec["file"]).read_bytes()
    finished = stamp(meta["finished_at"])
    if (meta["dataset"] != "security_master" or meta["status"] != "VALIDATED_SNAPSHOT"
            or meta["requested_report_date"] != day or not stamp(day+"T15:30:00+05:30") <= finished <= cutoff
            or meta["source_url"] != "https://www.bseindia.com/corporates/List_Scrips.aspx"
            or urlparse(export["source_url"]).hostname != "api.bseindia.com"
            or rec["bytes"] != len(raw) or digest(raw) != rec["sha256"]):
        raise ValueError("Stale, premature or unverified BSE master")
    rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))
    if not rows or len(rows) != export["rows"]:
        raise ValueError("Master count mismatch")
    sizes, seen, duplicates = {}, set(), set()
    for row in rows:
        isin = row["ISIN_NUMBER"].strip()
        if not re.fullmatch(r"INE[A-Z0-9]{8}[0-9]", isin):
            continue
        if isin in seen:
            duplicates.add(isin)
        seen.add(isin)
        try:
            value = float(row["Mktcap"])
        except (TypeError, ValueError):
            continue
        if row["Status"] == "Active" and row["Segment"] == "Equity" and positive(value):
            sizes[isin] = value
    return ({k: v for k, v in sizes.items() if k not in duplicates},
            dict(url=export["source_url"], sha256=rec["sha256"], available=meta["finished_at"],
                 rows=len(rows), ambiguous=len(duplicates), field="Mktcap", use="Relative scale only"))


def characteristics(data, day, cutoff, feed, gaps, valid_receipt):
    folder = data.staging_dir.parent.parent / "ingest-eod" / day / "bse_data" / "security_master"
    sizes, receipt = {}, None
    if (folder / "manifest.json").is_file():
        try:
            sizes, receipt = master_sizes(folder, day, cutoff)
        except (*EXCEPTIONS, csv.Error):
            gaps.append("BSE size evidence failed validation. Scale withheld.")
    profiles = {}
    for i, record in feed.get("peer_profiles", {}).items():
        try:
            body = record["facts"]
            if (i not in data.route8_ref or body["isin"] != i or body["session"] != day
                    or body["basic_industry"] != data.route8_ref[i][6] or record["verified"] is not True
                    or record["facts_sha256"] != digest(encode(body))
                    or not valid_receipt(record, stamp(feed["as_of"]))
                    or not all(isinstance(body[f], str) and body[f].strip()
                               for f in ("product", "business_model", "customer", "driver"))):
                raise ValueError("Incorrect issuer, period, profile or receipt")
            if "sales" in body and (not positive(body["sales"]) or body["unit"] != "INR crore"
                    or body["basis"] not in ("Standalone", "Consolidated")
                    or not date.fromisoformat(body["quarter_end"]) <= stamp(record["published"]).date()
                    <= date.fromisoformat(day)):
                raise ValueError("Unusable sales basis")
            profiles[i] = record
        except EXCEPTIONS:
            gaps.append(f"{i} peer profile rejected")
    data.peer_sources = dict(size=receipt, profiles=profiles)
    data.peer_facts = {i: dict(size=sizes.get(i), source=receipt["sha256"] if i in sizes else None,
                                profile=profiles.get(i)) for i in set(sizes) | set(profiles)}


def choose(stock, names, universe):
    """One to three distinct issuers. Never rank by direction or realised performance."""
    own = universe[stock]
    def facts(x):
        return ((x.get("facts") or {}).get("profile") or {}).get("facts") or {}
    a = facts(own)
    pool, direct = [], []
    for p in sorted(set(names)):
        if issuer(p) == issuer(stock):
            continue
        other = universe[p]
        b = facts(other)
        comparable = bool(a and b)
        if comparable and any(a[k] != b[k] for k in ("product", "business_model")):
            continue
        fit = tuple(a[k] != b[k] for k in ("customer", "driver")) if comparable else ()
        basis, distance = "Basic industry only", 0.
        pairs = []
        if comparable and a.get("sales") and b.get("sales") and all(
                a[k] == b[k] for k in ("quarter_end", "basis", "unit")):
            pairs.append(("Comparable quarterly sales", a["sales"], b["sales"]))
        pairs.extend([("BSE market capitalisation", own.get("facts", {}).get("size"),
                       other.get("facts", {}).get("size")),
                      ("Reported turnover", own.get("amount"), other.get("amount"))])
        for label, left, right in pairs:
            if positive(left) and positive(right):
                basis, distance = label, abs(math.log(left) - math.log(right))
                break
        priority = ("Comparable quarterly sales", "BSE market capitalisation",
                    "Reported turnover", "Basic industry only").index(basis)
        (direct if comparable else pool).append((fit, priority, distance, p, basis))
    chosen, seen = {}, set()
    options = direct or pool
    for fit, priority, _, p, basis in sorted(options):
        if issuer(p) in seen:
            continue
        if not direct and priority == 3 and len({issuer(v[3]) for v in options}) > 3:
            continue  # No arbitrary identifier-only shortlist from a large pool
        seen.add(issuer(p))
        chosen[p] = dict(fit="Product and business model matched" if direct else "Basic industry proxy",
                         customer_match=not fit[0] if fit else None, driver_match=not fit[1] if fit else None,
                         scale=basis, results="Separate review required")
        if len(chosen) == 3:
            break
    return chosen


def context20(stock, names, universe, selection):
    """Separate aligned context. Keep the primary set even if some histories are short."""
    def full(i):
        pct = universe[i]["pct"]
        return all(type(pct.get(k)) in (int, float) and math.isfinite(pct[k])
                   for k in ("1", "3", "5", "20"))

    if not selection or not full(stock) or all(full(p) for p in selection):
        return {}
    retained = {p: evidence for p, evidence in selection.items() if full(p)}
    ranked = choose(stock, [p for p in names if full(p)], universe)
    direct = any(v["fit"] == "Product and business model matched" for v in selection.values())
    for p, evidence in ranked.items():
        if len(retained) == len(selection):
            break
        if issuer(p) in {issuer(q) for q in retained}:
            continue
        if direct and evidence["fit"] != "Product and business model matched":
            continue
        retained[p] = evidence
    return {p: dict(listing=universe[p]["listing"], basis=evidence, primary=p in selection,
                    pct=universe[p]["pct"],
                    excess_pp={k: universe[stock]["pct"][k] - universe[p]["pct"][k]
                               for k in ("1", "3", "5", "20")})
            for p, evidence in retained.items()}

