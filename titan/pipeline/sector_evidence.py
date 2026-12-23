"""Separate dated NSE memberships from historical issuer classification."""
from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import logging
import math
from collections import Counter
import re
from collections import defaultdict
from datetime import datetime

from titan.common.calendar_gate import IST

LOG = logging.getLogger(__name__)
PREFIX = "sop_v3_industry_"
LIMIT = 12 * 1024 * 1024
HASH = re.compile(r"[0-9a-f]{64}")


def _read(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            yield {k.strip(): (v or "").strip() for k, v in row.items() if k}


def join_memberships(staged, equities, sectors):
    """Match the same file date, exact symbol and ISIN. Retain each distinct membership."""
    from titan.ingest.reference_data import SECTOR_CONSTITUENT_URLS, SECTOR_INDICES
    sources = {idx.upper(): SECTOR_CONSTITUENT_URLS.get(
        slug, f"https://nsearchives.nseindia.com/content/indices/ind_{slug}list.csv")
        for slug, idx in SECTOR_INDICES}
    manifest = sectors.parent / "fetch_reference_data_summary.json"
    if manifest.exists():
        try:
            receipt = json.loads(manifest.read_bytes(), object_pairs_hook=_unique)
            when = datetime.fromisoformat(receipt["generated_at_ist"])
            if when.utcoffset() is None or when.astimezone(IST).date().isoformat() != staged.session_date:
                raise ValueError("Reference date mismatch")
            for label, path in (("equity_l", equities), ("symbol_sector_map", sectors)):
                record = receipt["fetches"][label]
                if record["status"] not in ("ok", "partial") or record["sha256"] != hashlib.sha256(path.read_bytes()).hexdigest():
                    raise ValueError("Unverified reference")
        except (AttributeError, ValueError, OSError, TypeError, KeyError, OverflowError, RecursionError):
            staged.nse_reference_isins = {}
            staged.nse_reference_count = 0
            staged.symbol_sector_map = {}
            staged.sector_memberships = {}
            staged.sector_issues = [{"symbol": "", "index": "", "reason": "Unverified reference receipt"}]
            return
    keys = defaultdict(list)
    by_id = defaultdict(set)
    if equities.exists():
        for r in _read(equities):
            symbol, isin = r.get("SYMBOL", "").upper(), r.get("ISIN NUMBER", "").upper()
            if symbol:
                keys[symbol].append(isin)
                by_id[isin].add(symbol)
    listings = {s: v[0] for s, v in keys.items()
                if len(v) == 1 and len(by_id[v[0]]) == 1
                and re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", v[0])}
    memberships, issues = defaultdict(list), []
    if sectors.exists():
        for r in _read(sectors):
            symbol = r.get("symbol", "").upper()
            idx = r.get("sector_index_name", "")
            if not symbol or symbol not in listings:
                reason = "Missing or ambiguous equity"
            elif r.get("isin", "").upper() != listings[symbol]:
                reason = "ISIN differs"
            elif r.get("sector_effective_date") != staged.session_date:
                reason = "Reference date differs"
            elif idx.upper() not in sources or r.get("source_url") != sources[idx.upper()]:
                reason = "Index or source unverified"
            else:
                if idx.upper() not in {x.upper() for x in memberships[symbol]}:
                    memberships[symbol].append(idx)
                continue
            issues.append({"symbol": symbol, "index": idx, "reason": reason})
    staged.nse_reference_isins = listings
    staged.nse_reference_count = len(keys)
    staged.sector_memberships = dict(memberships)
    staged.sector_issues = issues
    # The existing first-match order is kept for consumers needing one label.
    staged.symbol_sector_map = {s: names[0] for s, names in memberships.items()}


def _unique(pairs):
    out = dict(pairs)
    if len(out) != len(pairs):
        raise ValueError("Duplicate key")
    return out


def historical_context(client, staged, cutoff):
    """One optional content-addressed private reference. Never resolve by company name."""
    result = {"status": "UNAVAILABLE", "as_of": cutoff.isoformat(), "matches": {},
              "scope": "Historical industry only. No index, peer, trading or decision credit."}
    if not client or not staged.nse_reference_isins or cutoff.utcoffset() is None:
        return result
    try:
        files = client.list_files(client.ensure_folder("processed"))
        candidates = [f for f in files if f["name"].startswith(PREFIX)]
        if not candidates:
            return result
        item, = candidates
        name = item["name"][len(PREFIX):]
        if not re.fullmatch(r"[a-f0-9]{64}\.json\.gz", name):
            raise ValueError("Malformed name")
        available = datetime.fromisoformat(item["modifiedTime"])
        if not (available <= cutoff and cutoff.astimezone(IST).date().isoformat() == staged.session_date):
            raise ValueError("Invalid availability")
        raw = client.download_bytes(item["id"])
        if len(raw) > LIMIT:
            raise ValueError("Oversized archive")
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as handle:
            content = handle.read(LIMIT + 1)
        if len(content) > LIMIT or hashlib.sha256(content).hexdigest() != name[:64]:
            raise ValueError("Invalid checksum")
        doc = json.loads(content, object_pairs_hook=_unique)
        if doc["schema"] != "TITAN_INDUSTRY_1" or not HASH.fullmatch(doc["source_sha256"]):
            raise ValueError("Invalid reference")
        matches = {}
        for sym, isin in staged.nse_reference_isins.items():
            row = doc["by_isin"].get(isin)
            if not row or row["accepted"] is not True or sym not in row["symbols"]:
                continue
            if (not isinstance(row["symbols"], list) or not HASH.fullmatch(row["evidence_sha256"])
                    or not row["source"].startswith("https://")
                    or not all(isinstance(row[k], str) and row[k].strip()
                               for k in ("sector", "industry", "sector_code"))
                    or datetime.fromisoformat(row["recorded"]) > available):
                raise ValueError("Invalid provenance")
            matches[sym] = {"isin": isin, "sector": row["sector"],
                            "industry": row["industry"], "recorded": row["recorded"]}
        result.update(status="HISTORICAL_ONLY", file_id=item["id"], sha256=name[:64],
                      source_sha256=doc["source_sha256"], available=available.isoformat(),
                      matches=matches, unmatched=sorted(staged.nse_reference_isins.keys()-matches.keys()))
    except Exception as error:
        LOG.warning("Industry context withheld (%s)", type(error).__name__)
        result.update(status="REJECTED", error=type(error).__name__)
    return result


# Reference names from https://www.niftyindices.com/indices/equity/sectoral-indices
# Use the existing daily closes. A price does not establish constituent coverage.
SECTORAL_NAMES = (
    "Nifty Auto",
    "Nifty Bank",
    "Nifty Capital Goods",
    "Nifty Cement",
    "Nifty Chemicals",
    "Nifty Commercial & Transport Services",
    "Nifty Construction",
    "Nifty Consumer Durables",
    "Nifty Consumer Services",
    "Nifty Financial Services",
    "Nifty Financial Services 25/50",
    "Nifty Financial Services Ex Bank",
    "Nifty FMCG",
    "Nifty Healthcare",
    "Nifty Hospitals",
    "Nifty Housing Finance",
    "Nifty Insurance",
    "Nifty IT",
    "Nifty Media",
    "Nifty Metal",
    "Nifty NBFC",
    "Nifty Oil and Gas",
    "Nifty Pharma",
    "Nifty Power",
    "Nifty Private Bank",
    "Nifty PSU Bank",
    "Nifty Realty",
    "Nifty REITs & Realty",
    "Nifty Retail",
    "Nifty Telecommunications",
    "Nifty500 Healthcare",
    "Nifty MidSmall Financial Services",
    "Nifty MidSmall Healthcare",
    "Nifty MidSmall IT & Telecom",
)
DAILY_NAMES = {
    "Nifty Oil and Gas": "Nifty Oil & Gas",
    "Nifty Healthcare": "Nifty Healthcare Index",
    "Nifty Financial Services Ex Bank": "Nifty Financial Services Ex-Bank",
}


def sectoral_coverage(staged, price_date):
    counts = Counter(n for group in staged.sector_memberships.values() for n in {v.upper() for v in group})
    rows = []
    for sector in SECTORAL_NAMES:
        name = DAILY_NAMES.get(sector, sector)
        keys = {name.upper(), sector.upper()}
        values = [staged.indices[key] for key in keys if key in staged.indices]
        close = None
        if len(values) == 1 and values[0].session_date == price_date:
            price = values[0].close_value
            if price is not None and math.isfinite(price) and price > 0:
                close = float(price)
        rows.append({"index": sector, "daily_name": name, "close": close,
                     "matched_symbols": counts[name.upper()]})
    return {"price_session": price_date, "expected": len(rows),
            "observed_closes": sum(r["close"] is not None for r in rows),
            "indices_with_matches": sum(r["matched_symbols"] > 0 for r in rows),
            "rows": rows, "scope": "File observations only. No inferred peers or completeness."}
