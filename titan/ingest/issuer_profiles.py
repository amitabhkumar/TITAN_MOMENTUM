"""Bounded, incremental official profile reads. Never run from formal or replay jobs."""
import csv
from datetime import datetime, timedelta
from hashlib import sha256
import re
from urllib.parse import quote

import requests

from titan.common.calendar_gate import IST
from titan.ingest.industry_cache import previous
from titan.common.industry import (MASTER, NIFTY, ERRORS, bse_profile_heading, constituents, encode, profile,
                                   validate_cache, validate_url, verify_isin)


def universe(folder):
    """URLs only locate evidence. The rendered profile must independently confirm the ISIN."""
    bse, nse = {}, {}
    bad = set()
    for venue, path, result in (
        ("BSE", folder/"bse_data/security_master/security_master.csv", bse),
        ("NSE", folder/"reference_data/EQUITY_L.csv", nse),
    ):
        if not path.is_file():
            continue
        with path.open(encoding="utf-8-sig", newline="") as src:
            for raw in csv.DictReader(src):
                try:
                    r = {k.strip(): v.strip() for k, v in raw.items()}
                    if venue == "BSE":
                        if r["Status"] != "Active" or r["Segment"] != "Equity":
                            continue
                        isin, code, url = r["ISIN_NUMBER"], r["SCRIP_CD"], r["NSURL"]
                    else:
                        isin, code = r["ISIN NUMBER"], r["SYMBOL"]
                        slug = re.sub(r"[^a-zA-Z0-9.-]+", "-", r["NAME OF COMPANY"]).strip("-")
                        url = f"https://www.nseindia.in/get-quote/equity/{quote(code, safe='')}/{slug}"
                    verify_isin(isin)
                    if not isin.startswith("INE"):
                        continue
                    validate_url(venue, code, url)
                    if isin in result and result[isin][1] != code:
                        bad.add(isin)
                    result[isin] = (venue, code, url)
                except ERRORS:
                    continue
    return {k: v for k, v in (nse | bse).items() if k not in bad}


def read_page(page, venue, code, isin, url, clock, deadline):
    """Use visible exchange data only and never substitute a different listing."""
    validate_url(venue, code, url)

    def ms():
        left = int((deadline-clock()).total_seconds()*1000)
        if left < 1:
            raise TimeoutError("Profile budget exhausted")
        return min(16000 if venue == "NSE" else 10000, left)

    response = page.goto(url, timeout=ms(), wait_until="domcontentloaded")
    if not response or response.status != 200:
        raise ValueError(f"HTTP {response.status if response else 'unavailable'}")
    validate_url(venue, code, page.url)
    if venue == "BSE":
        identity = page.get_by_text(bse_profile_heading(code, isin))
        trigger = page.get_by_role("button", name="Click here to know about Basic Industry", exact=True)
        name = "Macro-Economic Indicator"
    else:
        identity = page.get_by_text(re.compile(r"\(" + isin + r"\)\s*$"))
        trigger = page.locator('span[title="More information about Industry Classification"]:visible')
        name = "Macro-Economic Sector"
    heading = identity.inner_text(timeout=ms())
    trigger.click(timeout=ms())
    table = page.locator("table:visible").filter(has=page.get_by_text(re.compile(r"^" + name + r"\s*:?$")))
    table.wait_for(state="visible", timeout=ms())
    cells = table.locator("tr").evaluate_all(
        "rows => rows.map(r => Array.from(r.cells, cell => cell.innerText.trim()))")
    return profile(venue, code, isin, page.url, heading, cells, clock())


def enrich(obj, candidates, page, clock, deadline, limit=8):
    """A failed item rotates behind unseen ones. Access denials end that venue's work."""
    last = obj["last_attempt"]
    prior = obj["profiles"]
    due = clock() - timedelta(days=30)
    from itertools import zip_longest
    cached = obj.get("reference", {}).get("rows", {})
    def needs_profile(key):
        row = cached.get(key, {})
        if row.get("state") == "Reference" and datetime.fromisoformat(row["observed"]) >= due:
            return False
        return key not in prior or datetime.fromisoformat(prior[key]["observed"]) < due

    due_keys = sorted((k for k in candidates if needs_profile(k)),
                   key=lambda k: (last.get(k, ""), k))
    # Give both exchanges a chance, including NSE-only issuers, on each refresh.
    queues = [[k for k in due_keys if candidates[k][0] == venue] for venue in ("BSE", "NSE")]
    queue = (k for pair in zip_longest(*queues) for k in pair if k)
    stopped = set()
    for i in queue:
        if limit <= 0 or clock() >= deadline:
            break
        venue, code, url = candidates[i]
        if venue in stopped:
            continue
        limit -= 1
        try:
            row = read_page(page, venue, code, i, url, clock, deadline)
            if clock() <= deadline:
                prior[i] = row
        except Exception as exc:
            msg = str(exc)
            if msg.startswith(("HTTP 403", "HTTP 401", "HTTP 429")):
                stopped.add(venue)
            obj["gaps"].append([i, msg[:90] if isinstance(exc, ValueError) else type(exc).__name__])
        last[i] = clock().isoformat()


def acquire(folder, cutoff, *, clock=lambda: datetime.now(IST), get=requests.get, limit=8):
    now = clock()
    if folder.name != str(now.date()) or cutoff.date() != now.date() or now >= cutoff:
        return {"status": "Unavailable", "gap": "Outside live window"}
    obj, errors = previous(folder, now)
    obj.update(version=1, session=folder.name, gaps=errors)
    batch = obj.get("nifty")
    if (cutoff - now > timedelta(seconds=20) and
            (not batch or datetime.fromisoformat(batch["observed"]) < now - timedelta(days=6))):
        try:
            with get(NIFTY, timeout=(4, 10), allow_redirects=False, stream=True) as response:
                if response.status_code != 200:
                    raise ValueError(f"HTTP {response.status_code}")
                raw = response.raw.read(500001, decode_content=True)
                if len(raw) > 500000:
                    raise ValueError("Oversized constituent file")
                sectors = constituents(raw)
                if clock() <= cutoff:
                    obj["nifty"] = dict(url=NIFTY, observed=clock().isoformat(),
                                        sha256=sha256(raw).hexdigest(), sectors=sectors)
        except Exception as exc:
            errors.append(["nifty", str(exc)[:90] if isinstance(exc, ValueError) else type(exc).__name__])
    end = min(cutoff-timedelta(seconds=20), clock()+timedelta(seconds=60))
    if folder.parent.name == "ingest-eod" and limit and clock() < end:
        try:
            from playwright.sync_api import sync_playwright
            candidates = universe(folder)
            if candidates:
                with sync_playwright() as pw:
                    with pw.chromium.launch(headless=True, timeout=10000) as browser:
                        enrich(obj, candidates, browser.new_page(), clock, end, limit)
        except Exception as exc:
            errors.append(["profiles", type(exc).__name__])
    if not (obj.get("profiles") or obj.get("nifty") or obj.get("extracts") or obj.get("reference")):
        return {"status": "Unavailable", "gaps": errors or [["master", "No verified source"]]}
    raw = encode(obj)
    path = folder/"reference_data"/MASTER
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".tmp")
    temp.write_bytes(raw)
    proof = dict(status="Partial", file=MASTER, sha256=sha256(raw).hexdigest(),
                 completed=clock().isoformat(), profiles=len(obj["profiles"]), gaps=errors)
    validate_cache(temp.read_bytes(), proof, folder.name, cutoff)
    temp.replace(path)
    return proof
