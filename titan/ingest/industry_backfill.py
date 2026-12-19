"""One-off local industry check. No scheduler, uploads, model calls or automatic retries.

Use --saved with visible exchange observations, or --live for a permitted batch.
The queue must be joined to a dated BSE security master. Keep the original seed
and journal immutable. Each invocation writes a separate result directory.
"""
import argparse
from collections import Counter
from datetime import datetime, timedelta
import json
from pathlib import Path

from titan.common.calendar_gate import IST
from titan.common.industry import encode, validate_cache, resolve, validate_url
from titan.common.industry_reference import require, timestamp
from titan.ingest.industry_build import table, unique
from titan.ingest.industry_profiles_offline import pin, refresh, match_profiles
from titan.ingest.issuer_profiles import read_page


def plan(seed, queue, master, when):
    snap = seed["snapshot"]
    validate_cache(encode(snap), seed["receipt"], snap["session"], when)
    accepted, blocked = resolve(snap, when)
    codes = unique(master, "SCRIP_CD")
    by_isin = Counter(x["ISIN_NUMBER"] for x in master if x["Status"] == "Active" and x["Segment"] == "Equity")
    todo, reasons = {}, {}
    for isin, request in unique(queue, "ISIN").items():
        row = snap["reference"]["rows"].get(isin, {})
        code, url = request["Scrip"], request["Profile_to_check"]
        current = codes.get(code, {})
        if isin in blocked or row.get("state") != "Provisional":
            reasons[isin] = "Outside provisional queue"
        elif accepted.get(isin, {}).get("basic_industry"):
            reasons[isin] = "Already checked"
        elif (code != row["scrip"] or by_isin[isin] != 1 or current.get("ISIN_NUMBER") != isin
              or current.get("Status") != "Active" or current.get("Segment") != "Equity"
              or current.get("NSURL") != url):
            reasons[isin] = "Dated listing or URL changed"
        else:
            validate_url("BSE", code, url)
            todo[isin] = (code, url)
    return todo, reasons


def record(folder, item):
    name = folder / (item["isin"] + ".json")
    temp = name.with_suffix(".tmp")
    require(not name.exists(), "Checkpoint already exists")
    temp.write_bytes(encode(dict(item=item, sha256=pin(item))))
    temp.replace(name)


def collect(folder, todo, page, limit, end, clock):
    """One request per listing. Persist each outcome before going to the next."""
    for isin, (code, url) in todo.items():
        if limit <= 0 or clock() >= end:
            return "Batch limit or deadline"
        if (folder / (isin + ".json")).exists():
            continue
        item = dict(venue="BSE", code=code, isin=isin, started=clock().isoformat())
        try:
            r = read_page(page, "BSE", code, isin, url, clock, end)
            require(clock() <= end, "Late profile withheld")
            item.update(at=r["observed"], obs=dict(identity=[r["identity"]], cells=[r["cells"]], url=r["url"]))
        except Exception as exc:
            item.update(at=clock().isoformat(), error=str(exc)[:110] if isinstance(exc, ValueError)
                        else type(exc).__name__)
        record(folder, item)
        limit -= 1
        if item.get("error") in {"HTTP 401", "HTTP 403", "HTTP 429"}:
            return item["error"]
    return "Queue exhausted"


def apply(seed, todo, items, cutoff):
    frames, states, listings = [], {}, set()
    start = timestamp(seed["receipt"]["completed"])
    for isin, item in unique(items, "isin").items():
        if isin not in todo:
            states[isin] = "Out of scope"
            continue
        code, url = todo[isin]
        try:
            seen = timestamp(item["at"])
            require(start <= seen <= cutoff, "Outside observation window")
            require(item["venue"] == "BSE" and item["code"] == code, "Wrong listing")
            if item.get("error"):
                states[isin] = "Failed: " + str(item["error"])[:110]
                continue
            require(item["obs"]["url"].rstrip("/") == url.rstrip("/"), "Profile URL changed")
            listings.add(("BSE", code, isin))
            frames.append(dict(observed=seen.isoformat(), items=[item]))
        except (ValueError, TypeError, AttributeError, KeyError) as exc:
            states[isin] = "Failed: " + str(exc)[:110]
    ref = seed["snapshot"]["reference"]
    matches, errors = match_profiles(frames, listings, ref["taxonomy"], cutoff)
    for e in errors:
        states[e["isin"]] = "Failed: " + e["reason"]
    checked = [f for f in frames if f["items"][0]["isin"] in matches]
    updated, _, failures, changes = refresh(seed, checked, listings, cutoff)
    require(not failures, "Inconsistent validation")
    for isin in todo:
        states.setdefault(isin, changes.get(isin, "Deferred"))
    return updated, states


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for arg in ("seed", "queue", "master", "journal", "output"):
        p.add_argument("--"+arg, type=Path, required=True)
    p.add_argument("--master-date", required=True)
    p.add_argument("--limit", type=int, default=8)
    p.add_argument("--minutes", type=int, default=10)
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--saved", type=Path)
    mode.add_argument("--live", action="store_true")
    a = p.parse_args()
    def now():
        return datetime.now(IST)
    day = datetime.strptime(a.master_date, "%Y-%m-%d").date()
    require(day <= now().date() and (not a.live or day == now().date()), "Check master date")
    require(not a.output.exists() and a.limit > 0 and a.minutes > 0, "Invalid destination or limits")
    seed = json.loads(a.seed.read_bytes())
    queue, master = table(a.queue), table(a.master)
    todo, reasons = plan(seed, queue, master, now())
    a.journal.mkdir(parents=True, exist_ok=True)
    stop = "Local observations only"
    if a.saved:
        for file in sorted(a.saved.glob("*.json")):
            item = json.loads(file.read_bytes())
            require(item["isin"] in todo, "Unexpected issuer in import")
            dest = a.journal / (item["isin"] + ".json")
            if not dest.exists():
                record(a.journal, item)
            else:
                require(json.loads(dest.read_bytes())["item"] == item, "Changed observation")
    elif todo:
        from playwright.sync_api import sync_playwright
        from playwright.sync_api import Error
        try:
            with sync_playwright() as pw, pw.chromium.launch(headless=True) as browser:
                end = now()+timedelta(minutes=a.minutes)
                stop = collect(a.journal, todo, browser.new_page(), a.limit, end, now)
        except Error as error:
            stop = "Browser unavailable: " + type(error).__name__
    observations = []
    for f in sorted(a.journal.glob("*.json")):
        entry = json.loads(f.read_bytes())
        require(pin(entry["item"]) == entry["sha256"] and entry["item"]["isin"] == f.stem, "Journal mismatch")
        observations.append(entry["item"])
    updated, changes = apply(seed, todo, observations, now())
    states = {i: reasons.get(i) or changes[i] for i in unique(queue, "ISIN")}
    counts = dict(Counter(states.values()))
    audit = dict(stop=stop, states=states, counts=counts, master_date=a.master_date,
                 seed_sha256=pin(seed), queue_sha256=pin(queue), master_sha256=pin(master),
                 observations_sha256=pin(observations), result_sha256=pin(updated))
    a.output.mkdir(parents=True)
    (a.output/"audit.json").write_bytes(encode(audit))
    (a.output/"TITAN_Issuer_Reference.json").write_bytes(encode(updated))
    print(json.dumps(counts))


if __name__ == "__main__":
    main()
