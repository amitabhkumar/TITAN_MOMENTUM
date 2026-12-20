"""Acquire only the current exchange window. A missing source never counts as a verified zero."""
from datetime import datetime
import re
from hashlib import sha256
import json
from urllib.parse import urlencode, urlsplit

from titan.common.calendar_gate import IST, previous_trading_day
from titan.common.identity import bse_disclosure, nse_disclosure
from titan.common.nse_sources import WEB_ORIGIN
from titan.ingest.filing_browser import FilingBrowser
from titan.ingest.filing_bodies import acquire, download, review_order
from titan.ingest.reference_data import make_nse_session
from titan.schemas.sop_v3_models import RouteStatus


def nse_row(source):
    key = nse_disclosure(source)
    stamp = str(source.get("dissemDT") or source.get("an_dt") or source.get("sort_date") or "")
    for fmt in ("%d-%b-%Y %H:%M:%S", "%d-%m-%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            published = datetime.strptime(stamp, fmt).replace(tzinfo=IST)
            break
        except ValueError:
            continue
    else:
        raise ValueError("Unverified NSE dissemination time")
    return key, {"HEADLINE": source.get("attchmntText") or source.get("desc") or "",
                 "NEWSSUB": source.get("desc"), "ATTACHMENTNAME": source.get("attchmntFile"),
                 "NEWS_DT": published.isoformat()}, published


def nse_index(folder, start, cutoff, fetch, clock):
    url = f"{WEB_ORIGIN}/api/corporate-announcements?" + urlencode(
        dict(index="equities", from_date=start.strftime("%d-%m-%Y"), to_date=cutoff.strftime("%d-%m-%Y")))
    attempted = clock()
    raw = fetch(url, 12_000_000)
    retrieved = clock()
    if retrieved > cutoff:
        raise ValueError("NSE response completed after cutoff")
    rows = json.loads(raw)
    if not isinstance(rows, list):
        raise ValueError("Expected an NSE announcement list")
    jobs, invalid = [], 0
    for source in rows:
        try:
            key, row, published = nse_row(source)
        except (ValueError, TypeError, AttributeError):
            invalid += 1
            continue
        if start <= published <= retrieved:
            jobs.append((key.version_id, row, "NSE", published))
    (folder / "nse.json").write_bytes(raw)
    return dict(status="Partial", attempted_at=attempted.isoformat(), retrieved_at=retrieved.isoformat(),
                source_url=url, sha256=sha256(raw).hexdigest(), rows=len(rows), invalid=invalid,
                admitted=len(jobs), gap="NSE full publication count not independently verified"), jobs


def current_filings(directory, summary, ledger, cutoff, *, clock=lambda: datetime.now(IST), fetch=None):
    from titan.pipeline.staged_loader import _announcement_public_time
    day = summary["date_tag"]
    now = clock()
    if day != str(now.date()) or now > cutoff or cutoff.date() != now.date():
        return {"status": "Unavailable", "gap": "Live acquisition window closed"}
    floor = datetime.fromisoformat(previous_trading_day(day)+"T00:00:00+05:30")
    prior = ledger.get_resume_window_start("NSE_ANNOUNCEMENTS", reference_now_ist=now)
    mark = ledger.load_latest_by_source().get("NSE_ANNOUNCEMENTS")
    known = mark and mark.last_successful_coverage not in ("NONE", "")
    start = min(now, max(prior, floor)) if known else floor
    folder = directory / "filing_evidence"
    folder.mkdir(parents=True, exist_ok=True)
    details = dict(status="Partial", start=start.isoformat(), bse_start=floor.isoformat(),
                   cutoff=cutoff.isoformat(), session=day)
    if known and prior < floor:
        details["gap"] = "Older watermark gap requires separate review"
    jobs = []
    session = browser = None
    try:
        if fetch is None:
            session = make_nse_session()
            browser = FilingBrowser()
            def fetch(url, limit):
                if urlsplit(url).netloc in {"www.bseindia.com", "www.bseindia.in"}:
                    return browser.fetch(url, limit)
                return download(session, url, limit)
        try:
            details["nse"], jobs = nse_index(folder, start, cutoff, fetch, clock)
        except Exception as exc:
            details["nse"] = dict(status="Unavailable", gap=type(exc).__name__, attempted_at=now.isoformat())
        ledger.record_attempt("NSE_ANNOUNCEMENTS", status=RouteStatus(details["nse"]["status"]),
                              attempted_at_ist=details["nse"]["attempted_at"])
        try:
            feeds = summary["steps"]["bse_data"]["manifest"]["datasets"]
            receipt, = [r for r in feeds if r.get("dataset") == "announcements"]
            if (receipt["status"] != "VALIDATED_DATED_RECORDS" or receipt["requested_report_date"] != day
                    or datetime.fromisoformat(receipt["finished_at"]) > cutoff):
                raise ValueError("BSE acquisition unverified")
            for group in receipt["exports"]:
                for entry in group["files"]:
                    if not re.fullmatch(r"announcements(?:_part\d{3})?\.json", entry["file"]):
                        continue
                    raw = (directory / "bse_data/announcements" / entry["file"]).read_bytes()
                    if sha256(raw).hexdigest() != entry["sha256"]:
                        raise ValueError("BSE checksum")
                    for row in json.loads(raw):
                        stamp = _announcement_public_time(row)
                        if stamp and floor <= stamp <= now:
                            jobs.append((bse_disclosure(row).version_id, row, "BSE", stamp))
        except (ValueError, OSError, KeyError, AttributeError, TypeError) as exc:
            details["bse_gap"] = type(exc).__name__
        # Work queue order affects retrieval only. No candidate is suppressed or ranked.
        jobs.sort(key=review_order)
        cache = [directory.parent.parent / "ingest-eod" / str(floor.date()),
                 directory.parent.parent / "ingest-morning" / day, directory]
        details["bodies_sha256"] = acquire(folder, jobs, fetch=fetch, start=floor, cutoff=cutoff,
                                           clock=clock, cache_dirs=tuple(dict.fromkeys(cache)),
                                           stopped=lambda venue: venue == "BSE" and browser is not None and browser.stopped)
        records = json.loads((folder / "bodies.json").read_bytes())
        if browser is not None:
            details["bse_browser"] = {"attempts": browser.attempts, "stopped": browser.stopped}
        details["by_venue"] = {}
        for venue in ("NSE", "BSE"):
            keys = {key for key, _, exchange, _ in jobs if exchange == venue}
            entries = [records[k] for k in keys if k in records]
            details["by_venue"][venue] = {
                "indexed": len(keys), "eligible": len(entries),
                "extracted": sum(bool(r.get("sha256")) for r in entries),
                "reused": sum(bool(r.get("reused")) for r in entries),
                "unavailable": sum(bool(r.get("gap")) for r in entries),
            }
        (folder / "manifest.json").write_text(json.dumps(details))
        return details
    finally:
        try:
            if browser is not None:
                browser.close()
        finally:
            if session is not None:
                session.close()
