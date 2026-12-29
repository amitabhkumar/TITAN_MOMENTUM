"""Acquire only previously unseen, listed attachments inside the scheduled review.

This separate worker cannot publish, certify a parent or consume a late decision.
A missing or changed prior listing remains for the ordinary discovery worker.
"""
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from time import monotonic
import logging
import subprocess
import sys

from titan.common.calendar_gate import IST, MODE_CUTOFF_TIMES, RunMode
from titan.ingest import filing_archive as archive
from titan.pipeline.review_contract import parse

LOG = logging.getLogger(__name__)
ROOT = "bse_postmarket_snapshots"


def check(ok):
    if not ok:
        raise ValueError("Unverified post-market attachment capture")


def seconds(start, now):
    if (start.utcoffset() is None or now.utcoffset() is None or start > now
            or start.astimezone(IST).date() != now.astimezone(IST).date()):
        return 0
    day = start.astimezone(IST).date()
    cutoff = datetime.fromisoformat(f"{day}T{MODE_CUTOFF_TIMES[RunMode.POST_MARKET_REVIEW]}")
    stop = min(start + timedelta(seconds=archive.TASK_SECONDS), cutoff - archive.READINESS_LEAD)
    return max(0, int((stop - now).total_seconds()) - archive.EXIT_RESERVE)


def capture(folder, day, start, now):
    from titan.pipeline.filing_publication import DIGEST, scope
    run = folder.parents[1]
    check(folder.name == "announcements" and folder.parent.name == ROOT and run.name == day
          and run.parent.name == "ingest-postmarket" and start.astimezone(IST).date().isoformat() == day)
    summary = parse((run / "ingest_summary.json").read_bytes())
    step = summary["steps"][ROOT]
    m = step["manifest"]
    entry, = [x for x in m["datasets"] if x["dataset"] == "announcements"]
    stored = parse((folder / "manifest.json").read_bytes())
    check(summary["job"] == "ingest-postmarket" and summary["date_tag"] == day
          and summary["started_at_ist"] == start.isoformat() and summary["is_trading_day"] is True
          and summary["status"] in ("PRELIMINARY", "COMPLETE")
          and step["ok"] is True and step["status"] == m["status"] == "COMPLETE"
          and m["date_plan"]["historical_replay"] is m["date_plan"]["announcement_window_truncated"] is False
          and all(not x.get("access_errors") for x in m["datasets"])
          and stored == {k:v for k,v in entry.items() if k not in ("date_policy","execution_calendar_date")}
          and stored["source_url"] == "https://www.bseindia.com/corporates/ann.html"
          and stored["page_http_status"] == 200 and stored["status"] == "VALIDATED_DATED_RECORDS"
          and stored["unique_ids"] is stored["record_dates_match"] is True)
    end = datetime.fromisoformat(stored["finished_at"])
    for d in stored["daily_reconciliation"]:
        check(d["requests"] and all(
            r["url"].startswith("https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/")
            and r["http_status"] == 200 and datetime.fromisoformat(r["retrieved_at"]) <= end
            for r in d["requests"]))
    raw = (folder.parents[4] / "processed" / DIGEST).read_bytes()
    doc = parse(raw)
    meta = doc["run_metadata"]
    check(meta["mode"] == "POST_MARKET_REVIEW" and meta["session_date"] == day
          and meta["is_trading_day"] is True and doc["sop_version"] == "V3.0_Rev1"
          and start <= datetime.fromisoformat(stored["started_at"]) <= end
          <= datetime.fromisoformat(summary["finished_at_ist"])
          <= datetime.fromisoformat(meta["completion_time_ist"])
          <= datetime.fromisoformat(doc["generated_at_ist"]) <= now)
    items, issues = archive.read_capture(folder, day, start, require_dom_receipts=True)
    keys = scope(doc)
    check(not issues and len(items) == len(keys) == stored["captured_unique_rows"] == stored["expected_rows"]
          and {x["news"] for x in items} == set(keys))
    listed = {x["news_id"].lower():x for x in doc["incoming_evidence"]["bse_announcements"]["rows"]}
    for x in items:
        check(x["code"] == listed[x["news"]]["scrip_code"]
              and ((not x["attachment"] and x["state"] == "No attachment shown" and keys[x["news"]] is None)
                   or (x["state"] == "Listed" and archive.attachment(x["url"]) == x["attachment"]
                       and archive.request_key(x) == keys[x["news"]])))
    return items, archive.checksum(raw)


def select(items, day, store):
    from titan.ingest.held_filings import held
    prior, since = store.previous()
    check(not since or since <= day)
    known = {archive.request_key(x) for x in prior}
    blocked = {x["url"] for x in prior if x.get("url")} | set(getattr(store, "shared_sources", {}))
    known.update(store.batch_keys)
    known.update(store.recovered.by_key)
    for v in store.recovered.by_key.values():
        if v:
            blocked.add(v[0]["row"]["url"])
    known.update(store.isolated)
    counts = Counter()
    want = []
    for x in items:
        key = archive.request_key(x)
        if x["state"] == "No attachment shown":
            counts["inline"] += 1
            continue
        check(x["state"] == "Listed" and x["attachment"] and archive.attachment(x["url"]) == x["attachment"])
        if (key in known or held(store.files, key) or any(key + suffix in store.files
                for suffix in (".zip", ".source.zip", ".text.json"))):
            blocked.add(x["url"])
            counts["previous_or_held"] += 1
        elif datetime.fromisoformat(x["public"]).astimezone(IST).date().isoformat() != day:
            counts["prior_day_scope"] += 1
            blocked.add(x["url"])
        else:
            want.append(x)
    result = [x for x in want if x["url"] not in blocked]
    counts["prior_url"] += len(want) - len(result)
    check(len(result) + sum(counts.values()) == len(items))
    return result, dict(counts)


class VisibleDownload:
    """Separate a browser denial from an invalid PDF or a transport timeout."""
    def __init__(self, browser):
        self.browser = browser
        self.responses = []
        self.url = None

    def observe(self, response):
        if response.url == self.url or (response.status in (401, 403, 429)
                                       and response.url.lower().endswith(".pdf")):
            self.responses.append([response.status, response.url == self.url, archive.stamp()])

    def __call__(self, url):
        self.url = url
        self.responses = []
        if self.browser.page is None:
            self.browser.open()
            self.browser.page.on("response", self.observe)
        try:
            body = self.browser.download(url)
        finally:
            if any(x[0] in (401, 403, 429) for x in self.responses):
                raise PermissionError("Attachment denied")
        check([x[:2] for x in self.responses] == [[200, True]])
        return body


def acquire(rows, download, store, deadline, clock=monotonic):
    from titan.ingest.held_filings import preserve
    groups = {}
    for row in rows:
        groups.setdefault(row["url"], []).append(row)
    pending = {archive.request_key(r):r["news"] for r in rows}
    check(len(pending) == len(rows))
    attempts, saved, invalid, reason = [], {}, [], None
    for url, batch in groups.items():
        if clock() + 55 >= deadline:
            reason = "Budget"
            break
        entry = dict(url=url, started=archive.stamp())
        attempts.append(entry)
        try:
            body = download(url)
        except Exception as exc:
            reason = type(exc).__name__
            entry["stopped"] = reason
            break
        finally:
            if isinstance(download, VisibleDownload):
                entry["observed_http"] = download.responses
        entry.update(retrieved=archive.stamp(), sha256=archive.checksum(body), bytes=len(body))
        if not body.startswith(b"%PDF-"):
            reason = "NonPDF"
            break
        for item in batch:
            if clock() + 30 >= deadline:
                reason = "Budget"
                break
            key = archive.request_key(item)
            item = dict(item, postmarket_retrieved=entry["retrieved"])
            deferred = len(body) >= archive.DEFER_TEXT_BYTES
            try:
                data = archive.evidence(item, body, deferred=deferred)
            except Exception as exc:
                preserve(store, item, body, exc)
                invalid.append(key)
                continue
            name = key + (".source.zip" if deferred else ".zip")
            store.put(name, data)
            saved[key] = dict(name=name, sha256=archive.checksum(data))
            pending.pop(key)
        if reason:
            break
    check(len(rows) == len(pending) + len(saved))
    return dict(attempts=attempts, saved=saved, pending=pending, invalid=invalid, stopped=reason)


def recovery_scope(items, store, day):
    """Use only whole verified links that also occur in this exact capture."""
    from titan.ingest.held_filings import held
    pending = {}
    for item in items:
        key = archive.request_key(item)
        if (item["state"] != "Listed" or key not in store.recovered.by_key
                or key in store.batch_keys or key in store.isolated
                or held(store.files, key) or key + ".zip" in store.files
                or (key + ".source.zip" in store.files and key + ".text.json" in store.files)):
            continue
        check(key not in pending)
        pending[key] = item

    def order(k):
        row = pending[k]
        link = store.recovered.by_key[k]
        batch = link[1]["id"] if link is not None else ""
        return (row["public"][:10] != day, batch, k)

    return {k: pending[k] for k in sorted(pending, key=order)}


def reuse(records, store, deadline, clock=monotonic):
    """No browser fallback. Match the original and apply ordinary PDF/text validation."""
    from titan.ingest.held_filings import held
    from io import BytesIO
    from zipfile import ZipFile
    pending, saved, conflicts = dict.fromkeys(records), {}, {}
    stopped = None
    for key, item in records.items():
        if clock() + 60 >= deadline:
            stopped = "Budget"
            break
        check(key == archive.request_key(item) and item["state"] == "Listed"
              and not held(store.files, key) and key + ".zip" not in store.files)
        name = key + ".source.zip"
        try:
            found = store.recovered.read(item)
        except archive.RelistingConflict:
            conflicts[key] = "RelistingConflict"
            continue
        check(found is not None)
        raw, trace = found
        check(archive.checksum(raw) == trace["sha256"])
        if name in store.files:
            # A prior time-bounded pass may have saved the deferred original only.
            data = store.read(name)
            with ZipFile(BytesIO(data)) as bundle:
                proof = parse(bundle.read("receipt.json"))
                check(bundle.read("original.pdf") == raw and proof["sha256"] == trace["sha256"]
                      and proof["schema"] == archive.VERSION and proof["text_deferred"] is True
                      and proof["row"]["original_recovery"] == trace
                      and archive._same_capture_or_relisted(proof["row"], item))
            check(key + ".text.json" not in store.files)
        else:
            check(key + ".text.json" not in store.files)
            deferred = len(raw) >= archive.DEFER_TEXT_BYTES
            try:
                data = archive.evidence(dict(item, original_recovery=trace), raw, deferred=deferred)
            except ValueError as exc:
                conflicts[key] = type(exc).__name__
                continue
            name = key + (".source.zip" if deferred else ".zip")
            if clock() + 40 >= deadline:
                stopped = "Budget"
                break
            store.put(name, data)
        saved[key] = dict(name=name, sha256=archive.checksum(data))
        pending.pop(key)
    return dict(saved=saved, pending=list(pending), conflicts=conflicts, stopped=stopped)


def run(folder, day, start, budget):
    from titan.ingest.filing_browser import Browser
    from titan.storage.gdrive import GDriveConfig, GoogleDriveClient, build_drive_service
    deadline = monotonic() + budget
    items, digest = capture(folder, day, start, datetime.now(IST))
    cfg = GDriveConfig.from_env()
    store = archive.Archive(GoogleDriveClient(build_drive_service(cfg), cfg.root_folder_id))
    store.isolated = archive.read_isolated_sources(store.drive, recover_into=store)
    store.batch_keys = archive.retained_batch_keys(store.drive)
    tasks, skips = select(items, day, store)
    reuse_rows = recovery_scope(items, store, day)
    key = start.astimezone(IST).strftime("%Y%m%d%H%M%S%f")
    trace = dict(day=day, started=start.isoformat(), digest=digest, captured=len(items),
                 skipped=skips, eligible=len(tasks), publishable=False, forecast_credit=False,
                 trade_clearance=False, assessment_complete=False)
    trace["stored_candidates"] = len(reuse_rows)
    if not tasks and not reuse_rows:
        LOG.info("TITAN_PM_NO_NEW_LINKS %s", trace)
        return True
    check(monotonic() + 55 < deadline)
    # Separate plan names cannot supersede the discovery archive's pending plan.
    plan = archive.pack(dict(**trace, rows=tasks, stored_keys=list(reuse_rows)))
    store.put("pm-plan-" + key + ".json", plan)
    if tasks:
        with Browser() as reader:
            outcome = acquire(tasks, VisibleDownload(reader), store, deadline)
    else:
        outcome = acquire([], None, store, deadline)
    text = archive.finish_text(store, deadline, outcome["stopped"], only=set(outcome["saved"]))
    restored = None
    if reuse_rows and not outcome["stopped"] and not outcome["pending"]:
        restored = reuse(reuse_rows, store, deadline)
        keys = set(restored["saved"])
        restored["text"] = archive.finish_text(store, deadline, None, only=keys)
        restored["awaiting_text"] = sorted(k for k in keys if k + ".source.zip" in store.files
                                           and k + ".text.json" not in store.files)
        trace.update(stored_matched=len(keys), stored_pending=len(restored["pending"]),
                     stored_deferred=len(restored["awaiting_text"]))
    trace["stored_stop"] = restored["stopped"] if restored else None
    trace.update(plan_sha256=archive.checksum(plan), completed=archive.stamp(),
                 pending=len(outcome["pending"]), saved=len(outcome["saved"]),
                 requests=len(outcome["attempts"]), stopped=outcome["stopped"])
    store.put("pm-result-" + key + ".json", archive.pack(dict(**trace, outcome=outcome, text=text, stored=restored)))
    LOG.info("TITAN_PM_ATTACHMENTS %s", trace)
    return not (outcome["pending"] or outcome["stopped"] or getattr(store, "invalid_reviews", False)
                or (restored and (restored["pending"] or restored["awaiting_text"])))


def scheduled(root, day, start):
    folder = root / "ingest-postmarket" / day / ROOT / "announcements"
    if not (folder / "manifest.json").is_file():
        return
    budget = seconds(start, datetime.now(IST))
    if budget < 90:
        LOG.warning("TITAN_PM_NO_WINDOW seconds=%d", budget)
        return
    token = root.parent / "processed" / ("pm-filings-" + start.strftime("%Y%m%d%H%M%S%f"))
    with token.open("xb") as f:
        f.write(day.encode())
    args = [sys.executable, "-m", __name__, str(folder), day, start.isoformat(), str(budget - 10)]
    if subprocess.run(args, timeout=budget, check=False).returncode:
        raise RuntimeError("Post-market attachment work held")


if __name__ == "__main__":
    directory, date, began, window = sys.argv[1:]
    sys.exit(0 if run(Path(directory), date, datetime.fromisoformat(began), int(window)) else 1)
