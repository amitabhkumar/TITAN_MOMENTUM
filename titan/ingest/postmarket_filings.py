"""Acquire only previously unseen, listed attachments inside the scheduled review.

This separate worker cannot publish, certify a parent or consume a late decision.
A missing or changed prior listing remains for the ordinary discovery worker.
"""
from collections import Counter
from datetime import date, datetime, timedelta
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


def _partial_scope(folder, day, start, summary, *, observed=False):
    """Verify the envelope. The separate observation path authenticates its own pages."""
    step = summary["steps"][ROOT]
    m = step["manifest"]
    plan = m["date_plan"]
    check(summary["job"] == "ingest-postmarket" and summary["date_tag"] == day
          and summary["started_at_ist"] == start.isoformat() and summary["is_trading_day"] is True
          and summary["status"] == "PARTIAL_OR_BLOCKED" and set(summary["steps"]) == {ROOT}
          and step["ok"] is False and step["status"] == m["status"] == "PARTIAL"
          and m["schema_version"] == 2 and m["requested_report_date"] == plan["event_date"] == day
          and plan["historical_replay"] is plan["announcement_window_truncated"] is False
          and parse((folder.parent / "manifest.json").read_bytes()) == m)
    sources = {
        "announcements": "https://www.bseindia.com/corporates/ann.html",
        "market_quotes": "https://www.bseindia.com/markets/Equity/EQReports/MarketWatch.aspx",
        "high_low": "https://www.bseindia.com/markets/equity/EQReports/HighLow?Flag=H",
    }
    parts = {x["dataset"]: x for x in m["datasets"]}
    check(len(m["datasets"]) == len(parts) and set(parts) == set(sources))
    begin, end = datetime.fromisoformat(m["started_at"]), datetime.fromisoformat(m["finished_at"])
    check(start <= begin <= end <= datetime.fromisoformat(summary["finished_at_ist"]))
    failures = 0
    for name, part in parts.items():
        local = parse((folder.parent / name / "manifest.json").read_bytes())
        check(local == {k:v for k,v in part.items() if k not in ("execution_calendar_date", "date_policy")}
              and part["execution_calendar_date"] == part["requested_report_date"] == day
              and part["date_policy"] == plan["policy"] and part["source_url"] == sources[name]
              and begin <= datetime.fromisoformat(part["started_at"])
              <= datetime.fromisoformat(part["finished_at"]) <= end
              and part["access_errors"] == [] and part["page_http_status"] == 200
              and all(type(r["http_status"]) is int and r["http_status"] not in (401, 403, 429)
                      for r in part["responses"]))
        if name == "announcements":
            if observed:
                check(part["status"] == "FAILED" and part["coverage"] == "UNVERIFIED"
                      and part["requested_from_date"] == plan["announcement_from_date"]
                      and part["error"] == "ValueError: Unobserved announcement position")
                continue
            check(part["status"] == "VALIDATED_DATED_RECORDS" and not part.get("error")
                  and part["unique_ids"] is part["record_dates_match"] is True
                  and part["requested_from_date"] == plan["announcement_from_date"])
        elif part["status"] in ("FAILED", "PARTIAL"):
            failures += 1
            # Only known schema/observation errors. Never infer permission from an unknown error.
            source = "GetMktData/w" if name == "market_quotes" else "MktHighLowDataNew/w"
            fields = ([["scrip_cd", "FileDTTM", "trd_vol"]] if name == "market_quotes" else
                      [["SCRIP_CD", "Cur52wkHigh", "dt_tm"], ["SCRIP_CD", "Cur52wkLow", "dt_tm"]])
            reason = part.get("error", "")
            check(reason in ("ValueError: Required data response not observed: " + source,
                             "ValueError: No records; empty response is not proof of no data")
                  or reason in ["ValueError: Required record fields missing: " + str(f) for f in fields])
        else:
            check(part["status"] == "VALIDATED_SNAPSHOT" and not part.get("error"))
    ann = parts["announcements"]
    days = ann["daily_reconciliation"]
    first = date.fromisoformat(ann["requested_from_date"])
    if observed:
        check(days and days[-1]["date"] == day and all(
            d["date"] == (first + timedelta(days=i)).isoformat() for i, d in enumerate(days)))
        return ann
    check(failures and days and days[-1]["date"] == day
          and all(d["date"] == (first + timedelta(days=i)).isoformat()
                  and d["status"] == "VALIDATED_DATED_RECORDS"
                  and d["unique_ids"] is d["record_dates_match"] is True
                  and type(d["expected_rows"]) is int and d["expected_rows"] >= 0
                  and d["expected_rows"] == d["captured_unique_rows"] and d["requests"]
                  and all(r["http_status"] == 200 and r.get("after_dom") for r in d["requests"])
                  for i,d in enumerate(days))
          and sum(d["expected_rows"] for d in days) == ann["captured_unique_rows"] == ann["expected_rows"]
          and ann["requests"] == [r for d in days for r in d["requests"]])


def partial_receipt(root, day, start):
    """Local eligibility only. The child independently checks every page and digest row."""
    run = root / "ingest-postmarket" / day
    try:
        raw = (run / "ingest_summary.json").read_bytes()
        _partial_scope(run / ROOT / "announcements", day, start, parse(raw))
        return archive.checksum(raw)
    except (OSError, KeyError, TypeError, ValueError, AttributeError, OverflowError) as exc:
        LOG.info("TITAN_PM_PARTIAL_INELIGIBLE reason=%s", type(exc).__name__)
        return None


def capture(folder, day, start, now, *, recovery=None):
    from titan.pipeline.filing_publication import DIGEST, scope
    run = folder.parents[1]
    check(folder.name == "announcements" and folder.parent.name == ROOT and run.name == day
          and run.parent.name == "ingest-postmarket" and start.astimezone(IST).date().isoformat() == day)
    summary_raw = (run / "ingest_summary.json").read_bytes()
    summary = parse(summary_raw)
    step = summary["steps"][ROOT]
    m = step["manifest"]
    entry, = [x for x in m["datasets"] if x["dataset"] == "announcements"]
    stored = parse((folder / "manifest.json").read_bytes())
    if recovery is not None:
        check(recovery["summary"] == archive.checksum(summary_raw))
        _partial_scope(folder, day, start, summary)
    else:
        check(summary["status"] in ("PRELIMINARY", "COMPLETE")
              and step["ok"] is True and step["status"] == m["status"] == "COMPLETE")
    check(summary["job"] == "ingest-postmarket" and summary["date_tag"] == day
          and summary["started_at_ist"] == start.isoformat() and summary["is_trading_day"] is True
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
    if recovery is not None:
        from titan.pipeline.publication_sync import NAMES
        check(set(recovery["publication"]) == set(NAMES)
              and archive.checksum(raw) == recovery["publication"][DIGEST]
              and all(archive.checksum((folder.parents[4] / "processed" / k).read_bytes()) == v
                      for k,v in recovery["publication"].items()))
    doc = parse(raw)
    meta = doc["run_metadata"]
    check(meta["mode"] == "POST_MARKET_REVIEW" and meta["session_date"] == day
          and meta["is_trading_day"] is True and doc["sop_version"] == "V3.0_Rev1"
          and start <= datetime.fromisoformat(stored["started_at"]) <= end
          <= datetime.fromisoformat(summary["finished_at_ist"])
          <= datetime.fromisoformat(meta["completion_time_ist"])
          <= datetime.fromisoformat(doc["generated_at_ist"]) <= now)
    items, issues = archive.read_capture(folder, day, start, require_dom_receipts=True)
    if recovery is not None:
        check(parse((folder / "manifest.json").read_bytes()) == stored
              and (run / "ingest_summary.json").read_bytes() == summary_raw
              and all(sum(x["public"][:10] == d["date"] for x in items) == d["expected_rows"]
                      for d in stored["daily_reconciliation"]))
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


def _observations(folder, day, start, now):
    """Bind only the current partial traversal to its own saved DOM links.

    The authenticated capture may have a missing position. No implicit URLs,
    previous-day links, inferred identities or publication files are used.
    """
    from titan.ingest.partial_announcements import read_partial
    from titan.pipeline.bse_triage import classify_bse_notice

    run = folder.parents[1]
    summary_file = run / "ingest_summary.json"
    check(folder.parts[-4:] == ("ingest-postmarket", day, ROOT, "announcements")
          and not any(p.is_symlink() for p in (run.parent, run, folder.parent, folder, summary_file))
          and start.astimezone(IST).date().isoformat() == day and seconds(start, now) > 0)
    raw = summary_file.read_bytes()
    summary = parse(raw)
    ann = _partial_scope(folder, day, start, summary, observed=True)
    end = datetime.fromisoformat(summary["finished_at_ist"])
    check(end <= now)
    manifest = (folder / "manifest.json").read_bytes()
    check(parse(manifest) == {k: v for k, v in ann.items() if k not in ("execution_calendar_date", "date_policy")})
    proof = read_partial(folder, day, end)
    check(proof["manifest_sha256"] == archive.checksum(manifest)
          and proof["scope"] == "OBSERVED_ROWS_ONLY" and proof["session"] == day
          and proof["unobserved_positions"] and proof["source_error"] == ann["error"]
          and all(proof[k] is False for k in ("publishable", "forecast_credit", "trade_clearance",
                                               "watermark_advance", "coverage_complete")))
    links = {}
    for rec in ann["daily_reconciliation"][-1]["requests"]:
        ref = rec["after_dom"]
        name = rec["file"].removesuffix(".json") + "_after_dom.json"
        check(name == ref["file"] and Path(name).name == name and not (folder / name).is_symlink())
        body = (folder / name).read_bytes()
        check(len(body) == ref["bytes"] and archive.checksum(body) == ref["sha256"])
        for link in parse(body).get("links", []):
            url = link.get("url") or ""
            file = archive.attachment(url)
            if file:
                links.setdefault(file, set()).add((rec["sha256"], rec["retrieved_at"], url))

    rows, pending = [], []
    for row in proof["rows"]:
        news = row["NEWSID"]
        file = str(row.get("ATTACHMENTNAME") or "").strip()
        page, when = proof["page_hash"][news], proof["retrieved_at"][news]
        public = datetime.fromisoformat(row["DissemDT"]).replace(tzinfo=IST)
        check(news.lower() not in proof["quarantined"] and public.date().isoformat() == day
              and public <= datetime.fromisoformat(when) <= end)
        url = ""
        if file:
            refs = links.get(file, set())
            if len({u for _, _, u in refs}) != 1 or not any((p, t) == (page, when) for p, t, _ in refs):
                pending.append(news.lower())
                continue
            url = next(iter(refs))[2]
        routine, question, _, priority = classify_bse_notice(row)
        rows.append(dict(news=news.lower(), code=str(row["SCRIP_CD"]), attachment=file,
                         state="Listed" if file else "No attachment shown", url=url,
                         public=public.isoformat(), collected=when, page_hash=page,
                         subject=row["NEWSSUB"][:500], question=question,
                         tier=2 if routine else (0 if priority else 1)))
    rows.sort(key=lambda r: (r["tier"], r["public"], r["news"]))
    check(len({r["news"] for r in rows} | set(pending)) == len(proof["rows"])
          and summary_file.read_bytes() == raw
          and archive.checksum((folder / "manifest.json").read_bytes()) == proof["manifest_sha256"])
    # Only fixed-size references are passed to the isolated child.
    pin = dict(scope="OBSERVED_ROWS_ONLY", summary=archive.checksum(raw),
               manifest=proof["manifest_sha256"], items=archive.checksum(archive.pack(rows)),
               held_links=len(pending), held_sha256=archive.checksum(archive.pack(pending)),
               quarantined=len(proof["quarantined"]), peak=proof["reported_peak"],
               missing_positions=len(proof["unobserved_positions"]),
               coverage_complete=False, watermark_advance=False)
    return rows, pin


def scheduled_observations(root, day, start):
    """Best-effort private task after a position gap. Never retry or grant publication."""
    folder = root / "ingest-postmarket" / day / ROOT / "announcements"
    try:
        now = datetime.now(IST)
        if seconds(start, now) < 90:
            return "NO_WINDOW"
        _, pin = _observations(folder, day, start, now)
    except (OSError, LookupError, TypeError, ValueError, AttributeError, OverflowError, RecursionError) as exc:
        LOG.info("TITAN_PM_OBSERVED_INELIGIBLE reason=%s", type(exc).__name__)
        return "NOT_ELIGIBLE"
    try:
        return "COMPLETED" if scheduled(root, day, start, recovery=pin) else "NO_WINDOW"
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        LOG.warning("TITAN_PM_OBSERVED_HELD reason=%s", type(exc).__name__)
        return "HELD"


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
        elif archive._private_hold(store, x):
            blocked.add(x["url"])
            counts["private_held"] += 1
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
                or key in store.batch_keys or key in store.isolated or archive._private_hold(store, item)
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


def run(folder, day, start, budget, *, recovery=None):
    from titan.ingest.filing_browser import Browser
    from titan.storage.gdrive import GDriveConfig, GoogleDriveClient, build_drive_service
    deadline = monotonic() + budget
    observed = recovery is not None and recovery.get("scope") == "OBSERVED_ROWS_ONLY"
    if observed:
        items, pin = _observations(folder, day, start, datetime.now(IST))
        check(pin == recovery)
        digest = None  # An observation-only task has no publication digest.
    else:
        items, digest = capture(folder, day, start, datetime.now(IST), recovery=recovery)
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
    if recovery is not None:
        trace.update(upstream="PARTIAL_OR_BLOCKED", recovery_only=True, binding=recovery)
    if not tasks and not reuse_rows:
        LOG.info("TITAN_PM_NO_NEW_LINKS %s", trace)
        if observed:
            # Archive.put verifies the bytes by readback, including for an empty plan.
            trace.update(requests=0, saved=0, completed=archive.stamp(), zero_eligible_links=True)
            store.put("pm-result-" + key + ".json", archive.pack(trace))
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


def scheduled(root, day, start, *, recovery=None):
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
    if recovery is not None:
        args.append(archive.pack(recovery).decode())
    if subprocess.run(args, timeout=budget, check=False).returncode:
        raise RuntimeError("Post-market attachment work held")
    if recovery is not None and recovery.get("scope") == "OBSERVED_ROWS_ONLY":
        return True


if __name__ == "__main__":
    directory, session, began, window, *extra = sys.argv[1:]
    check(len(extra) <= 1)
    sys.exit(0 if run(Path(directory), session, datetime.fromisoformat(began), int(window),
                       recovery=parse(extra[0]) if extra else None) else 1)
