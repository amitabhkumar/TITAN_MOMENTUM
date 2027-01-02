"""Release a daily research input only after its exact filing inventory is durable."""
from contextlib import contextmanager
from datetime import datetime
import logging
from time import monotonic
from hashlib import sha256
import re

from titan.common.calendar_gate import IST
from titan.ingest import filing_archive as archive
from titan.ingest.research_receipt import needs_research_join
from titan.pipeline.postmarket_continuity import worker_record, validate_inventory
from titan.pipeline.publication_sync import NAMES, MODES
from titan.pipeline.review_contract import parse

DIGEST, RECEIPT = NAMES[1:]


def require(ok, why):
    if not ok:
        raise ValueError("Review withheld: " + why)


def marker(folder, start):
    return folder / (".filing-" + sha256(start.encode()).hexdigest())


def record_worker(folder, start, status, joined):
    """Child-to-parent reference only. No record here can authorize a remote write."""
    name = status["plan"].replace("plan-", "status-", 1)
    evidence = dict(status=name, status_hash=archive.checksum(archive.pack(status)),
                    research=joined and joined["name"], research_hash=joined and joined["sha256"],
                    digest=archive.checksum((folder / DIGEST).read_bytes()))
    with marker(folder, start).open("xb") as stream:
        stream.write(archive.pack(evidence))


def scope(doc):
    ann = doc["incoming_evidence"]["bse_announcements"]
    rows = ann["rows"]
    data = ann["acquisition"]
    require(data["status"] == ("VERIFIED_EXPORT" if data["source_rows"] else "VERIFIED_ZERO")
            and data["excluded_unknown_time"] == 0
            and type(data["excluded_after_cutoff"]) is int and data["excluded_after_cutoff"] >= 0
            and data["source_rows"] == len(rows) + data["excluded_after_cutoff"]
            and data["public_by_cutoff"] == ann["total_raw"] == ann["total_unique"] == len(rows),
            "unverified announcement coverage")
    expected = {}
    for row in rows:
        news, code, name = row["news_id"].lower(), row["scrip_code"], row["attachment"]
        require(news not in expected and re.fullmatch("[a-z0-9_-]{1,100}", news)
                and re.fullmatch("[0-9]{6}", code) and (name == "" or archive.FILE.fullmatch(name)),
                "ambiguous notice identity")
        expected[news] = archive.request_key(dict(news=news, code=code, attachment=name)) if name else None
    return expected


def files(client):
    folder = client.root_folder_id
    for part in ("filing_evidence", "bse_v1"):
        [folder] = [x["id"] for x in client.list_folders(folder) if x["name"] == part]
    items = client.list_files(folder)
    result = {x["name"]: x for x in items}
    require(len(items) == len(result), "duplicate archive names")
    return result


def check_file(item, name):
    checksum = item["sha256Checksum"]
    require(item["id"] and item["name"] == name and re.fullmatch("[a-f0-9]{64}", checksum)
            and re.fullmatch("[a-f0-9]{32}", item["md5Checksum"])
            and item["description"] == ":".join([archive.VERSION, name, checksum, item["md5Checksum"]]),
            "unverified archive checksum")
    return checksum


def inventory(client, stored, expected):
    """Check each listed key. A deferred original needs a separate verified text receipt."""
    from titan.ingest.held_filings import check_bundle, held, verify
    verified, absent = {}, set()
    for key in filter(None, expected.values()):
        regular, original, text = key + ".zip", key + ".source.zip", key + ".text.json"
        if held(stored, key):
            require(regular in stored, "held filing awaiting verified resolution")
            proof, body, pages = verify(client, stored, key)
            data = client.download_bytes(stored[regular]["id"])
            require(archive.checksum(data) == check_file(stored[regular], regular),
                    "held filing archive changed")
            check_bundle(data, proof, body, pages)
            verified[key] = [archive.checksum(data), proof["resolution_sha256"]]
            continue
        if regular in stored:
            require(original not in stored and text not in stored, "multiple filing receipts")
            verified[key] = [check_file(stored[regular], regular)]
        elif original in stored:
            require(text in stored, "deferred text pending")
            verified[key] = [check_file(stored[k], k) for k in (original, text)]
        else:
            require(text not in stored, "orphaned filing text")
            absent.add(key)
    if absent:
        # Only use the original, checksummed collection manifests, never a prior disposition.
        for key in absent & archive.retained_batch_keys(client):
            verified[key] = ["retained_pdf_and_text"]
        absent.difference_update(verified)
    if absent:
        previous = archive.read_isolated_sources(client)
        for key in absent & previous.keys():
            verified[key] = [check_file(previous[key], key + ".zip")]
        absent.difference_update(verified)
    require(not absent, f"{len(absent)} missing required attachments")
    return dict(notices=len(expected), listed=len(verified), inline_only=len(expected)-len(verified),
                scope_sha256=archive.checksum(archive.pack(expected)),
                inventory_sha256=archive.checksum(archive.pack(verified)))


def verify_status(status, day):
    require(status.get("schema") == archive.VERSION and status.get("day") == day
            and "withheld_sha256" not in status and status.get("publishable", True) is True
            and status.get("missing_by_key") == {} and status.get("transport_complete") is True
            and archive._transport_complete(status), "filing transport incomplete")


def _denied_sources(steps, day, *, morning):
    """Recognise only the observed landing-page denial or its explicit dependent holds."""
    blocked = "BLOCKED_PRIOR_NSE_DENIAL"
    shared = steps["nse_reports"]["status"] == blocked
    states = {"nse_market_data": "PARTIAL_OR_BLOCKED", "nse_reports": "FAILED",
              "nse_deals": "PARTIAL_OR_BLOCKED", "reference_data": "PARTIAL",
              "bse_bhavcopy": "COMPLETE" if morning else "VALIDATED_DOWNLOAD",
              "bse_data": "COMPLETE" if morning else "PARTIAL"}
    downstream = ("nse_reports", "nse_deals", "reference_data")
    if shared:
        states.update(dict.fromkeys(downstream, blocked))
    manifests = {k: s["manifest"] for k, s in steps.items()}
    require(set(steps) == set(states)
            and all(s["ok"] is (k == "bse_bhavcopy" or (morning and k == "bse_data"))
                    and s["status"] == manifests[k]["status"] == states[k]
                    for k, s in steps.items()), "unsupported upstream failure")
    market, reports, deals = (manifests[k] for k in ("nse_market_data", "nse_reports", "nse_deals"))
    require(market["report_date"] == day, "wrong market date")
    if morning:
        stamp = datetime.fromisoformat(day).strftime("%d%m%Y")
        files = market["files"]
        error = files["equity_delivery"]["reason"]
        names = dict(equity_delivery="sec_bhavdata_full_"+stamp+".csv", indices="ind_close_all_"+stamp+".csv")
        require(files == {key: dict(file=name, status="UNAVAILABLE", reason=error)
                          for key, name in names.items()}, "unverified morning market failure")
    else:
        error = market["datasets"][0]["error"]
        require(sorted(d["dataset"] for d in market["datasets"]) == ["equity_delivery", "indices"]
                and all(d["status"] == "UNAVAILABLE_REQUIRED_DATE" and d["required_date"] == day
                        and d["observation"] == {"state": "PAGE_FAILED", "page_http_status": 403}
                        and d["error"] == error for d in market["datasets"]),
                "unverified evening market failure")
    urls = ("https://www.nseindia.in/all-reports", "https://www.nseindia.com/all-reports")
    require(error in {f"NseAccessDenied: NSE access denied: {url} (HTTP 403, title='Access Denied')"
                      for url in urls}, "unverified NSE source failure")
    if shared:
        for key in downstream:
            empty = dict(fetches={}) if key == "reference_data" else dict(datasets=[])
            expected = dict(status=blocked, blocked_by="nse_market_data", network_attempted=False,
                            report_date=day, retry_policy="NONE", **empty)
            require(manifests[key] == expected and manifests[key]["network_attempted"] is False,
                    "unverified dependent hold")
        return manifests
    page = reports["reports_page"]
    denial = f"NSE access denied: {page['url']} (HTTP 403, title='Access Denied')"
    require(reports["report_date"] == day == deals["report_date"]
            and page["url"] in urls and page["status"] == 403 and page["title"] == "Access Denied"
            and error == reports["error"] == "NseAccessDenied: " + denial == "NseAccessDenied: " + deals["navigation_error"]
            and reports["datasets"] == deals["datasets"] == [], "unverified NSE source failure")
    refs = manifests["reference_data"]["fetches"]
    sectors = refs["symbol_sector_map"]
    require(set(refs) == {"equity_l", "symbol_sector_map", "etf_list", "ca_feed"}
            and refs["equity_l"]["status"] == "failed"
            and refs["equity_l"]["error"] == "HTTPError: 403 Client Error for url: "
            "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv"
            and sectors["status"] == "partial" and sectors["indices_loaded"] > 0
            and len(sectors["indices_failed"]) == sectors["indices_expected"]-sectors["indices_loaded"] > 0
            and all(e.endswith(" (HTTP 403)") for e in sectors["indices_failed"])
            and all(refs[k]["status"] == "failed" and refs[k]["method"] == "NSE_VISIBLE_PAGE"
                    and refs[k]["error"] == "PermissionError: NSE reference page unavailable"
                    for k in ("etf_list", "ca_feed")), "unknown reference failure")
    return manifests


def _denied_morning(run_dir, day, summary):
    """Retain independent BSE evidence only for a complete, stable morning capture."""
    from datetime import timedelta
    from titan.ingest import bse_bhavcopy, bse_data
    from titan.pipeline.morning_coverage import snapshot

    started = datetime.fromisoformat(summary["started_at_ist"]).astimezone(IST)
    prior = bse_data.dataset_dates(started)["eod_date"]
    require(summary["job"] == "ingest-morning" and prior < day == started.date().isoformat(),
            "unexpected morning session")
    manifests = _denied_sources(summary["steps"], prior, morning=True)
    bhav, bse = manifests["bse_bhavcopy"], manifests["bse_data"]
    name = "BhavCopy_BSE_CM_0_0_0_" + prior.replace("-", "") + "_F_0000.csv"
    ref = bhav["files"]["bse"]
    path = run_dir / "bse_bhavcopy" / name
    require(bhav["report_date"] == prior and set(bhav["files"]) == {"bse"}
            and ref["file"] == name and ref["status"] == "REUSED"
            and datetime.fromisoformat(ref["acquired_at"]).utcoffset() is not None
            and datetime.fromisoformat(ref["acquired_at"]).astimezone(IST).date().isoformat() == prior
            and path.is_file() and not path.is_symlink() and 0 < path.stat().st_size <= bse_data.MAX_BYTES,
            "invalid cash file reuse")
    raw = path.read_bytes()
    require(archive.checksum(raw) == ref["sha256"], "changed cash file")
    bse_bhavcopy.validate(raw, datetime.fromisoformat(prior).date())
    plan = bse["date_plan"]
    dates = dict(announcements=day, asm=prior, gsm=prior, corporate_actions=day)
    require(bse["requested_report_date"] == plan["event_date"] == day
            and plan["announcement_from_date"] == plan["eod_date"] == prior
            and sorted(d["dataset"] for d in bse["datasets"]) == sorted(dates)
            and all(d["requested_report_date"] == dates[d["dataset"]]
                    and d["status"] == "VALIDATED_DATED_RECORDS"
                    and d["access_errors"] == [] and not d.get("error") and not d.get("download_errors")
                    and d["page_http_status"] == 200 and d["responses"]
                    and all(r["http_status"] == 200 for r in d["responses"])
                    for d in bse["datasets"]), "incomplete morning collection")
    record, = [d for d in bse["datasets"] if d["dataset"] == "announcements"]
    daily = record["daily_reconciliation"]
    first = datetime.fromisoformat(prior).date()
    window = [(first + timedelta(days=i)).isoformat() for i in range((started.date()-first).days+1)]
    require(record["pagination_stable"] is True
            and [d["date"] for d in daily] == window
            and record["requests"] == [q for d in daily for q in d["requests"]]
            and sum(d["expected_rows"] for d in daily) == record["expected_rows"]
            and all(d["pagination_stable"] is d["unique_ids"] is d["record_dates_match"] is True
                    and d["status"] == "VALIDATED_DATED_RECORDS" and d["duplicate_records"] == 0
                    and d["expected_rows"] == d["captured_unique_rows"] for d in daily),
            "unstable morning announcements")
    previous = datetime.fromisoformat(record["started_at"])
    for dated in daily:
        total = dated["expected_rows"]
        pages = max(1, (total+49)//50)
        visits = [(n, False) for n in range(1, pages+1)]
        visits += [(n, True) for n in range(pages-1, 0, -1)] if pages > 1 else [(1, False)]
        require([(q["page_number"], q["backward"]) for q in dated["requests"]] == visits,
                "missing morning return verification")
        for q in dated["requests"]:
            stamp = datetime.fromisoformat(q["retrieved_at"])
            matches = [r for r in record["responses"] if r["method"] == "GET"
                       and r.get("sha256") == q["sha256"] and r["url"] == q["url"]
                       and r["bytes"] == q["bytes"]
                       and previous < datetime.fromisoformat(r["response_observed_at"])
                       <= datetime.fromisoformat(r["retrieved_at"]) <= stamp]
            require(len(matches) == 1 and q["official_rows"] == total, "unverified morning page")
            previous = stamp
    snapshot(run_dir, "ingest-morning", day)


def _denied_eod(run_dir, day, summary):
    """Evidence only. Match a specific NSE access failure and a quarantined earlier edition."""
    from io import BytesIO
    from zipfile import ZipFile
    from titan.ingest import bse_bhavcopy, bse_data
    from titan.pipeline.morning_coverage import snapshot

    require(summary["job"] == "ingest-eod", "unexpected evening session")
    manifests = _denied_sources(summary["steps"], day, morning=False)

    def read(path, ref):
        require(path.is_file() and not path.is_symlink() and 0 < path.stat().st_size == ref["bytes"]
                <= bse_data.MAX_BYTES, "missing evidence file")
        raw = path.read_bytes()
        require(archive.checksum(raw) == ref["sha256"], "changed evidence file")
        return raw

    bhav = manifests["bse_bhavcopy"]
    name = "BhavCopy_BSE_CM_0_0_0_" + day.replace("-", "") + "_F_0000.csv"
    raw = read(run_dir / "bse_bhavcopy" / name, bhav)
    _, validated = bse_bhavcopy.validate(raw, datetime.fromisoformat(day).date())
    require(bhav["filename"] == name and all(bhav[k] == v for k, v in validated.items())
            and bhav["source_url"] == "https://www.bseindia.com/download/BhavCopy/Equity/"
            + name[:-3]+"CSV", "unverified BSE cash file")
    bse = manifests["bse_data"]
    states = {k: "VALIDATED_DATED_RECORDS" for k in
              ("announcements", "delivery", "bulk_block", "asm", "gsm", "breadth", "corporate_actions")}
    states.update(regulatory_files="PARTIAL", high_low="VALIDATED_SNAPSHOT", security_master="VALIDATED_SNAPSHOT")
    require(sorted(d["dataset"] for d in bse["datasets"]) == sorted(states)
            and bse["requested_report_date"] == day == bse["date_plan"]["eod_date"]
            and all(d["status"] == states[d["dataset"]] and d["requested_report_date"] == day
                    and d["access_errors"] == [] and not d.get("error") and d["page_http_status"] == 200
                    and d["responses"] and all(r["http_status"] == 200 for r in d["responses"])
                    and (d["dataset"] == "regulatory_files" or not d.get("download_errors"))
                    for d in bse["datasets"]), "unverified BSE collection")
    reg, = [d for d in bse["datasets"] if d["dataset"] == "regulatory_files"]
    download, = reg["downloads"]
    earlier = datetime.fromisoformat(reg["observed_edition"]).date()
    require(reg["edition_state"] == "PENDING_PUBLICATION" and earlier.isoformat() == reg["observed_edition"] < day
            and reg["record_dates_match"] is False and reg["trading_access"] == "Unknown"
            and reg["exports"] == reg["archive_members"] == [] and download["file"] == "00_scrip.zip"
            and download["source_url"] == bse_data.SCRIP_URL and download["method"] == "browser_download"
            and reg["download_candidates"] == [bse_data.SCRIP_URL], "unknown regulatory gap")
    raw = read(run_dir / "bse_data" / "regulatory_files" / "00_scrip.zip", download)
    with ZipFile(BytesIO(raw)) as z:
        require(sum(entry.file_size for entry in z.infolist()) <= 4*bse_data.MAX_BYTES
                and download["validation"]["members"] == [dict(name=e.filename, bytes=e.file_size)
                                                         for e in z.infolist()], "invalid regulatory receipt")
    bse_data.regulatory_tables(raw, earlier.isoformat())
    try:
        bse_data.regulatory_tables(raw, day)
    except ValueError as exc:
        require(str(exc).startswith("Expected only BSE_EQ_SCRIP_")
                and reg["download_errors"] == [dict(url=bse_data.SCRIP_URL, error=str(exc))],
                "contradictory regulatory failure")
    else:
        raise ValueError("Current edition contradicts the recorded quarantine")
    snapshot(run_dir, "ingest-eod", day)


def _bse_denied(part):
    """An exchange-wide refusal blocks new BSE requests, including cross-dataset denials."""
    if not isinstance(part, dict):
        return True
    messages = " ".join(str(part.get(k, "")) for k in
                        ("error", "navigation_error", "reason", "download_errors", "page_title"))
    denied = re.search(r"\b(?:PermissionError|Access Denied|ACCESS_BLOCKED|denied access|"
                       r"access challenge|HTTP(?: status)?[: ]+(?:401|403|429)|"
                       r"(?:401|403|429) Client Error)\b", messages, re.I)
    return bool(denied or part.get("access_errors") or part.get("status") == "ACCESS_BLOCKED"
                or any(str(part.get(k)) in {"401", "403", "429"}
                       for k in ("status", "page_http_status", "http_status"))
                or any(_bse_denied(child) for group in ("datasets", "responses", "requests", "downloads")
                       for child in part.get(group, ())))


def _held_day(directory, daily, record, notices, prior):
    """Verify one dated traversal against the disclosure record and same-page link evidence."""
    from collections import defaultdict
    from urllib.parse import parse_qs
    from titan.ingest import bse_data

    def read(ref, name):
        path = directory / name
        require(ref["file"] == name and not path.is_symlink() and path.is_file()
                and 0 < path.stat().st_size == ref["bytes"] <= bse_data.MAX_BYTES,
                "missing announcement receipt")
        raw = path.read_bytes()
        require(archive.checksum(raw) == ref["sha256"], "changed announcement receipt")
        return parse(raw)

    day, count = daily["date"], daily["expected_rows"]
    require(type(count) is int and 0 <= count <= 50000 and count == daily["captured_unique_rows"]
            and daily["status"] == "VALIDATED_DATED_RECORDS"
            and daily["unique_ids"] is daily["record_dates_match"] is True
            and daily["duplicate_records"] == 0, "unverified dated capture")
    pages = max(1, (count + 49)//50)
    visits = [(n, False) for n in range(1, pages+1)]
    visits += [(n, True) for n in range(pages-1, 0, -1)] if pages > 1 else [(1, False)]
    require(len(visits) == len(daily["requests"]), "incomplete dated capture")
    witnesses, records = defaultdict(set), {}
    date_arg = day.replace("-", "")
    for i, (request, (page, reverse)) in enumerate(zip(daily["requests"], visits)):
        retrieved = datetime.fromisoformat(request["retrieved_at"])
        base, _, query = request["url"].partition("?")
        require(base == "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
                and parse_qs(query, keep_blank_values=True, strict_parsing=True) == dict(
                    pageno=[str(page)], strCat=["-1"], strPrevDate=[date_arg], strScrip=[""],
                    strSearch=["P"], strToDate=[date_arg], strType=["C"], subcategory=["-1"])
                and request["page_number"] == page and request["backward"] is reverse
                and request["http_status"] == 200 and prior < retrieved <= datetime.fromisoformat(record["finished_at"]),
                "unverified dated page")
        matches = [r for r in record["responses"] if r["method"] == "GET" and r["http_status"] == 200
                   and r.get("sha256") == request["sha256"] and r["url"] == request["url"]
                   and r["bytes"] == request["bytes"]
                   and prior < datetime.fromisoformat(r["response_observed_at"])
                   <= datetime.fromisoformat(r["retrieved_at"]) <= retrieved]
        require(len(matches) == 1, "ambiguous page clock")
        prior = retrieved
        stem = day + ("_ann_recheck_" if reverse else "_ann_page_") + f"{page:03d}"
        if i == pages == 1:
            stem += "_recheck"
        body = read(request, stem + ".json")
        dom = read(request["after_dom"], stem + "_after_dom.json")
        official = request["official_rows"]
        require(dom["url"] in (record["source_url"], record["source_url"].removesuffix(".html"))
                and dom["text"].strip() and not bse_data.page_blocked(dom["text"])
                and type(official) is int and 0 <= official <= count
                and (not daily["pagination_stable"] or daily.get("row_count_changes") or official == count)
                and len(body["Table1"]) == 1 and str(body["Table1"][0]["ROWCNT"]) == str(official)
                and len(body["Table"]) == min(50, official - (page-1)*50), "page or UI conflict")
        urls = defaultdict(set)
        for a in dom["links"]:
            url = a.get("url") or ""
            if name := archive.attachment(url):
                urls[name].add(url)
        for row in body["Table"]:
            news = row["NEWSID"].strip().lower()
            notice = notices[news]
            when = archive._announcement_public_time(row)
            name = str(row.get("ATTACHMENTNAME") or "").strip()
            require(when and when.astimezone(IST).date().isoformat() == day and when <= retrieved
                    and name == notice["attachment"] and str(row["SCRIP_CD"]).strip() == notice["scrip_code"]
                    and row["NEWSSUB"].strip() == notice["subject"]
                    and when == archive._announcement_public_time({"NEWS_DT": notice["news_dt"]})
                    and (news not in records or bse_data._same_announcement_page([records[news]], [row])),
                    "conflicting announcement identity or evidence")
            records[news] = row
            witnesses[news].update(urls[name])
    require(len(records) == count, "missing or duplicate disclosure identity")
    return witnesses, prior


def _held_window(directory, day, started, doc, summary, record, items):
    """Current schema. Trust dated BSE evidence independently of unrelated NSE results."""
    from collections import Counter
    from datetime import timedelta
    from titan.common.calendar_gate import RunMode, evaluate_calendar_gate
    from titan.ingest.bse_data import dataset_dates
    from titan.pipeline.morning_coverage import snapshot
    run = doc["run_metadata"]
    steps = summary["steps"]
    step = steps["bse_data"]
    bse = step["manifest"]
    plan = bse["date_plan"]
    calendar = evaluate_calendar_gate(RunMode(run["mode"]), day)
    trading = run["is_trading_day"]
    require(calendar.exchange_calendar_checked and not calendar.is_special_session
            and trading is calendar.is_trading_day
            and run["cutoff_time_ist"] == calendar.cutoff_time_ist
            and (trading or (run["mode"] == "EVENING_DISCOVERY"
                             and run["market_closure"]["outcome_status"] == "NO_TRADING_SESSION"
                             and "momentum_scan" not in doc)), "unknown trading or closure session")
    if not trading:
        from titan.pipeline.preliminary import _closed_evening
        _closed_evening(doc, dict(session=day, target=doc["handoff"]["target"], cutoff=run["cutoff_time_ist"]))
    expected = dataset_dates(started.astimezone(IST))
    require(plan["event_date"] == bse["requested_report_date"] == day == expected["event_date"]
            and plan["eod_date"] == expected["eod_date"]
            and plan["announcement_from_date"] == record["requested_from_date"] <= expected["announcement_from_date"]
            and step["status"] == bse["status"] in ("COMPLETE", "PARTIAL")
            and step["ok"] is (bse["status"] == "COMPLETE")
            and started <= datetime.fromisoformat(bse["started_at"]) <= datetime.fromisoformat(record["started_at"])
            and datetime.fromisoformat(record["finished_at"]) <= datetime.fromisoformat(bse["finished_at"])
            <= datetime.fromisoformat(summary["finished_at_ist"])
            and record["response_clock"] == "RESPONSE_AND_BODY_V1"
            and not record.get("error") and not record.get("download_errors")
            and record["access_errors"] == [] and not _bse_denied(bse)
            and not _bse_denied(steps.get("bse_bhavcopy", {}))
            and not _bse_denied(steps.get("bse_bhavcopy", {}).get("manifest", {})),
            "inconsistent or denied BSE source")
    child = directory.parent / "manifest.json"
    require(not child.is_symlink() and parse(child.read_bytes()) == bse, "changed source manifest")
    first = datetime.fromisoformat(plan["announcement_from_date"]).date()
    days = record["daily_reconciliation"]
    require(days and days[-1]["date"] == day
            and all(row["date"] == (first + timedelta(days=i)).isoformat()
                    and (row["pagination_stable"] is True or i == len(days)-1)
                    for i,row in enumerate(days))
            and record["requests"] == [q for row in days for q in row["requests"]]
            and record["expected_rows"] == sum(row["expected_rows"] for row in days),
            "truncated, duplicate or displaced announcement coverage")
    # Re-verify the immutable export, including the existing mixed-count safeguards.
    snapshot(directory.parents[1], summary["job"], day)
    notices = {row["news_id"].lower(): row for row in doc["incoming_evidence"]["bse_announcements"]["rows"]}
    seen, prior = {}, datetime.fromisoformat(record["started_at"])
    for daily in days:
        observed, prior = _held_day(directory, daily, record, notices, prior)
        require(seen.keys().isdisjoint(observed), "cross-date announcement collision")
        seen.update(observed)
    require(seen.keys() == notices.keys(), "page and digest inventories differ")
    aliases = Counter(row["attachment"].casefold() for row in notices.values() if row["attachment"])
    for item in items:
        if item["state"] != "Listed":
            continue
        if aliases[item["attachment"].casefold()] > 1 or len(seen[item["news"]]) > 1:
            item.update(state="Ambiguous link", url="")
        elif not seen[item["news"]]:
            item.update(state="Missing link", url="")
        else:
            require(seen[item["news"]] == {item["url"]}, "foreign attachment link")


def withheld_capture(directory, day, started, checksum, items, issues):
    """Authenticate an independent BSE capture. Never authorize a review or a new scan."""
    from titan.pipeline.withheld_review import pack
    run_dir = directory.parents[1]
    job, = [job for job, name in archive.JOBS.items() if name == run_dir.parent.name]
    now = datetime.now(IST)
    require(not issues and items and archive.filing_limit(started, now, job) > 0,
            "incomplete or expired capture")
    mode = MODES[job.split("-", 1)[1]]
    folder = directory.parents[4] / "processed"
    require(directory.parts[-4:] == (archive.JOBS[job], day, "bse_data", "announcements")
            and not any(p.is_symlink() for p in (directory, directory.parent, run_dir, run_dir.parent,
                         run_dir / "ingest_summary.json", directory / "manifest.json", folder))
            and not any((folder/name).is_symlink() for name in NAMES), "untrusted held source path")
    raw = {name: (folder / name).read_bytes() for name in NAMES}
    _, body = pack(raw, NAMES, mode, day, started, "UPSTREAM")
    require(archive.checksum(body) == checksum, "withheld readback changed")
    doc = parse(raw[DIGEST])
    summary = parse((run_dir / "ingest_summary.json").read_bytes())
    steps = summary["steps"]
    trading = summary["is_trading_day"]
    require(type(trading) is bool and doc["run_metadata"]["is_trading_day"] is trading
            and summary["job"] == archive.JOBS[job] and summary["date_tag"] == day
            and summary["started_at_ist"] == started.isoformat() and steps
            and all(type(s["ok"]) is bool for s in steps.values()), "unexpected failure context")
    # A failure in the formal pipeline can also hold a completed ingestion.
    passed = sum(s["ok"] for s in steps.values())
    if trading:
        state = "COMPLETE" if passed == len(steps) else "PARTIAL" if passed else "FAILED"
        require(summary["status"] == state and set(steps) == {
                "nse_market_data", "nse_reports", "nse_deals", "bse_bhavcopy", "bse_data", "reference_data"},
                "unexpected trading context")
    else:
        require(job == "run-evening" and summary["status"] == ("PRELIMINARY" if passed else "PARTIAL_OR_BLOCKED")
                and set(steps) == {"bse_data"}, "unexpected closure context")
    bse = steps["bse_data"]["manifest"]
    manifest = parse((directory / "manifest.json").read_bytes())
    observed, = [d for d in bse["datasets"] if d["dataset"] == "announcements"]
    modern = bse.get("schema_version") == 2
    if modern:
        _held_window(directory, day, started, doc, summary, manifest, items)
    elif ("schema_version" in bse or not trading or summary["status"] != "PARTIAL"
          or steps["nse_market_data"]["ok"] is not False):
        raise ValueError("Unsupported legacy receipt")
    # Keep the original narrow rules for older envelopes without v2 provenance.
    elif all(step["ok"] is True for k, step in steps.items() if k != "nse_market_data"):
        require(steps["bse_data"]["status"] == bse["status"] == "COMPLETE", "partial BSE capture")
    elif job == "run-morning":
        require(all(steps[k]["ok"] is False for k in ("nse_reports", "nse_deals", "reference_data"))
                and all(steps[k]["ok"] is True for k in ("bse_bhavcopy", "bse_data")),
                "not a complete morning BSE capture with a shared NSE failure")
        _denied_morning(run_dir, day, summary)
    else:
        require(job == "run-evening", "not an isolated NSE price failure")
        _denied_eod(run_dir, day, summary)
    require(bse["date_plan"]["historical_replay"] is False
            and bse["date_plan"]["announcement_window_truncated"] is False
            and not any(d.get("access_errors") for d in bse["datasets"])
            and manifest == {k:v for k,v in observed.items() if k not in ("execution_calendar_date", "date_policy")}
            and manifest["source_url"] == "https://www.bseindia.com/corporates/ann.html"
            and manifest["page_http_status"] == 200 and manifest["status"] == "VALIDATED_DATED_RECORDS"
            and manifest["record_dates_match"] is manifest["unique_ids"] is True
            and started <= datetime.fromisoformat(manifest["started_at"])
            <= datetime.fromisoformat(manifest["finished_at"]) <= datetime.fromisoformat(summary["finished_at_ist"])
            <= datetime.fromisoformat(doc["run_metadata"]["completion_time_ist"]) <= now,
            "unknown or denied BSE capture")
    for receipt in manifest["daily_reconciliation"]:
        require(receipt["requests"] and all(
            r["url"].startswith("https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/")
            and r["http_status"] == 200
            and datetime.fromisoformat(r["retrieved_at"]) <= datetime.fromisoformat(manifest["finished_at"])
            for r in receipt["requests"]), "invalid BSE request provenance")
    expected = scope(doc)
    require(len(items) == len(expected) == manifest["expected_rows"] == manifest["captured_unique_rows"]
            and {r["news"] for r in items} == set(expected)
            and all((not r["attachment"] and r["state"] == "No attachment shown" and expected[r["news"]] is None)
                    or (r["attachment"] and archive.request_key(r) == expected[r["news"]]
                        and ((r["state"] == "Listed" and archive.attachment(r["url"]) == r["attachment"])
                             or (modern and r["state"] in ("Ambiguous link", "Missing link") and not r["url"])))
                    for r in items),
            "attachment or identity conflict")


def result(client, stored, ref, doc, expected, digest, started, now):
    require(ref["digest"] == digest, "worker digest mismatch")

    def read(name, checksum):
        item = stored[name]
        require(check_file(item, name) == checksum, "receipt metadata mismatch")
        raw = client.download_bytes(item["id"])
        require(archive.description(raw, name) == item["description"], "receipt readback mismatch")
        return raw

    run = doc["run_metadata"]
    name = ref["status"]
    require(re.fullmatch(r"status-[0-9]{20}[.]json", name), "invalid status reference")
    status = parse(read(name, ref["status_hash"]))
    verify_status(status, run["session_date"])
    plan = status["plan"]
    require(plan == name.replace("status-", "plan-", 1), "status and capture differ")
    capture = parse(read(plan, stored[plan]["sha256Checksum"]))
    require(capture["day"] == status["day"] and not capture["issues"]
            and started <= datetime.fromisoformat(capture["as_of"])
            <= datetime.fromisoformat(status["finished"]) <= now, "foreign capture")
    seen = {row["news"]: row for row in capture["captured"]}
    require(len(seen) == len(capture["captured"]), "ambiguous capture")
    for news, key in expected.items():
        row = seen[news]
        require((key and row["state"] == "Listed" and key == archive.request_key(row))
                or (not key and not row["attachment"] and row["state"] == "No attachment shown"),
                "capture and digest disagree")
    proof = dict(status_file=name, status_sha256=ref["status_hash"], finished=status["finished"],
                 pending_downloads=0, pending_text=0)
    if needs_research_join(doc):
        name, checksum = ref["research"], ref["research_hash"]
        require(name and re.fullmatch(r"research-\d{8}T\d{12}-[0-9a-f]{64}[.]json", name)
                and name.endswith("-" + checksum + ".json"), "research receipt missing")
        cutoff = now if run["is_trading_day"] else min(now, datetime.fromisoformat(run["cutoff_time_ist"]))
        worker = worker_record(read(name, checksum), digest, doc, cutoff)
        require(worker.pop("filing_status") == status, "research and worker status differ")
        proof.update(research_file=name, research=worker)
    return proof


@contextmanager
def _phase(job, label):
    """Independent timings. Successful return from a step is not issuance."""
    t = monotonic()
    returned = False
    try:
        yield
        returned = True
    finally:
        logging.getLogger(__name__).info(
            "TITAN_HANDOFF job=%s phase=%s returned=%s duration_s=%.3f",
            job, label, returned, monotonic() - t)


def _pm_missing(job, staging, day, started, recovery=None):
    from titan.ingest.postmarket_filings import scheduled as collect_new
    with _phase(job, "postmarket_missing"):
        if recovery is None:
            collect_new(staging, day, started)
        else:
            collect_new(staging, day, started, recovery=recovery)


def _local_hashes(raw):
    require(set(raw) == set(NAMES) and all(raw.values()), "incomplete local publication")
    return {k: sha256(v).digest() for k, v in raw.items()}


def _stage(sync, job, staging, day, started, concurrent_capture, partial=None):
    """The isolated attachment process writes only private evidence and its own token.

    Keep the Drive client on its original thread. Join before attempting publication,
    even if the worker fails or the staging writer itself must abort.
    """
    from concurrent.futures import ThreadPoolExecutor
    from titan.pipeline.publication_sync import snapshot

    def stage():
        with _phase(job, "sync"):
            sync.sync_up()

    if not concurrent_capture:
        stage()
        return None

    def prepare():
        # Do the same local publication validation as sync_up before opening a browser.
        # Keep a separate hash binding across the independent staging transfer.
        with _phase(job, "preflight"):
            return _local_hashes(snapshot(staging.parent / "processed", sync.frozen_dir,
                                          job=job, session=day))

    try:
        before = prepare()
    except Exception:
        stage()  # Retain the ordinary staging and error path. No browser allowed.
        if partial is not None:
            return None
        raise
    recovery = None if partial is None else dict(
        summary=partial, publication={k:v.hex() for k,v in before.items()})
    with ThreadPoolExecutor(max_workers=1) as pool:
        task = pool.submit(_pm_missing, job, staging, day, started, recovery)
        stage()
    return before, task


def _offer(sync, staged, job, staging, day, started, scheduled, held, stage):
    from titan.pipeline.preliminary import enabled
    if not (enabled() and scheduled is True and held and staged and staging is not None
            and job in ("run-morning","run-evening","run-postmarket")):
        return
    log = logging.getLogger(__name__)
    try:
        from titan.pipeline.publication_sync import publish_preliminary
        ref = publish_preliminary(sync, staged, job, staging, day, started, held, stage)
        # The reference is returned only after index readback. Its hash needs separate delivery.
        from titan.pipeline.preliminary import encode, sha
        pin = encode(ref)
        sync.private_review_reference = ref
        log.info("TITAN_PRIVATE_PRELIMINARY run=%s pin_sha256=%s",
                 ref["slot"]["run"], sha(pin))
        return ref
    except Exception as exc:
        # Preserve the original error. Refusing a subset must never convert it to success.
        log.warning("TITAN_PRIVATE_WITHHELD stage=%s reason=%s",stage,type(exc).__name__)


def release(sync, job, staging, day, started, scheduled, ok, trading):
    """The CLI stages once, runs at most one worker, then explicitly releases the review."""
    pm = job == "run-postmarket" and scheduled and trading is True and staging is not None
    partial = None
    if ok is False and pm and scheduled is True:
        from titan.ingest.postmarket_filings import partial_receipt
        partial = partial_receipt(staging, day, started)
    concurrent_capture = bool((ok or partial) and pm and (staging / "ingest-postmarket" / day /
                              "bse_postmarket_snapshots" / "announcements" / "manifest.json").is_file())
    from titan.pipeline.preliminary import enabled
    if pm and scheduled is True and ok is False and partial is None and enabled():
        # This child has its own one-shot reservation, verified pages and Drive client.
        # A missing morning publication cannot suppress work on current observations.
        from concurrent.futures import ThreadPoolExecutor
        from titan.ingest.postmarket_filings import scheduled_observations
        with ThreadPoolExecutor(max_workers=1) as pool:
            observed_task = pool.submit(scheduled_observations, staging, day, started)
            try:
                overlap = _stage(sync, job, staging, day, started, False, None)
            finally:
                try:
                    status = observed_task.result()
                    logging.getLogger(__name__).info("TITAN_PM_OBSERVED status=%s", status)
                except Exception as exc:
                    logging.getLogger(__name__).warning("TITAN_PM_OBSERVED_HELD reason=%s", type(exc).__name__)
    else:
        overlap = _stage(sync, job, staging, day, started, concurrent_capture, partial)
    return _finish_release(sync, job, staging, day, started, scheduled, ok, trading, pm, overlap)


def _finish_release(sync, job, staging, day, started, scheduled, ok, trading, pm, overlap):
    from titan.pipeline.withheld_review import preserve
    staged = getattr(sync, "_daily_snapshot", None)
    if not ok:
        with _phase(job, "preserve_upstream"):
            held = preserve(sync, staged, job, day, started, scheduled, "UPSTREAM")
        if overlap is not None:
            # Recovery can retain original bytes only. The dispatch still returns failure.
            before, task = overlap
            try:
                task.result()
            except Exception as exc:
                logging.getLogger(__name__).error(
                    "TITAN_PM_RECOVERY_HELD upstream=FAILED reason=%s", type(exc).__name__)
            if not staged or _local_hashes(staged[1]) != before:
                logging.getLogger(__name__).error("TITAN_PM_RECOVERY_HELD publication drift")
                return
        elif (held and scheduled is True and staging is not None
                and (trading is True or (trading is False and job == "run-evening"
                     and (staging / archive.JOBS[job] / day / "bse_data" / "announcements" / "manifest.json").is_file()))
                and job in archive.JOBS and (staging / archive.JOBS[job] / day / "ingest_summary.json").is_file()
                and not marker(staging.parent / "processed", started.isoformat()).exists()):
            # Preserve the original immutable hold. The bounded evidence-only child
            # finishes before the private reader snapshots eligible filing receipts.
            with _phase(job, "isolated_capture"):
                try:
                    archive.after_sync(job, staging, day, started, withheld=held)
                except Exception as exc:
                    logging.getLogger(__name__).warning("TITAN_CAPTURE_HELD reason=%s", type(exc).__name__)
        _offer(sync, staged, job, staging, day, started, scheduled, held, "UPSTREAM")
        return
    stage = "FILING"
    try:
        if overlap is not None:
            before, task = overlap
            task.result()
            require(staged and _local_hashes(staged[1]) == before,
                    "publication changed during parallel staging")
        elif pm:
            _pm_missing(job, staging, day, started)
        if job in archive.JOBS and scheduled:
            directory = staging / archive.JOBS[job] / day / "bse_data" / "announcements"
            if trading or (directory / "manifest.json").is_file():
                require(not marker(staging.parent / "processed", started.isoformat()).exists(),
                        "worker already observed")
                with _phase(job, "filing_worker"):
                    if archive.after_sync(job, staging, day, started) is not True:
                        raise RuntimeError("Filing stage incomplete. Preserve this run and resume only missing work.")
        stage = "PUBLICATION_UNCONFIRMED"
        with _phase(job, "publication"):
            sync.publish_daily((started, scheduled, ok))
    except Exception:
        with _phase(job, "preserve_failure"):
            held = preserve(sync, staged, job, day, started, scheduled, stage)
        if stage == "FILING":
            _offer(sync, staged, job, staging, day, started, scheduled, held, stage)
        raise


def authorize(client, raw, job, staging, context):
    """Called after staging, before the first write of recall, digest or receipt."""
    require(context and context[2] is True, "upstream stage unsuccessful")
    started, scheduled, _ = context
    doc, receipt = parse(raw[DIGEST]), parse(raw[RECEIPT])
    run = doc["run_metadata"]
    require(run == receipt["run"] and MODES[job.split("-", 1)[1]] == run["mode"]
            and type(run["is_trading_day"]) is bool, "incorrect publication context")
    day = run["session_date"]
    digest = archive.checksum(raw[DIGEST])
    folder = staging.parent / "processed"
    require(not scheduled or (day == started.astimezone(IST).date().isoformat()
            and started <= datetime.fromisoformat(run["completion_time_ist"])
            <= datetime.fromisoformat(doc["generated_at_ist"]) <= datetime.now(IST)),
            "stale or future snapshot")
    ann = doc["incoming_evidence"]["bse_announcements"]
    if run["mode"] == "EVENING_DISCOVERY" and not run["is_trading_day"] and not ann["rows"]:
        # An empty list alone cannot establish a zero even when upstream reports success.
        needs_research_join(doc)  # Validate the closure even when a verified zero skips the worker.
        acquisition = ann.get("acquisition")
        require(ann["rows"] == [] and isinstance(acquisition, dict)
                and acquisition.get("status") == "VERIFIED_ZERO"
                and all(type(source.get(key)) is int and source[key] == 0
                        for source, keys in (
                            (ann, ("total_raw", "total_unique")),
                            (acquisition, ("source_rows", "public_by_cutoff",
                                           "excluded_unknown_time", "excluded_after_cutoff")))
                        for key in keys),
                "unverified closed-evening zero")
    closed = (not run["is_trading_day"] and run.get("market_closure", {}).get("outcome_status")
              == "NO_TRADING_SESSION" and not ann["rows"] and ann["total_raw"] == ann["total_unique"] == 0
              and not doc["triage_summary"]["pending_items"])
    gate = dict(status="NO_TRADING_SESSION" if closed else "VERIFIED_FILING_INPUTS",
                source_digest_sha256=digest, run_id=run["run_id"], trade_clearance=False,
                forecast_credit=False, assessment_complete=False)
    if not closed:
        expected = scope(doc)
        if run["mode"] == "POST_MARKET_REVIEW":
            validate_inventory(doc)
            prior = doc["postmarket_continuity"]
            require(prior["status"] == "PARENT_VERIFIED" and not prior["conflicts"]
                    and prior["worker"]["status"] == "VERIFIED_RESEARCH_ONLY",
                    "unverified morning continuity")
            verify_status(prior["worker"]["filing_status"], day)
        collect = job in archive.JOBS and scheduled
        require(collect or run["mode"] == "POST_MARKET_REVIEW"
                or not (any(expected.values()) or doc["triage_summary"]["pending_items"]),
                "discovery requires a same-run worker")
        if collect and 'review_binding' in receipt:
            # Size-bearing complete listing for the receipt gate AND subset.
            # Reject duplicate names, missing pages and incomplete searches.
            from titan.pipeline.filing_subset import _inventory
            now = datetime.now(IST)
            stored = _inventory(client, now, monotonic() + max(0, archive.filing_limit(started,now,job)-30))
        else:
            stored = files(client) if collect or any(expected.values()) else {}
        if collect:
            ref = parse(marker(folder, started.isoformat()).read_bytes())
            gate["worker"] = result(client, stored, ref, doc, expected, digest, started, datetime.now(IST))
        with _phase(job, "inventory"):
            gate.update(inventory(client, stored, expected))
    if (scheduled and not closed and job in archive.JOBS and 'review_binding' in receipt
            and (run['is_trading_day'] or run['mode']=='EVENING_DISCOVERY')):
        from titan.pipeline.ordinary_evidence import produce
        gate['ordinary_evidence_required'] = True
        with _phase(job, "ordinary_research_before_commit"):
            receipt['ordinary_research'] = produce(client, doc, raw[DIGEST], receipt, gate,
                catalogue=stored, staging=staging, started=started, clock=lambda: datetime.now(IST))
    require(all((folder / name).read_bytes() == data for name, data in raw.items()),
            "local snapshot changed during filing verification")
    receipt["filing_evidence"] = gate
    return {**raw, RECEIPT: archive.pack(receipt)}
