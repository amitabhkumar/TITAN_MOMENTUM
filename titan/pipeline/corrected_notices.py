"""Read-only comparison of separately dated BSE observations with a live digest.

All results are research leads only. The processed pointer is a private trust
anchor. A hash alone does not authenticate a public upload or prove coverage.
This module never writes staging, issue receipts, watermarks or filing plans.
"""
from collections import defaultdict
from datetime import date, datetime
from hashlib import sha256
from io import BytesIO
import json
import re
from urllib.parse import parse_qs
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile

from titan.common.calendar_gate import IST, previous_trading_day
from titan.ingest.bse_data import _same_announcement_page
from titan.ingest.filing_archive import attachment
from titan.pipeline.late_research import chain
from titan.pipeline.review_contract import parse

PREFIX = "sop_v3_corrected_notices_"
VERSION = "TITAN_CORRECTED_NOTICES_1"
EXTENSION = "TITAN_CORRECTED_NOTICES_2"
COMPLEMENT = "TITAN_CORRECTED_NOTICES_3"
UI = "https://www.bseindia.com/corporates/ann.html"
API = "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
GOOD = "VALIDATED_DATED_RECORDS"
FLAGS = dict(scope="RESEARCH_ONLY", publishable=False, forecast_credit=False, trade_clearance=False)
GUARDS = dict(FLAGS, coverage_complete=False, assessment_complete=False, updates_original=False)
ORIGINAL = ("folder_id", "execution", "collector_sha256", "receipt_id", "receipt_sha256")
HASH = r"[0-9a-f]{64}"
LIMITS = {"Plan.json": 16384, "Receipt.json": 1024**2, "Capture.zip": 32 * 1024**2}
INACTIVE = ("production", "publishable", "forecast_credit", "trade_clearance",
            "assessment_complete", "attachments_requested", "historical_substitution")


class Hold(ValueError):
    """Only fixed reason codes may be exposed in a digest."""


def require(condition, code):
    if not condition:
        raise Hold(code)


def digest(body):
    return sha256(body).hexdigest()


def identity(value):
    return digest(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode())


def stamp(value):
    t = datetime.fromisoformat(value)
    require(t.utcoffset() is not None, "TIMEZONE")
    return t.astimezone(IST)


def public(value):
    # The exchange UI emits local timestamps without an offset.
    require(re.search(r"[T ]\d{2}:\d{2}", value), "PUBLIC_TIME")
    t = datetime.fromisoformat(value)
    return t.astimezone(IST) if t.tzinfo else t.replace(tzinfo=IST)


def read(client, folder, item, limit, cutoff):
    """Check membership, immutable metadata and a byte limit before requesting the body."""
    created = stamp(item["createdTime"])
    require(created == stamp(item["modifiedTime"]) <= cutoff, "ALTERED_OR_LATE")
    require(re.fullmatch(HASH, item["sha256Checksum"]), "FILE_DIGEST")
    info = client.service.files().get(fileId=item["id"], fields=(
        "id,name,parents,trashed,size,createdTime,modifiedTime,sha256Checksum")).execute()
    require(info["parents"] == [folder] and info["trashed"] is False and all(
        item[k] == info[k] for k in ("id", "name", "createdTime", "modifiedTime", "sha256Checksum")
    ), "FILE_CHANGED")
    size = int(info["size"])
    require(0 < size <= limit, "SIZE_LIMIT")
    raw = client.download_bytes(item["id"])
    require(len(raw) == size and digest(raw) == item["sha256Checksum"], "FILE_BYTES")
    return raw, created


def revision(client, folder, day, cutoff):
    entries = {}
    items = [i for i in client.list_files(folder) if i["name"].startswith(PREFIX)
             and stamp(i["createdTime"]).date().isoformat() >= day and stamp(i["createdTime"]) <= cutoff]
    require(len(items) <= 32, "POINTER_LIMIT")
    for item in items:
        raw, at = read(client, folder, item, 8192, cutoff)
        key = digest(raw)
        require(item["name"] == PREFIX + key + ".json", "POINTER_HASH")
        p = parse(raw)
        if p["day"] != day:
            continue
        require(set(p) == set(FLAGS) | set(ORIGINAL) | {"version", "day", "recorded", "supersedes"}
                and p["version"] in (VERSION, EXTENSION, COMPLEMENT) and p["scope"] == FLAGS["scope"]
                and p["forecast_credit"] is p["trade_clearance"] is p["publishable"] is False
                and all(re.fullmatch(HASH, p[k]) for k in ("collector_sha256", "receipt_sha256"))
                and (p["supersedes"] is None or re.fullmatch(HASH, p["supersedes"]))
                and stamp(p["recorded"]) <= at and key not in entries, "POINTER")
        entries[key] = dict(p, observed=at, file_id=item["id"])
    if not entries:
        return None
    head = chain(entries)
    require(len({v["file_id"] for v in entries.values()}) == len(entries), "DUPLICATE_ID")
    require(all(p["supersedes"] is None or entries[p["supersedes"]]["observed"] <= stamp(p["recorded"])
                for p in entries.values()), "CHAIN_CLOCK")
    # Re-read every distinct source. An annotation may never replace a source.
    # A new capture requires an explicit successor to an already available pin.
    ordered = []
    while head is not None:
        ordered.append(dict(entries[head], sha256=head))
        head = entries[head]["supersedes"]
    sources = []
    for pin in reversed(ordered):
        if pin["version"] in (EXTENSION, COMPLEMENT):
            require(0 < len(sources) < 4 and all(
                pin[k] != earlier[k] for earlier in sources
                for k in ("execution", "folder_id", "receipt_id", "receipt_sha256")
            ), "UNLINKED_OR_DUPLICATE_SOURCE")
        elif sources:
            require(all(pin[k] == sources[-1][k] for k in ORIGINAL), "CHANGED_ORIGINAL")
            # A same-source annotation cannot change that source's merge policy.
            sources[-1] = dict(pin, first_recorded=sources[-1]["first_recorded"],
                               version=sources[-1]["version"])
            continue
        sources.append(dict(pin, first_recorded=stamp(pin["recorded"])))
    return dict(sources[-1], preceding=sources[:-1])


def original(client, folders, pin):
    version, = re.fullmatch(r"titan-r(\d+)-recover-[0-9a-f]{7}-[a-z0-9]+", pin["execution"]).groups()
    name = f"TITAN_R{version}_{pin['day'].replace('-', '')}_ISOLATED_ANNOUNCEMENTS"
    folder, = [x["id"] for x in folders if x["name"] == name]
    require(folder == pin["folder_id"] and not client.list_folders(folder), "FOLDER")
    listing = client.list_files(folder)
    files = {v["name"]: v for v in listing}
    require(len(listing) == len({v["id"] for v in listing}) == 3 and files.keys() == LIMITS.keys(),
            "ORIGINAL_INVENTORY")
    item = files["Receipt.json"]
    require(item["id"] == pin["receipt_id"] and item["sha256Checksum"] == pin["receipt_sha256"],
            "RECEIPT_ID")
    raw, saved = read(client, folder, item, LIMITS["Receipt.json"], pin["first_recorded"])
    receipt = parse(raw)
    start, end = stamp(receipt["start"]), stamp(receipt["finished"])
    require(start.date().isoformat() == end.date().isoformat() == pin["day"] and start <= end <= saved
            and receipt["status"] in (GOOD, "INCOMPLETE")
            and set(receipt["verified"]) == {"Plan.json", "Capture.zip"}
            and receipt["frozen_scan_unchanged"] is True, "RECEIPT_SCOPE")
    binaries, times = {}, {}
    for filename, proof in receipt["verified"].items():
        item = files[filename]
        times[filename] = stamp(proof["verified_at"])
        require(set(proof) == {"id", "bytes", "sha256", "verified_at"}
                and item["id"] == proof["id"] and item["sha256Checksum"] == proof["sha256"]
                and start <= stamp(item["createdTime"]) <= times[filename] <= end, "ORIGINAL_ID")
        data, _ = read(client, folder, item, LIMITS[filename], end)
        require(len(data) == proof["bytes"], "ORIGINAL_SIZE")
        binaries[filename] = data
    plan = parse(binaries["Plan.json"])
    require(all(receipt[k] == v for k, v in plan.items()) and plan["source"] == UI
            and all(plan[k] == pin[k] for k in ("day", "execution", "collector_sha256"))
            and plan["max_passes"] == 1 and plan["retries"] == 0 and plan["visible"] is True
            and plan["start"] == receipt["start"] and all(plan[k] is False and receipt[k] is False
                                                           for k in INACTIVE),
            "PLAN_SCOPE")
    if pin.get("version") == COMPLEMENT:
        require("reader_sha256" in plan and re.fullmatch(HASH, plan["reader_sha256"]),
                "READER_ID")
    times["saved"] = stamp(files["Capture.zip"]["createdTime"])
    return receipt, binaries["Capture.zip"], times


def unpack(raw, receipt):
    """Never extract untrusted paths. Verify all indexed members, including unused outputs."""
    with ZipFile(BytesIO(raw)) as z:
        entries = z.infolist()
        require(len(entries) == len(set(z.namelist())) <= 1600
                and sum(e.file_size for e in entries) <= 96 * 1024**2 and all(
                    re.fullmatch(r"[A-Za-z0-9_-]+\.(?:json|jsonl|csv)", e.filename)
                    and e.compress_type in (ZIP_DEFLATED, ZIP_STORED)
                    and e.file_size <= 16 * 1024**2 for e in entries), "ZIP_LIMIT")
        index = parse(z.read("index.json"))
        require(identity(index) == receipt["evidence_index_sha256"]
                and set(index) == set(z.namelist()) - {"index.json"}, "ZIP_INDEX")
        data = {}
        for name, meta in index.items():
            body = z.read(name)
            require(len(body) == meta["bytes"] and digest(body) == meta["sha256"], "ZIP_BYTES")
            data[name] = body
    return data


def page_url(day, number, url):
    base, _, query = url.partition("?")
    d = day.replace("-", "")
    require(base == API and "#" not in url and parse_qs(query, keep_blank_values=True, strict_parsing=True)
            == dict(pageno=[str(number)], strCat=["-1"], strPrevDate=[d], strScrip=[""], strSearch=["P"],
                    strToDate=[d], strType=["C"], subcategory=["-1"]), "SOURCE_URL")


def filing(x, day, at):
    news = str(x["NEWSID"] or "").strip().lower()
    code = str(x["SCRIP_CD"]).strip()
    issued = public(str(x.get("DissemDT") or x.get("NEWS_DT") or x.get("DT_TM") or ""))
    name = str(x.get("ATTACHMENTNAME") or "").strip()
    require(re.fullmatch("[a-z0-9_-]{1,100}", news) and re.fullmatch("[0-9]{6}", code)
            and str(x["NEWS_DT"])[:10] == issued.date().isoformat() == day and issued <= at, "ROW_DATE_ID")
    return dict(news_id=news, scrip_code=code, news_dt=issued.isoformat(), attachment=name,
                subject=str(x.get("NEWSSUB") or x.get("HEADLINE") or "").strip(),
                exchange_summary=str(x.get("MORE") or x.get("HEADLINE") or "").strip(),
                company_name=str(x.get("SLONGNAME") or "").strip(),
                category=str(x.get("CATEGORYNAME") or "").strip())


def check_events(raw, state, begin, end):
    """Match observed GET responses to the independently written event stream, in order."""
    require(len(raw) <= 1024**2 and raw.count(b"\n") <= 2000, "EVENT_LIMIT")
    expected = state["bootstrap"] + state["responses"]
    cursor, previous = 0, begin
    for line in raw.splitlines():
        event = parse(line)
        when = stamp(event["response_observed_at"])
        page_url(state["requested_report_date"], event["page_number"], event["url"])
        require(event["phase"] in ("page_open", "traversal") and 200 <= event["http_status"] < 300
                and previous <= when <= end, "EVENT_STREAM")
        previous = when
        # Browser preflights may appear in the event log between GETs.
        if cursor < len(expected) and event == expected[cursor]:
            cursor += 1
    require(cursor == len(expected), "MISSING_EVENT")


def check_positions(rows, pages):
    """Recheck ordered, overlapping source facts. Never infer a row from counters."""
    count = len(rows)
    for n, total, batch in pages:
        offset = count - total
        start = 50 * (n - 1)
        require(0 <= offset < 50, "UNBOUNDED_CHANGE")
        if _same_announcement_page(batch, rows[start+offset:start+offset+len(batch)]):
            continue
        # A solitary one-count lag can leave source facts in their original positions.
        require(offset == 1 and sum(t != count for _, t, _ in pages) == 1
                and _same_announcement_page(batch, rows[start:start+len(batch)]), "PAGE_POSITION")


def observations(receipt, data, times):
    def checked(ref):
        raw = data[ref["file"]]
        require(len(raw) == ref["bytes"] and digest(raw) == ref["sha256"], "MEMBER_RECEIPT")
        return parse(raw)

    day = receipt["day"]
    state = parse(data["manifest.json"])
    begin, end = stamp(state["started_at"]), stamp(state["finished_at"])
    require(times["Plan.json"] <= begin <= end <= times["saved"] <= times["Capture.zip"]
            and all(state[k] is False for k in INACTIVE)
            and state["dataset"] == "announcements" and state["source_url"] == UI
            and state["requested_from_date"] == state["requested_report_date"] == day
            and state["page_http_status"] == 200 and state["access_errors"] == []
            and state["status"] in ("FAILED", GOOD), "CAPTURE_SCOPE")
    daily, = state["daily_reconciliation"]
    requests = daily["requests"]
    require(daily["date"] == day and 0 < len(requests) == len(state["responses"]) <= 500, "PAGE_COUNT")
    verified = receipt["verification"]
    require(verified["collector_status"] == state["status"] and verified["access_errors"] == []
            and verified["requests_observed"] == len(requests), "COLLECTOR_STATUS")
    check_events(data["observations.jsonl"], state, begin, end)
    full = receipt["status"] == GOOD
    seen, facts, links, totals, slices = {}, {}, defaultdict(set), [], []
    when = begin
    for i, (req, response) in enumerate(zip(requests, state["responses"])):
        n = req["page_number"]
        require(type(n) is int and n >= 1 and type(req["backward"]) is bool, "PAGE_NUMBER")
        page_url(day, n, req["url"])
        retrieved = stamp(req["retrieved_at"])
        require(response["url"] == req["url"] and response["phase"] == "traversal"
                and response["page_number"] == n and response["http_status"] == req["http_status"] == 200
                and when <= stamp(response["response_observed_at"]) <= retrieved <= end, "PAGE_CLOCK")
        when = retrieved
        payload = checked(req)
        table = payload["Table"]
        counter, = payload["Table1"]
        total = req["official_rows"]
        require(type(total) is int and 0 < total <= 12500 and str(total) == str(counter["ROWCNT"])
                and isinstance(table, list) and len(table) == min(50, total-50*(n-1)), "PAGE_TOTAL")
        totals.append(total)
        slices.append((n, total, table))
        pages = (totals[0]+49)//50
        second = pages == 1 and i == 1
        backward = i >= pages and not second
        expected = 1 if second else (2*pages-i-1 if backward else i+1)
        filename = day + ("_ann_recheck_" if backward else "_ann_page_") + f"{n:03d}"
        filename += "_recheck" if second else ""
        require(n == expected and backward == req["backward"] and req["file"] == filename+".json"
                and req["after_dom"]["file"] == filename+"_after_dom.json", "TRAVERSAL")
        dom = checked(req["after_dom"])
        require(dom["url"] in (UI, UI.removesuffix(".html")), "DOM_ORIGIN")
        local = defaultdict(set)
        for link in dom["links"]:
            url = link.get("url") or ""
            label = attachment(url)
            if label:
                local[label].add(url)
        batch = set()
        for raw in table:
            row = filing(raw, day, retrieved)
            key = row["news_id"]
            require(key not in batch and (key not in facts or _same_announcement_page([raw], [facts[key]])),
                    "CONFLICTING_NOTICE")
            batch.add(key)
            links[key].update(local[row["attachment"]])
            facts.setdefault(key, raw)
            material = identity({k: v for k, v in raw.items()
                                 if k not in {"RN", "TotalPageCnt", "OLD", "TimeDiff"}})
            seen.setdefault(key, dict(row, observed_at=req["retrieved_at"], page_url=req["url"],
                                      page_sha256=req["sha256"], material_sha256=material,
                                      attachment_verified=False))
    skipped = []
    for key, row in list(seen.items()):
        name = row["attachment"]
        if name:
            if len(links[key]) != 1 and not full:
                skipped.append(dict(reason="UNVERIFIED_LINK", news_id=key))
                del seen[key]
                continue
            require(len(links[key]) == 1, "UNVERIFIED_LINK")
            row["attachment_url"], = links[key]
    if full:
        count = len(seen)
        require(state["status"] == daily["status"] == GOOD and state["requests"] == requests
                and len(requests) == max(2, 2*pages-1) and count == max(totals)
                and verified["rows"] == verified["observed_identities"] == count
                and verified["issues"] == {} and verified["rowcount_series"] == totals
                and verified["browser_timeout"] is False and verified["child_exit"] == 0
                and all(m["unique_ids"] is m["record_dates_match"] is True
                        and count == m["expected_rows"] == m["captured_unique_rows"]
                        for m in (daily, state)), "UNSUPPORTED_VALIDATION")
        ids = sorted((x["news_id"], x["scrip_code"], x["attachment"], x["news_dt"]) for x in seen.values())
        require(identity(ids) == verified["identities_sha256"], "IDENTITY_DIGEST")
        export, = state["exports"]
        require(export["source_url"] == requests[0]["url"] and export["rows"] == count, "EXPORT_SOURCE")
        rows = [x for f in export["files"] if f["file"].endswith(".json") for x in checked(f)]
        require(len(rows) == count and {x["NEWSID"].strip().lower() for x in rows} == set(seen)
                and all(_same_announcement_page([x], [facts[x["NEWSID"].strip().lower()]]) for x in rows),
                "EXPORT_MISMATCH")
        check_positions(rows, slices)
    return seen, totals, end, skipped


def compare(seen, live, gaps):
    by_id = defaultdict(list)
    for row in live:
        by_id[row["news_id"].strip().lower()].append(row)
    carry, matched = [], 0
    for news, row in seen.items():
        if news not in by_id:
            carry.append(row)
            continue
        current = by_id[news][0]
        if (len(by_id[news]) != 1 or public(current["news_dt"]) != stamp(row["news_dt"])
                or any(current.get(k) != row[k] for k in ("scrip_code", "attachment", "subject",
                                                         "exchange_summary", "category"))
                or (row["company_name"] and current.get("company_name") != row["company_name"])):
            gaps.append(dict(reason="LIVE_CONFLICT", news_id=news))
        else:
            matched += 1
    return sorted(carry, key=lambda v: (v["news_dt"], v["news_id"])), matched


def check_partial_receipt(receipt, rows, totals, end, skipped, complement):
    """Recompute every observation. A later partial also needs its pinned reader attestation."""
    proof = receipt["verification"]
    require(receipt["status"] == "INCOMPLETE" and proof["collector_status"] == "FAILED"
            and proof["browser_timeout"] is False and type(proof["child_exit"]) is int
            and proof["child_exit"] == 0 and rows and not skipped, "UNSUPPORTED_PARTIAL")
    if complement:
        expected = dict(status="PARTIAL_OBSERVATIONS", observations=len(rows),
                        pages=len(totals), capture_end=end.isoformat(), unresolved_links=0,
                        coverage_complete=False, publishable=False)
        require(identity(receipt.get("reader_verification")) == identity(expected),
                "READER_MISMATCH")


def reconcile_sources(client, folders, pin):
    """Reopen all originals. Only explicit v3 complements allow a partial non-superset."""
    history = []
    prior = {}
    prior_time = None
    chain_parts = [*pin["preceding"], pin]
    mixed = any(part["version"] == COMPLEMENT for part in chain_parts)
    combined_totals, captures = [], set()
    for part in chain_parts:
        receipt, raw, times = original(client, folders, part)
        require(prior_time is None or prior_time <= stamp(receipt["start"]), "REPLAYED_ORIGINAL")
        rows, totals, end, skipped = observations(receipt, unpack(raw, receipt), times)
        observed = len(rows)
        overlap = prior.keys() & rows.keys()
        complement = part["version"] == COMPLEMENT
        if mixed:
            # The first source may predate reader attestations. Every capture is still
            # independently checked against its own immutable receipt, archive and events.
            capture = receipt["verified"]["Capture.zip"]["sha256"]
            require(capture not in captures, "DUPLICATE_CAPTURE")
            captures.add(capture)
            if complement or receipt["status"] != GOOD:
                check_partial_receipt(receipt, rows, totals, end, skipped, complement)
            if complement:
                require(history and history[-1]["status"] == "INCOMPLETE", "PARTIAL_AFTER_COMPLETE")
                require(rows.keys() - prior.keys(), "NO_PROGRESS")
            combined_totals.extend(totals)
            for key, row in rows.items():
                row["capture_pointers"] = [*prior.get(key, {}).get("capture_pointers", ()), part["sha256"]]
        if history:
            if not complement:
                require(not skipped and prior.keys() <= rows.keys(), "LOST_ORIGINAL")
            for key in overlap:
                earlier, latest = prior[key], rows[key]
                require(all(earlier.get(k) == latest.get(k) for k in (
                    "news_id", "news_dt", "scrip_code", "subject", "category",
                    "company_name", "exchange_summary", "attachment", "material_sha256"
                )), "CORRECTION_CONFLICT")
                if mixed:
                    require(earlier.get("attachment_url") == latest.get("attachment_url"),
                            "CORRECTION_CONFLICT")
                latest["first_observed_in_chain"] = earlier.get(
                    "first_observed_in_chain", earlier["observed_at"])
                latest["first_page_sha256"] = earlier.get("first_page_sha256", earlier["page_sha256"])
            if complement:
                rows = {**prior, **rows}
            require(receipt["status"] == GOOD or
                    (history[-1]["status"] != GOOD and len(rows) > len(prior)), "NO_PROGRESS")
        history.append(dict(sha256=part["sha256"], pointer_id=part["file_id"],
                            receipt_id=part["receipt_id"], receipt_sha256=part["receipt_sha256"],
                            available=part["observed"].isoformat(), execution=part["execution"],
                            observed=observed, status=receipt["status"], retained=len(prior),
                            added=len(rows)-len(prior), captured_through=end.isoformat()))
        if mixed:
            history[-1].update(version=part["version"], folder_id=part["folder_id"],
                               collector_sha256=part["collector_sha256"],
                               reader_sha256=receipt.get("reader_sha256"),
                               original_files=receipt["verified"], reported_totals=totals,
                               overlap=len(overlap), combined=len(rows))
        prior, prior_time = rows, part["observed"]
    return receipt, rows, combined_totals if mixed else totals, end, skipped, history


def load(client, cutoff, day, live_rows):
    """Compare one selected session. Missing, late or held evidence cannot complete a live scan."""
    if client is None:
        return None
    try:
        require(cutoff.utcoffset() is not None and cutoff <= datetime.now(IST), "CUTOFF")
        today = cutoff.astimezone(IST).date().isoformat()
        require(date.fromisoformat(day).isoformat() == day and day in (today, previous_trading_day(today)),
                "SESSION")
        folders = client.list_folders(client.root_folder_id)
        processed, = [d["id"] for d in folders if d["name"] == "processed"]
        pin = revision(client, processed, day, cutoff)
        if pin is None:
            return None
        receipt, seen, totals, end, skipped, history = reconcile_sources(client, folders, pin)
        gaps = [] if receipt["status"] == GOOD else [dict(reason="INCOMPLETE_CAPTURE")]
        gaps.extend(skipped)
        records, matched = compare(seen, live_rows, gaps)
        sources = dict(pointer_id=pin["file_id"], pointer_sha256=pin["sha256"],
                       available=pin["observed"].isoformat(), capture_end=end.isoformat(),
                       original_files=receipt["verified"], reported_status=receipt["status"],
                       verified_sources=history,
                       **{k:pin[k] for k in ORIGINAL})
        counts = dict(observed=len(seen)+len(skipped), matched_live=matched, carried=len(records),
                      unverified_links=len(skipped),
                      conflicts=len(seen)-matched-len(records), pages=len(totals), reported_totals=totals)
        return dict(status="PARTIAL_OBSERVATIONS" if gaps else "VERIFIED_OBSERVATIONS",
                    day=day, read_at=datetime.now(IST).isoformat(), cutoff=cutoff.isoformat(),
                    sources=sources, records=records, gaps=gaps, counts=counts, **GUARDS)
    except Exception as exc:
        reason = str(exc) if isinstance(exc, Hold) else type(exc).__name__
        return dict(status="HELD", day=day, records=[], counts={}, sources={},
                    gaps=[dict(reason=reason)], **GUARDS)
