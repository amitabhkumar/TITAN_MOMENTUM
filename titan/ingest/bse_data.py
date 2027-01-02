"""BSE public-data acquisition using an ordinary browser, with per-source evidence (SOP-03/04/05/11).

No fingerprint masking, proxy rotation, credential access or challenge bypass.
A captured page is not a validated dataset. Failures remain separately visible.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import re
import sys
import time
import zipfile
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from time import perf_counter_ns
from typing import Any
from urllib.parse import parse_qs, parse_qsl, unquote, urlencode, urljoin, urlparse, urlunparse
from zoneinfo import ZoneInfo

from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.ledger.watermarks import WatermarkLedger
from titan.schemas.sop_v3_models import RouteStatus

IST = ZoneInfo("Asia/Kolkata")
ROOT = "https://www.bseindia.com"
MAX_BYTES = 50_000_000
BSE_PACING_MS = int(os.environ.get("BSE_PACING_MS", "1800"))

VALIDATED_STATUSES = {
    "VALIDATED_DATED_RECORDS",
    "VALIDATED_SNAPSHOT",
    "VALIDATED_DOWNLOAD",
    "NOT_APPLICABLE",
}

# SOP-04 route mapping for BSE datasets
BSE_DATASET_TO_ROUTE: dict[str, int] = {
    "announcements": 5,
    "delivery": 3,
    "bulk_block": 6,
    "shareholding": 6,
    "pledges": 6,
    "corporate_actions": 9,
    "high_low": 4,
    "breadth": 8,
    "market_quotes": 1,
    "asm": 9,
    "gsm": 9,
    "var_margin": 9,
    "regulatory_files": 9,
    "price_bands": 9,
    "security_master": 9,
}

# SOP-03 watermark feed key per BSE dataset
BSE_DATASET_TO_FEED: dict[str, str] = {
    "announcements": "BSE_CORPORATE_ANNOUNCEMENTS",
    "delivery": "BSE_DELIVERY",
    "bulk_block": "BSE_BULK_BLOCK_DEALS",
    "corporate_actions": "BSE_WEEKLY_CORPORATE_ACTIONS",
    "asm": "BSE_ASM_RESTRICTIONS",
    "gsm": "BSE_GSM_RESTRICTIONS",
    "shareholding": "BSE_SHAREHOLDING",
    "pledges": "BSE_PLEDGES",
    "calendar": "EXCHANGE_TRADING_CALENDAR",
    "high_low": "BSE_HIGH_LOW",
    "breadth": "BSE_BREADTH",
    "var_margin": "BSE_VAR_MARGIN",
    "regulatory_files": "BSE_REGULATORY_FILES",
    "price_bands": "BSE_PRICE_BANDS",
    "security_master": "BSE_SECURITY_MASTER",
    "preopen": "BSE_PREOPEN",
    "market_quotes": "BSE_MARKET_QUOTES",
}


@contextmanager
def timed(result: dict[str, Any], stage: str, **fields: Any):
    entry = dict(stage=stage, **fields)
    start = perf_counter_ns()
    try:
        yield
    except Exception as error:
        entry["error"] = str(error)
        raise
    finally:
        entry["elapsed_ms"] = (perf_counter_ns() - start) / 1_000_000
        result.setdefault("timings", []).append(entry)


SOURCES: dict[str, tuple[str, str]] = {
    "announcements": ("/corporates/ann.html", "Corporate announcements/results/orders"),
    "delivery": (
        "/markets/equity/EQReports/GrossShortPos?expandable=3&flag=0",
        "Gross delivery download; actual page and file scope validated at runtime",
    ),
    "bulk_block": ("/markets/equity/EQReports/BulknBlockDeals.aspx", "Bulk and block deals"),
    "corporate_actions": ("/corporates/corporate_act.aspx", "Corporate actions"),
    "asm": (
        "/markets/equity/EQReports/additional_surveillance_measure.aspx",
        "Additional surveillance measures",
    ),
    "gsm": (
        "/markets/equity/EQReports/graded_surveil_measure.aspx",
        "Graded surveillance measures",
    ),
    "shareholding": ("/corporates/Sharehold_Searchnew.aspx", "Shareholding patterns"),
    "pledges": ("/corporates/pledge_new", "Pledged shares"),
    "calendar": ("/static/markets/marketinfo/listholi.aspx", "Trading holidays"),
    "high_low": ("/markets/equity/EQReports/HighLow?Flag=H", "52-week high/low"),
    "breadth": (
        "/markets/Equity/EQReports/Tradinghighlights_histroical.aspx",
        "Breadth/circuit statistics",
    ),
    "var_margin": ("/markets/equity/EQReports/varmargin.aspx?flag=1", "VaR margin groups"),
    "regulatory_files": (
        "/members/index.aspx",
        "SCRIP and REG_IND official reference files; ESM/TFT/bands require file validation",
    ),
    "price_bands": (
        "/stock-share-price/tech-mahindra-ltd/techm/532755/",
        "Per-security price-band source probe (one observed primary-source page; not exchange-wide)",
    ),
    "security_master": ("/corporates/List_Scrips.aspx", "Listed security master"),
    "preopen": (
        "/static/markets/equity/preopen_session.html",
        "Pre-open source discovery; information page is not live data",
    ),
    "market_quotes": (
        "/markets/Equity/EQReports/MarketWatch.aspx",
        "Market quote source discovery; depth/timestamps require validation",
    ),
}


def now() -> str:
    return datetime.now(IST).isoformat()


def official(url: str) -> bool:
    u = urlparse(url)
    h = u.hostname or ""
    return u.scheme == "https" and (h == "bseindia.com" or h.endswith(".bseindia.com"))


def safe_json_bytes(body: bytes) -> Any:
    if len(body) > MAX_BYTES:
        raise ValueError("Response exceeds size limit")
    return json.loads(body.decode("utf-8-sig"))


def row_arrays(value: Any, path: str = "$") -> list[tuple[str, list[dict[str, Any]]]]:
    """Expose candidate arrays without flattening counts/metadata into records."""
    out: list[tuple[str, list[dict[str, Any]]]] = []
    if isinstance(value, list):
        if value and all(isinstance(x, dict) for x in value):
            out.append((path, value))
    elif isinstance(value, dict):
        for k, v in value.items():
            out.extend(row_arrays(v, path + "." + k))
    return out


def fingerprint(body: bytes) -> dict[str, Any]:
    return {"bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()}


def write_blob(out: Path, name: str, body: bytes) -> dict[str, Any]:
    if len(body) > MAX_BYTES:
        raise ValueError("Oversized response")
    (out / name).write_bytes(body)
    return dict(file=name, **fingerprint(body))


def page_blocked(text: str) -> bool:
    return bool(
        re.search(r"^\s*(access denied|request blocked|forbidden)", text, re.I)
        or re.search(
            r"verify (?:that )?you are human|complete the captcha|captcha challenge",
            text,
            re.I,
        )
    )


def snapshot_page(page: Any) -> dict[str, Any]:
    return page.evaluate(
        """() => ({title:document.title,url:location.href,text:document.body.innerText,inputs:[...document.querySelectorAll('input,select,button')].map(e=>({tag:e.tagName,id:e.id,name:e.name,type:e.type,value:e.value,text:e.innerText,options:e.options?[...e.options].map(x=>({text:x.text,value:x.value})):null})),links:[...document.querySelectorAll('a[href]')].map(a=>({text:a.innerText,url:a.href})),tables:[...document.querySelectorAll('table')].map(t=>[...t.rows].map(r=>[...r.cells].map(c=>c.innerText)))})"""
    )


def settled(page: Any) -> None:
    page.wait_for_timeout(1200)
    try:
        page.wait_for_load_state("networkidle", timeout=8000)
    except Exception:
        pass


def matched(responses: list[dict[str, Any]], dest: Path, term: str) -> tuple[dict[str, Any], Any]:
    found = [
        r
        for r in responses
        if term.lower() in r["url"].lower()
        and r.get("http_status") == 200
        and r.get("file", "").endswith(".json")
    ]
    if not found:
        raise ValueError("Required data response not observed: " + term)
    r = found[-1]
    return r, safe_json_bytes((dest / r["file"]).read_bytes())


def require_rows(rows: Any, keys: list[str]) -> list[dict[str, Any]]:
    if not isinstance(rows, list) or not rows:
        raise ValueError("No records; empty response is not proof of no data")
    if not all(isinstance(r, dict) and set(keys) <= r.keys() for r in rows):
        raise ValueError("Required record fields missing: " + str(keys))
    return rows


def export_rows(
    dest: Path,
    name: str,
    rows: list[dict[str, Any]],
    keys: list[str],
    source: str,
    scope: str,
) -> dict[str, Any]:
    require_rows(rows, keys)
    files = []
    for offset in range(0, len(rows), 5000):
        part = rows[offset : offset + 5000]
        suffix = "" if len(rows) <= 5000 else "_part%03d" % (offset // 5000 + 1)
        j = write_blob(
            dest,
            name + suffix + ".json",
            json.dumps(part, ensure_ascii=False, separators=(",", ":")).encode(),
        )
        assert safe_json_bytes((dest / j["file"]).read_bytes()) == part
        files.append(dict(j, first_row=offset + 1, last_row=offset + len(part)))
    fields = list(dict.fromkeys(k for r in rows for k in r))
    buf = io.StringIO(newline="")
    writer = csv.DictWriter(buf, fieldnames=fields)
    writer.writeheader()
    writer.writerows(rows)
    cf = write_blob(dest, name + ".csv", buf.getvalue().encode("utf-8-sig"))
    files.append(cf)
    assert len(list(csv.DictReader(io.StringIO((dest / cf["file"]).read_text(encoding="utf-8-sig"))))) == len(rows)
    dates = {
        k: sorted({str(r.get(k)) for r in rows})
        for k in fields
        if any(w in k.lower() for w in ["date", "dttm", "dt_tm", "time"])
    }
    return dict(
        rows=len(rows),
        source_url=source,
        scope=scope,
        files=files,
        required_fields=keys,
        source_date_fields={k: values[:20] for k, values in dates.items()},
        source_date_values_truncated={k: len(values) > 20 for k, values in dates.items()},
    )


def query_url(url: str, **changes: Any) -> str:
    p = urlparse(url)
    q = dict(parse_qsl(p.query, keep_blank_values=True))
    q.update({k: str(v) for k, v in changes.items()})
    return urlunparse(p._replace(query=urlencode(q)))


def browser_json(page: Any, url: str, dest: Path, name: str) -> tuple[Any, dict[str, Any]]:
    if not official(url):
        raise ValueError("Non-official API")
    x = page.evaluate(
        """async u => {const r=await fetch(u,{signal:AbortSignal.timeout(90000)}); return {status:r.status,url:r.url,text:await r.text()};}""",
        url,
    )
    if x["status"] in [401, 403, 429]:
        raise PermissionError("Official API denied access: " + str(x["status"]))
    if x["status"] != 200 or not official(x["url"]):
        raise ValueError("Unexpected API response " + str(x["status"]))
    b = x["text"].encode()
    meta = write_blob(dest, name + ".json", b)
    return safe_json_bytes(b), dict(url=url, retrieved_at=now(), http_status=x["status"], **meta)


def announcement_json(page: Any, url: str, dest: Path, name: str) -> tuple[dict[str, Any], dict[str, Any]]:
    obj, meta = browser_json(page, url, dest, name)
    if not isinstance(obj, dict) or "Table" not in obj:
        raise ValueError("Announcement response missing Table; empty object is not zero records")
    return obj, meta


def decode_reference(body: bytes) -> tuple[str, str]:
    try:
        return body.decode("utf-8-sig"), "utf-8-sig"
    except UnicodeDecodeError:
        return body.decode("cp1252"), "cp1252 (explicit fallback; original bytes preserved)"


def pledge_csv(page: Any, target: str, dest: Path, result: dict[str, Any]) -> None:
    control = page.locator(
        "main a:has-text('CSV'),main button:has-text('CSV'),main [title*='Download'],main [aria-label*='Download'],main a:has(img[alt*='Download'])"
    ).filter(visible=True)
    with timed(result, "export_control_detection"):
        control.first.wait_for(state="visible", timeout=30000)
    if control.count() != 1:
        raise ValueError("Pledge CSV export control missing or ambiguous")
    with timed(result, "download_event"):
        with page.expect_download(timeout=45000) as pending:
            with timed(result, "export_click"):
                control.click()
    with timed(result, "download_completion"):
        download = pending.value
        failure = download.failure()
        if failure:
            raise ValueError("Pledge download failed: " + str(failure))
        name = "pledges_official.csv"
        download.save_as(dest / name)
        body = (dest / name).read_bytes()
    if not body or body.lstrip().startswith(b"<"):
        raise ValueError("Pledge export empty or HTML")
    text, encoding = decode_reference(body)
    reader = csv.DictReader(io.StringIO(text))
    rows = list(reader)
    fields = reader.fieldnames or []
    norm = {re.sub(r"[^a-z0-9]", "", f.lower()): f for f in fields}
    code = next((norm[x] for x in ["scripcode", "securitycode", "companycode"] if x in norm), None)
    company = "Name of the Company (1)"
    if code is None and company in fields:
        code = "BSE_Code_Derived"
        for row in rows:
            match = re.search(r"\((\d{6})\)\s*$", str(row[company]))
            if not match:
                raise ValueError("Missing BSE code in official company label")
            row[code] = match.group(1)
    pledged = [f for f in fields if "pledg" in f.lower()]
    if not code or not pledged:
        raise ValueError("Pledge CSV schema missing security code or pledged holding columns: " + str(fields))
    require_rows(rows, [code] + pledged)
    if any(not re.fullmatch(r"\d{6}", str(r[code]).strip()) for r in rows):
        raise ValueError("Invalid pledge security identifier")
    result["downloads"] = [
        dict(
            file=name,
            **fingerprint(body),
            suggested_filename=download.suggested_filename,
            source_url=page.url,
            download_url=download.url,
            encoding=encoding,
        )
    ]
    result["exports"] = [
        export_rows(
            dest,
            "pledges_csv_records",
            rows,
            [code] + pledged,
            page.url,
            "Official consolidated CSV snapshot; reporting periods and current as-on date are not historical reconstruction",
        )
    ]
    result.update(
        status="VALIDATED_SNAPSHOT",
        coverage="Official CSV export; current snapshot, not proof of complete historical coverage for requested date",
        source_asof_text=page.locator("main").inner_text()[:4000],
        historical_asof_verified=False,
    )


def pledge_json_fallback(
    page: Any, dest: Path, responses: list[dict[str, Any]], result: dict[str, Any]
) -> None:
    csv_url = "https://api.bseindia.com/BseIndiaAPI/api/DownloadPledgeCsv_ng/w?COMPANY=&Group=&Status=&Industryname=&PledgeRange=&DeriTrade="
    x = page.evaluate(
        """async u => {const r=await fetch(u,{headers:{'Accept':'text/csv, */*'},signal:AbortSignal.timeout(90000)}); return {status:r.status,url:r.url,text:await r.text()};}""",
        csv_url,
    )
    if x["status"] == 200 and x["text"] and not x["text"].lstrip().startswith("<"):
        body = x["text"].encode("utf-8-sig")
        name = "pledges_official.csv"
        write_blob(dest, name, body)
        text, _encoding = decode_reference(body)
        reader = csv.DictReader(io.StringIO(text))
        rows = list(reader)
        fields = reader.fieldnames or []
        norm = {re.sub(r"[^a-z0-9]", "", f.lower()): f for f in fields}
        code = next((norm[k] for k in ["scripcode", "securitycode", "companycode"] if k in norm), None)
        company = "Name of the Company (1)"
        if code is None and company in fields:
            code = "BSE_Code_Derived"
            for row in rows:
                m = re.search(r"\((\d{6})\)\s*$", str(row[company]))
                if m:
                    row[code] = m.group(1)
        pledged = [f for f in fields if "pledg" in f.lower()]
        if code and pledged and rows and all(code in r and re.fullmatch(r"\d{6}", str(r[code]).strip()) for r in rows):
            result["exports"] = [
                export_rows(
                    dest,
                    "pledges_csv_records",
                    rows,
                    [code] + pledged,
                    csv_url,
                    "Official consolidated CSV snapshot (direct API fallback)",
                )
            ]
            result.update(
                status="VALIDATED_SNAPSHOT",
                coverage="Official DownloadPledgeCsv_ng direct fallback; current snapshot",
                historical_asof_verified=False,
            )
            return
    src_url = "https://api.bseindia.com/BseIndiaAPI/api/GetCorpPledgeShareholding_ng/w?COMPANY=&Group=&Status=&Industryname=&PledgeRange=&DeriTrade="
    r = page.evaluate(
        """async u => {const r=await fetch(u,{headers:{'Accept':'application/json, text/plain, */*'},signal:AbortSignal.timeout(90000)}); return {status:r.status,url:r.url,text:await r.text()};}""",
        src_url,
    )
    if r["status"] != 200:
        raise ValueError("Unexpected pledge API response " + str(r["status"]))
    b = r["text"].encode()
    obj = safe_json_bytes(b)
    rows = require_rows(
        obj.get("Table") if isinstance(obj, dict) else obj,
        ["ScripCode", "CompanyName", "Noofsharespledged"],
    )
    result["exports"] = [
        export_rows(
            dest,
            "pledges_api_records",
            rows,
            ["ScripCode", "CompanyName", "Noofsharespledged"],
            src_url,
            "Official consolidated pledge API snapshot (fallback)",
        )
    ]
    result.update(
        status="VALIDATED_SNAPSHOT",
        coverage="Official GetCorpPledgeShareholding_ng JSON fallback; current snapshot",
        historical_asof_verified=False,
    )


def transient_error(error: Exception) -> bool:
    if isinstance(error, PermissionError):
        return False
    text = str(error).lower()
    return any(
        word in text
        for word in (
            "failed to fetch",
            "timeout",
            "timed out",
            "connection reset",
            "connection closed",
            "net::err_",
            "response 500",
            "response 502",
            "response 503",
            "response 504",
            "execution context was destroyed",
        )
    )


def bounded_attempt(operation: Any, attempts: int, page: Any, history: list[dict[str, Any]], label: str) -> Any:
    for attempt in range(1, attempts + 1):
        try:
            value = operation(attempt)
            history.append({"operation": label, "attempt": attempt, "status": "SUCCESS", "at": now()})
            return value
        except Exception as error:
            retry = attempt < attempts and transient_error(error)
            history.append(
                {
                    "operation": label,
                    "attempt": attempt,
                    "status": "ERROR",
                    "error": type(error).__name__ + ": " + str(error),
                    "retry_planned": retry,
                    "at": now(),
                }
            )
            if not retry:
                raise
            delay = 2 ** (attempt - 1)
            history[-1]["backoff_seconds"] = delay
            page.wait_for_timeout(delay * 1000)
    raise RuntimeError(f"Bounded attempt exhausted for {label}")


def pledge_with_reloads(page: Any, target: str, dest: Path, result: dict[str, Any]) -> Any:
    history = result.setdefault("attempt_history", [])
    result["retry_policy"] = "3 total page/download attempts; 1s/2s backoff; no retry of access denial or invalid CSV"

    def attempt(n: int) -> None:
        response = (
            page.goto(ROOT + SOURCES["pledges"][0], wait_until="domcontentloaded", timeout=40000)
            if n == 1
            else page.reload(wait_until="domcontentloaded", timeout=40000)
        )
        if response and response.status in [401, 403, 429]:
            raise PermissionError("Pledge page denied access: " + str(response.status))
        if response and response.status >= 500:
            raise RuntimeError("Pledge response " + str(response.status))
        try:
            if page_blocked(page.locator("body").inner_text(timeout=10000)):
                raise PermissionError("Pledge page access challenge")
            with timed(result, "consolidated_pledge_csv_path"):
                pledge_csv(page, target, dest, result)
        finally:
            try:
                (dest / ("page_attempt_%02d.json" % n)).write_text(json.dumps(snapshot_page(page), indent=2))
            except Exception as e:
                result.setdefault("diagnostic_errors", []).append(str(e))

    if os.getenv("BSE_DIAGNOSTIC_SINGLE_PASS") == "1":
        result["retry_policy"] = "NONE; diagnostic run"
        return attempt(1)
    return bounded_attempt(attempt, 3, page, history, "pledge_page_and_export")


def announcement_ui_response(
    page: Any,
    target: str,
    start: str,
    dest: Path,
    result: dict[str, Any],
    n: int,
    label: str,
    backward: bool = False,
) -> dict[str, Any]:
    """One genuine UI action, one response; never manufacture a pagination URL."""
    controls = (
        page.get_by_text("Prev", exact=True).filter(visible=True)
        if backward
        else page.locator("#idnext").filter(visible=True)
        if n != 1
        else page.get_by_role("button", name="Submit", exact=True)
    )
    if not controls.count():
        raise ValueError("Required announcement UI control unavailable")
    write_blob(dest, label + "_before_dom.json", json.dumps(snapshot_page(page), ensure_ascii=False).encode())

    def matches(response: Any) -> bool:
        if not official(response.url) or "AnnSubCategoryGetData" not in response.url:
            return False
        q = parse_qs(urlparse(response.url).query, keep_blank_values=True)
        return (
            q.get("pageno") == [str(n)]
            and q.get("strPrevDate") == [start.replace("-", "")]
            and q.get("strToDate") == [target.replace("-", "")]
            and q.get("strCat") == ["-1"]
            and q.get("subcategory") == ["-1"]
            and q.get("strScrip") == [""]
            and q.get("strSearch") == ["P"]
            and q.get("strType") == ["C"]
        )

    meta = None
    try:
        with page.expect_response(matches, timeout=90000) as event:
            with timed(result, "pagination_click" if backward or n > 1 else "submit_click", page=n, label=label):
                controls.first.click()
        response = event.value
        body = response.body()
        meta = dict(url=response.url, http_status=response.status, retrieved_at=now(), **write_blob(dest, label + ".json", body))
        result["requests"].append(meta)
        if response.status != 200:
            raise ValueError("Announcement UI response HTTP " + str(response.status))
        obj = safe_json_bytes(body)
        if not isinstance(obj, dict) or "Table" not in obj:
            raise ValueError("Announcement response missing Table")
        totals = obj.get("Table1")
        if not isinstance(totals, list) or len(totals) != 1 or not isinstance(totals[0], dict):
            raise ValueError("Missing official announcement ROWCNT")
        value = str(totals[0].get("ROWCNT"))
        if not value.isascii() or not value.isdecimal() or int(value) > 50000:
            raise ValueError("Invalid official announcement ROWCNT")
        count = int(value)
        meta.update(official_rows=count, page_number=n, backward=backward)
        expected = result.setdefault("expected_rows", count)
        observe_announcement_count(result, n, backward, count, expected)
        if not isinstance(obj["Table"], list) or (count == 0) != (obj["Table"] == []):
            raise ValueError("Announcement rows inconsistent with official ROWCNT")
        if count > len(obj["Table"]):
            page.get_by_text(re.compile(r"Current Page Number\s*" + str(n) + r"\s+out of")).first.wait_for(
                state="visible", timeout=30000
            )
        return obj
    finally:
        snapshot = write_blob(dest, label + "_after_dom.json", json.dumps(snapshot_page(page), ensure_ascii=False).encode())
        if meta is not None:
            meta["after_dom"] = snapshot


def _defer_count_decision(result, n, backward, count, expected):
    """Preserve bounded in-flight pages for independent evidence review.

    A counter alone cannot reopen a stopped traversal. Require the normal UI
    receipt chain through this exact observation. Never extend the turn, add a
    request, lower the target, or bypass the final byte/position checks.
    """
    receipts = result.get("requests", [])
    if result.get("first_page_rows") != 50 or not receipts:
        raise ValueError("Announcement ROWCNT changed without verifiable page evidence")
    pages = (expected + 49) // 50
    if (pages < 3 or len(receipts) != (2*pages-n if backward else n)
            or not 1 <= n <= pages or (backward and n == pages)):
        raise ValueError("Invalid announcement ROWCNT traversal")
    counts = []
    crossed = None
    for i, rec in enumerate(receipts):
        number = i+1 if i < pages else 2*pages-i-1
        total = rec.get("official_rows")
        if (rec.get("page_number") != number or rec.get("backward") is not (i >= pages)
                or rec.get("http_status") != 200 or not rec.get("retrieved_at")
                or not rec.get("file") or not re.fullmatch(r"[a-f0-9]{64}", str(rec.get("sha256")))
                or type(total) is not int or not 0 < total <= 50000):
            raise ValueError("Unbounded or unverified announcement ROWCNT")
        # An upward crossing on the return cannot move the original turn.
        # Finish only the already planned pages and keep this result ineligible.
        width = (total + 49) // 50
        if i >= pages and width == pages + 1:
            if crossed is None:
                crossed = i
        elif width != pages or crossed is not None:
            raise ValueError("Unbounded or unverified announcement ROWCNT")
        counts.append(total)
    if crossed is not None:
        if (not backward or counts[-1] != count or max(counts[:crossed]) != expected
                or max(counts) - min(counts) >= 50
                or result.get("return_boundary_at", len(receipts) - 1) != crossed):
            raise ValueError("Unbounded or unverified announcement ROWCNT")
        result.update(return_boundary_at=crossed, return_boundary_high=max(counts))
        return
    if counts[-1] != count or max(counts[:-1]) != expected or max(counts)-min(counts) >= 50:
        raise ValueError("Inconsistent announcement ROWCNT evidence")
    result.setdefault("deferred_count_at", len(receipts))
    result["expected_rows"] = max(counts)


def observe_announcement_count(result, n, backward, count, expected):
    """Keep the highest official total until all displaced pages can be checked."""
    if "return_boundary_at" in result:
        return _defer_count_decision(result, n, backward, count, expected)
    if count == expected:
        return
    if "deferred_count_at" in result:
        return _defer_count_decision(result, n, backward, count, expected)
    if (not backward and 1 < n < (expected + 49) // 50 and result.get("first_page_rows") == 50
            and count == expected - 1 and count > 100
            and (count - 1) // 50 == (expected - 1) // 50
            and "lower_count" not in result and "return_increase_at" not in result
            and (not result.get("row_count_changes") or
                 result["row_count_changes"][-1]["before"] == count)):
        result["lower_count"] = dict(page=n, before=expected, observed=count)
        return
    if "lower_count" in result:
        # After a corroborated increase an older snapshot may span adjacent
        # outward pages. Only retain the same previously observed one-row lag.
        # A run of these pages requires a full return at the high count below.
        # Do not revisit the page, lower the target or move the turning point.
        earlier = result.get("additional_reversals", [])
        previous = earlier[-1] if earlier else result["lower_count"]
        if "initial_rows" not in result:
            # An initial one-row shortfall may persist. Keep collecting
            # only with the actual receipts for each intervening outward
            # page. Count hints alone cannot establish a repeated snapshot.
            receipts = result.get("requests", [])
            if (not backward and previous["page"] < n < (expected + 49) // 50
                    and previous["before"] == expected and count == expected - 1
                    and len(receipts) == n and receipts[0].get("official_rows") == expected
                    and receipts[previous["page"]-1].get("official_rows") == count
                    and receipts[-1].get("official_rows") == count
                    and all(r.get("page_number") == i and r.get("backward") is False
                            and r.get("http_status") == 200 for i, r in enumerate(receipts, 1))):
                result.setdefault("additional_reversals", []).append(
                    dict(page=n, backward=False, before=expected, observed=count)
                )
                return
            return _defer_count_decision(result, n, backward, count, expected)
        separated = (backward and not previous.get("backward")) or (
            n < previous["page"] - 1 if backward else n > previous["page"] + 1
        )
        same_snapshot = (
            not backward and not previous.get("backward") and n == previous["page"] + 1
            and previous["before"] == expected and previous["observed"] == count == expected - 1
            and result.get("row_count_changes") and result["row_count_changes"][-1]["before"] == count
        )
        if ("initial_rows" in result and result.get("first_page_rows") == 50
                and (separated or same_snapshot) and 0 < expected - count <= 2
                and (3 if backward else 1) < n < (expected + 49) // 50
                and (count - 1) // 50 == (expected - 1) // 50):
            result.setdefault("additional_reversals", []).append(
                dict(page=n, backward=backward, before=expected, observed=count)
            )
            return
        if not earlier or count < expected:
            return _defer_count_decision(result, n, backward, count, expected)
    # Retain rolling growth on the existing return traversal. A new count
    # never extends navigation or certifies its own prefix.
    width = result.get("first_page_rows")
    if (not width or width != 50 or n == 1 or count < expected
            or (backward and "return_increase_at" in result and "lower_count" in result)
            or count - result.get("initial_rows", expected) >= width
            or (count - 1) // width != (expected - 1) // width):
        return _defer_count_decision(result, n, backward, count, expected)
    if backward:
        result.setdefault("return_increase_at", n)
        result.setdefault("return_growth_pages", []).append(n)
    result.setdefault("initial_rows", expected)
    result["expected_rows"] = count
    result.setdefault("row_count_changes", []).append(dict(page=n, before=expected, after=count))


def verify_lower_count(forward, returning, target, page=2):
    """Accept only a complete stable return, retaining every observed disclosure.

    The single affected page can match the final slice exactly, or be displaced one
    row by a newer first-page entry. A persistent decline or loss stays held.
    """
    total = forward[0][0]
    if (total <= 101 or (total - 1) % 50 == 0 or len(forward) != (total + 49) // 50
            or not 1 < page < len(forward)
            or len(returning) != len(forward) or returning[-1] != forward[-1]):
        raise ValueError("Incomplete announcement count check")
    final = []
    seen = set()
    previous = None
    for j, (count, batch) in enumerate(returning):
        if count != total or len(batch) != min(50, total - j * 50):
            raise ValueError("Incomplete return traversal")
        for item in batch:
            key = str(item.get("NEWSID") or "").strip().lower()
            stamp = str(item.get("DissemDT") or "")
            if (not key or key in seen or not re.fullmatch(r"[0-9]{6}", str(item.get("SCRIP_CD") or ""))
                    or str(item.get("NEWS_DT"))[:10] != target or not stamp.startswith(target+"T")):
                raise ValueError("Invalid announcement identity")
            when = datetime.fromisoformat(stamp)
            if when.tzinfo is not None or (previous is not None and when > previous):
                raise ValueError("Invalid announcement order")
            previous = when
            seen.add(key)
            final.append(item)
    for j, (count, batch) in enumerate(forward):
        # The announced target was never lowered. Every forward row, including
        # those around the boundary, must have identical source facts on return.
        if count != total:
            raise ValueError("Different announcement target")
        if not _same_announcement_page(batch, returning[j][1]):
            start = j * 50 + 1
            if (j != page - 1 or not _same_announcement_page(batch, final[start:start+50]) or
                    datetime.fromisoformat(final[0]["DissemDT"]) <= datetime.fromisoformat(final[1]["DissemDT"])):
                raise ValueError("Announcement changed or disappeared")
    return final


def verify_announcement_growth(forward, returning, target):
    """Prove that the only change was insertion of newer records at the front.

    Each entry is (reported total, page rows). The turning page belongs to
    both traversals. Neither extra navigation nor speculative records are used.
    """
    if len(forward) < 2 or len(forward) != len(returning):
        raise ValueError("Incomplete announcement traversal")
    total = forward[-1][0]
    if not 0 < total - forward[0][0] < 50 or len(forward) != (total + 49) // 50:
        raise ValueError("Unbounded announcement growth")
    final = []
    for j, (count, items) in enumerate(returning):
        if count != total or len(items) != min(50, total - 50 * j):
            raise ValueError("Incomplete return page or unstable announcement count")
        final.extend(items)
    ids, stamps = set(), []
    for item in final:
        key = str(item.get("NEWSID") or "").strip().lower()
        if (not key or key in ids or not re.fullmatch(r"[0-9]{6}", str(item.get("SCRIP_CD") or ""))
                or str(item.get("NEWS_DT"))[:10] != target):
            raise ValueError("Invalid or duplicate announcement identity")
        ids.add(key)
        stamp = datetime.fromisoformat(str(item.get("DissemDT") or ""))
        if stamp.tzinfo is not None or stamp.date().isoformat() != target or "T" not in item["DissemDT"]:
            raise ValueError("Invalid announcement publication date")
        if stamps and stamp > stamps[-1]:
            raise ValueError("Announcement order changed")
        stamps.append(stamp)
    previous = forward[0][0]
    for j, (count, items) in enumerate(forward):
        offset = total - count
        start = 50 * j + offset
        if (not previous <= count <= total or len(items) != min(50, count - 50 * j)
                or not _same_announcement_page(items, final[start:start + len(items)])):
            raise ValueError("Forward announcements do not match the final list")
        if offset and stamps[offset - 1] <= stamps[offset]:
            raise ValueError("Ambiguous announcement insertion time")
        previous = count
    return final


def reconcile_late_prefix(forward, returning, target):
    """Verify the intact forward list plus one bounded, evidenced prefix.

    The return list is ordered from page one to the turning page. Its new
    page one is mandatory. No missing row is inferred. Every observed
    earlier and later slice must match on source facts, including the edges.
    """
    if len(forward) < 3 or len(returning) != len(forward):
        raise ValueError("Incomplete return traversal")
    old, new = forward[0][0], returning[0][0]
    delta = new - old
    if (not 0 < delta < 50 or returning[1][0] != new or
            (old + 49) // 50 != len(forward) or (new + 49) // 50 != len(forward)
            or returning[-1] != forward[-1]):
        raise ValueError("Unproven return increase")
    original = []
    for j, (total, batch) in enumerate(forward):
        if total != old or len(batch) != min(50, old - j * 50):
            raise ValueError("Invalid original page")
        original.extend(batch)
    final = returning[0][1][:delta] + original
    if len(final) != new:
        raise ValueError("Missing new records")
    seen = set()
    stamps = []
    for row in final:
        key = str(row.get("NEWSID") or "").strip().lower()
        stamp = str(row.get("DissemDT") or "")
        if (not key or key in seen or not re.fullmatch(r"[0-9]{6}", str(row.get("SCRIP_CD") or ""))
                or str(row.get("NEWS_DT") or "")[:10] != target or not stamp.startswith(target + "T")):
            raise ValueError("Invalid late announcement identity or date")
        t = datetime.fromisoformat(stamp)
        if t.tzinfo is not None or (stamps and t > stamps[-1]):
            raise ValueError("Invalid late announcement publication order")
        seen.add(key)
        stamps.append(t)
    if stamps[delta - 1] <= stamps[delta]:
        raise ValueError("Ambiguous late announcement insertion")
    previous = new
    for j, (total, batch) in enumerate(returning):
        source = final if total == new else original
        if (total not in (old, new) or total > previous
                or not _same_announcement_page(source[j * 50:(j + 1) * 50], batch)):
            raise ValueError("Return announcement slice disagrees")
        previous = total
    return final


def _verify_repeated_reversals(forward, returning):
    """Validate bounded drops and independently corroborate any adjacent lag.

    Walk the genuine observations in acquisition order, counting the pivot once.
    The final three observations must independently report the highest total.
    The caller still has to prove every row in every displaced slice.
    """
    pages = len(forward)
    counts = [count for count, _ in forward + returning[-2::-1]]
    highest = max(counts)
    if (counts[-3:] != [highest] * 3 or highest - min(counts) >= 50
            or (min(counts) + 49) // 50 != pages):
        raise ValueError("Unconfirmed announcement high-water count")
    peak = counts[0]
    reversals = 0
    full_return = all(total == highest for total, _ in returning)
    for index, count in enumerate(counts):
        if count < peak:
            if (index == pages - 1 or count < peak - 2 or (not reversals and (
                        index >= pages or peak == counts[0] or count != peak - 1
                        or count not in counts[:index]))):
                raise ValueError("Unconfirmed announcement reversal")
            if counts[index - 1] < peak or counts[index + 1] < peak:
                # Every adjacent observation must match the same known old
                # total. The pivot and all reverse pages must form a complete
                # independent list. verify_mixed_counts then checks every slot.
                if (not full_return or index >= pages - 1 or count != peak - 1
                        or count not in counts[:counts.index(peak)]):
                    raise ValueError("Unconfirmed consecutive announcement lag")
            reversals += 1
        else:
            peak = count
    if reversals < 2:
        raise ValueError("Missing repeated announcement reversal")


def verify_mixed_counts(forward, returning, target, lower_page=None, *, repeated=False):
    """Prove a single ordered list from overlapping slices with a moving head.

    Require forward growth and bounded reversals or a late increase
    corroborated on return. Every slot must have
    been observed. A disappearance, edit, gap or ambiguous time stops coverage.
    """
    if len(forward) < 3 or len(forward) != len(returning) or forward[-1] != returning[-1]:
        raise ValueError("Incomplete mixed announcement traversal")
    initial, peak, total = forward[0][0], forward[-1][0], returning[0][0]
    if not (0 < initial < peak <= total <= 50000 and total - initial < 50
            and (initial + 49) // 50 == (total + 49) // 50 == len(forward)):
        raise ValueError("Unbounded mixed announcement traversal")
    if repeated:
        _verify_repeated_reversals(forward, returning)
    elif lower_page is not None:
        if (not 2 < lower_page < len(forward) or peak != total
                or any(count != total for count, _ in returning)):
            raise ValueError("Unconfirmed lower announcement total")
    # A further change on return needs two independent interior slices
    # at the final count as well as the first-page recheck.
    elif (peak == total or len(returning) < 4 or returning[1][0] != total
          or returning[2][0] != total
          or any(count not in (peak, total) for count, _ in returning)
          or any(a[0] < b[0] for a, b in zip(returning, returning[1:]))):
        raise ValueError("Unconfirmed late announcement total")

    previous = initial
    if not repeated:
        for page, (count, _) in enumerate(forward, start=1):
            if page == lower_page:
                if (count != previous - 1 or count not in {v for v, _ in forward[:page-1]}
                        or previous != peak):
                    raise ValueError("Unrecognized announcement reversal")
            elif not previous <= count <= peak:
                raise ValueError("Unstable forward announcement total")
            else:
                previous = count
    return _announcement_positions(forward, returning, target, total)


def _verify_changing_prefix(forward, returning, target, receipts, total, *, initial_lag):
    """Check the original UI observations before admitting a new count trajectory.

    Both lists are in page order with one common pivot. Reconstruct acquisition
    order and use reported, not target, counts to position every observation.
    """
    pages = len(forward)
    if (len(returning) != pages or len(receipts) != 2*pages-1 or pages < 4
            or forward[-1] != returning[-1] or not 0 < total <= 50000):
        raise ValueError("Incomplete announcement trajectory")
    observed, prior = [], None
    for i, ((reported, batch), receipt) in enumerate(zip(forward + returning[-2::-1], receipts)):
        n = i+1 if i < pages else 2*pages-i-1
        count = receipt.get("official_rows")
        when = datetime.fromisoformat(str(receipt.get("retrieved_at") or ""))
        if (receipt.get("page_number") != n or receipt.get("backward") is not (i >= pages)
                or receipt.get("http_status") != 200 or type(count) is not int
                or count != reported or not 0 < count <= total or (count + 49) // 50 != pages
                or when.utcoffset() is None or (prior is not None and when <= prior)):
            raise ValueError("Inconsistent announcement page receipt")
        prior = when
        for row in batch:
            if not re.fullmatch(r"[a-z0-9_-]{1,100}", str(row.get("NEWSID") or "").strip().lower()):
                raise ValueError("Invalid announcement identity")
            stamp = datetime.fromisoformat(str(row.get("DissemDT") or ""))
            if stamp.tzinfo is not None or stamp.replace(tzinfo=IST) > when:
                raise ValueError("Announcement disseminated after observation")
        observed.append((count, batch))
    counts = [count for count, _ in observed]
    if initial_lag:
        # All lagging slices must match the shifted positions exactly.
        # The pivot and entire return independently retain the original high.
        if (counts[0] != total or counts.count(total-1) < 2
                or min(counts) != total-1 or any(c != total for c in counts[pages-1:])):
            raise ValueError("Unverified initial announcement shortfall")
    else:
        # Page one and two interior observations must agree at the final
        # total. Every intervening return total must itself be corroborated.
        pivot = counts[pages-1]
        intermediate = [c for c in counts[pages:] if pivot < c < total]
        if (any(a > b for a, b in zip(counts, counts[1:]))
                or counts[-3:] != [total] * 3 or not intermediate
                or any(intermediate.count(c) < 2 for c in set(intermediate))):
            raise ValueError("Uncorroborated rolling announcement prefix")
    return _announcement_positions(observed[:pages], observed[pages-1:][::-1], target, total)


def _verify_single_lag(final, counts, receipts, forward):
    """Prove a single new publication over a stale block on the return.

    Called only after reopening each page and checking every displaced
    position and all repeated facts. A count that merely appeared three
    times is insufficient. Anchor the late row to both acquisition clocks,
    then independently reproduce the entire affected interior from the
    outward leg, including the slots skipped at the change boundaries.
    """
    total = len(final)
    if total not in counts or counts[-2:] != [total, total]:
        raise ValueError("Unconfirmed final announcement total")
    first = counts.index(total)
    # The three preceding return observations must establish exactly one
    # fewer row. Then require one or more independent high pages, exactly
    # one trailing lag block, and fresh confirmations on pages two and one.
    before = total - 1
    if (first < len(forward) + 3 or counts[first-3:first] != [before]*3
            or first >= len(counts)-3 or counts[-3] != before):
        raise ValueError("Missing independent announcement count anchors")
    lag = counts.index(before, first)
    if (any(c != total for c in counts[first:lag])
            or any(c != before for c in counts[lag:-2])):
        raise ValueError("Ambiguous announcement count recurrence")

    def observed(i):
        return datetime.fromisoformat(receipts[i]["retrieved_at"])

    def published(row):
        return datetime.fromisoformat(row["DissemDT"]).replace(tzinfo=IST)

    newest = published(final[0])
    # Both exchange clocks must place the same item inside the same interval.
    secondary = datetime.fromisoformat(final[0]["NEWS_DT"])
    if (secondary.tzinfo is not None or not observed(first-1) < newest <= observed(first)
            or not observed(first-1) < secondary.replace(tzinfo=IST) <= observed(first)):
        raise ValueError("Unconfirmed announcement publication interval")
    for i, count in enumerate(counts):
        if published(final[total-count]) > observed(i):
            raise ValueError("Announcement prefix unavailable at reported count")

    # Boundaries can skip a position even when no repeated identifier
    # conflicts. Demand an outward witness for the whole affected range,
    # including every older row carried onto the final page one.
    independent = set()
    for i, (count, rows) in enumerate(forward):
        start = 50*i + total-count
        independent.update(range(start, start+len(rows)))
    left = total - counts[0]
    right = receipts[first-1]["page_number"]*50 + 1
    if not 0 < left < 50 or not all(i in independent for i in range(left, right)):
        raise ValueError("Missing independent announcement boundary evidence")

    return dict(method="One added disclosure with an independently verified return lag",
                high_pages=[r["page_number"] for c, r in zip(counts, receipts) if c == total],
                lag_pages=[r["page_number"] for r in receipts[lag:-2]],
                previous_count=before, final_count=total, announcement=final[0]["NEWSID"],
                published_at=newest.isoformat(), previous_observation=observed(first-1).isoformat(),
                first_high_observation=observed(first).isoformat(),
                outward_positions_checked=right-left)


def _verify_deferred_pages(dest, target, result, batches):
    """Reopen the retained UI evidence independently of the counter state.

    Use the recorded totals at each exact visit. A complete stable return
    must reproduce every prior fact at its displaced position. If the return
    itself moved, require corroborated totals and a fully observed order.
    The turning page still has only one observation.
    """
    from titan.pipeline.review_contract import parse

    def original(ref, expected):
        path = dest / expected
        if (ref.get("file") != expected or path.is_symlink() or not path.is_file()
                or not 0 < path.stat().st_size == ref.get("bytes") <= MAX_BYTES):
            raise ValueError("Missing or invalid announcement evidence")
        raw = path.read_bytes()
        if fingerprint(raw) != {"bytes": ref["bytes"], "sha256": ref.get("sha256")}:
            raise ValueError("Changed announcement evidence")
        return parse(raw)

    total, receipts = result["expected_rows"], result["requests"]
    pages = (total + 49)//50
    if pages < 3 or len(receipts) != 2*pages-1 or len(batches) != len(receipts):
        raise ValueError("Incomplete announcement page evidence")
    date_arg = target.replace("-", "")
    ui = ROOT + SOURCES["announcements"][0]
    observed, prior = [], None
    for i, (rec, batch) in enumerate(zip(receipts, batches)):
        backward = i >= pages
        n = 2*pages-i-1 if backward else i+1
        name = target + ("_ann_recheck_" if backward else "_ann_page_") + f"{n:03d}"
        base, _, query = rec["url"].partition("?")
        when = datetime.fromisoformat(rec["retrieved_at"])
        if (base != "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
                or "#" in rec["url"] or rec["page_number"] != n or rec["backward"] is not backward
                or rec["http_status"] != 200 or when.utcoffset() is None or when > datetime.now(IST)
                or (prior is not None and when <= prior)
                or parse_qs(query, keep_blank_values=True, strict_parsing=True) != dict(
                    pageno=[str(n)], strCat=["-1"], strPrevDate=[date_arg], strScrip=[""],
                    strSearch=["P"], strToDate=[date_arg], strType=["C"], subcategory=["-1"])):
            raise ValueError("Invalid announcement origin, order or time")
        prior = when
        dom = original(rec["after_dom"], name+"_after_dom.json")
        if (not isinstance(dom, dict) or dom.get("url") not in (ui, ui.removesuffix(".html"))
                or not isinstance(dom.get("text"), str) or not dom["text"].strip()
                or page_blocked(dom["text"])):
            raise ValueError("Unverified announcement page")
        document = original(rec, name+".json")
        counter, = document["Table1"]
        count = rec["official_rows"]
        if (type(count) is not int or not 0 < count <= total <= 50000 or (count+49)//50 != pages
                or str(counter["ROWCNT"]) != str(count) or document["Table"] != batch
                or len(batch) != min(50, count-50*(n-1))):
            raise ValueError("Inconsistent announcement page or count")
        for row in batch:
            stamp = datetime.fromisoformat(str(row.get("DissemDT") or ""))
            if (not re.fullmatch(r"[a-z0-9_-]{1,100}", str(row.get("NEWSID") or "").strip().lower())
                    or stamp.tzinfo is not None or stamp.replace(tzinfo=IST) > when):
                raise ValueError("Invalid announcement identity or observation time")
        observed.append((count, batch))
    counts = [c for c, _ in observed]
    forward, returning = observed[:pages], observed[pages-1:][::-1]
    if total-min(counts) >= 50 or counts[pages-1] != max(counts[:pages]):
        raise ValueError("Unconfirmed announcement pivot or final total")
    stable = all(c == total for c, _ in returning)
    # A new total during a shifting return must have appeared on at least
    # two different pages. A lone observation cannot define a new prefix.
    if not stable:
        prior_counts = set(counts[:pages])
        for c in set(counts[pages:]) - prior_counts:
            if counts[pages:].count(c) < 2:
                raise ValueError("Uncorroborated announcement return")
    final = _announcement_positions(forward, returning, target, total)
    if stable and not _same_announcement_page(final, [r for _, page in returning for r in page]):
        raise ValueError("Independent announcement return disagrees")
    if counts[-3:] != [total]*3:
        result["return_lag_evidence"] = _verify_single_lag(final, counts, receipts, forward)
    return final, stable, counts


def _announcement_positions(forward, returning, target, total):
    """Require an original observation at every position and match all overlaps."""
    slots = [None] * total
    boundaries = set()
    for observations in (forward, returning):
        for page, (count, batch) in enumerate(observations, start=1):
            start = (page - 1) * 50
            if not isinstance(batch, list) or len(batch) != min(50, count - start):
                raise ValueError("Missing mixed announcement records")
            offset = total - count
            if offset:
                boundaries.add(offset)
            for index, item in enumerate(batch, start + offset):
                if (not isinstance(item, dict) or (slots[index] is not None
                        and not _same_announcement_page([slots[index]], [item]))):
                    raise ValueError("Observed announcement slices disagree")
                slots[index] = item

    seen = set()
    prior = None
    for index, item in enumerate(slots):
        if item is None:
            raise ValueError("Unobserved announcement position")
        key = str(item.get("NEWSID") or "").strip().casefold()
        stamp = str(item.get("DissemDT") or "")
        if (not key or key in seen or not re.fullmatch(r"[0-9]{6}", str(item.get("SCRIP_CD") or ""))
                or str(item.get("NEWS_DT") or "")[:10] != target or not stamp.startswith(target + "T")):
            raise ValueError("Invalid mixed announcement identity or date")
        current = datetime.fromisoformat(stamp)
        if (current.tzinfo is not None or (prior is not None and current > prior)
                or (index in boundaries and current == prior)):
            raise ValueError("Ambiguous announcement order or insertion")
        prior = current
        seen.add(key)
    return slots


def _same_announcement_page(original, observed):
    """Compare ordered disclosure facts, including on displaced slices.

    Page/display counters and calculated display lag can vary. Keep all fields
    in the raw files and compare the source facts, including attachment metadata.
    """
    display = {"RN", "TotalPageCnt", "OLD", "TimeDiff"}

    def facts(row):
        return json.dumps({key: value for key, value in row.items() if key not in display},
                          sort_keys=True, ensure_ascii=False, allow_nan=False)

    return len(original) == len(observed) and all(
        isinstance(left, dict) and isinstance(right, dict) and facts(left) == facts(right)
        for left, right in zip(original, observed)
    )


def announcement_day(page: Any, target: str, dest: Path, result: dict[str, Any]) -> list[dict[str, Any]]:
    result["requests"] = []

    def fetch(n: int, label: str) -> dict[str, Any]:
        backward = label.startswith("ann_recheck")
        if n != 1 or backward:
            page.wait_for_timeout(BSE_PACING_MS)
        stage = (
            "page_1_stability_recheck"
            if n == 1 and "recheck" in label
            else "pagination_response"
            if backward or n > 1
            else "first_announcements_response"
        )
        with timed(result, stage, page=n, label=label):
            return announcement_ui_response(page, target, target, dest, result, n, f"{target}_{label}", backward=backward)

    obj = fetch(1, "ann_page_001")
    expected = result["expected_rows"]
    if expected == 0:
        fetch(1, "ann_page_001_recheck")
        result.update(
            status="VALIDATED_DATED_RECORDS",
            coverage="BSE confirmed zero announcements for the requested window.",
            pagination_stable=True,
            unique_ids=True,
            record_dates_match=True,
            captured_unique_rows=0,
            duplicate_records=0,
            exports=[],
        )
        return []
    rows = require_rows(obj["Table"], ["NEWSID", "SCRIP_CD", "NEWS_DT"])
    pages = (expected + len(rows) - 1) // len(rows)
    unique: dict[str, dict[str, Any]] = {}
    duplicate_count = 0

    def add(records: list[dict[str, Any]]) -> None:
        nonlocal duplicate_count
        for row in records:
            ident = str(row["NEWSID"] or "")
            if not ident.strip():
                raise ValueError("Empty NEWSID")
            if ident in unique:
                if not _same_announcement_page([unique[ident]], [row]):
                    raise ValueError("Conflicting records for NEWSID " + ident)
                duplicate_count += 1
            else:
                unique[ident] = row
        result.update(captured_unique_rows=len(unique), duplicate_records=duplicate_count)
        write_blob(dest, f"{target}_partial_checkpoint.json", json.dumps(list(unique.values()), ensure_ascii=False).encode())

    add(rows)
    result["first_page_rows"] = len(rows)
    forward = [(expected, rows)]
    for n in range(2, pages + 1):
        obj = fetch(n, "ann_page_%03d" % n)
        batch = require_rows(obj.get("Table"), ["NEWSID", "SCRIP_CD", "NEWS_DT"])
        forward.append((result["expected_rows"], batch))
        add(batch)
    check = obj
    returning = [forward[-1]]
    for n in range(pages - 1, 0, -1):
        check = fetch(n, "ann_recheck_%03d" % n)
        returning.append((result["expected_rows"], check["Table"]))
    if "return_boundary_at" in result:
        # The additional page was never visited. No export or coverage claim.
        raise ValueError("Return crossed original announcement page boundary")
    lower = result.get("lower_count")
    late = result.get("return_increase_at")
    if "deferred_count_at" in result:
        batches = [batch for _, batch in forward + returning[1:]]
        final, stable, counts = _verify_deferred_pages(dest, target, result, batches)
        write_blob(dest, f"{target}_partial_checkpoint.json", json.dumps(final, ensure_ascii=False).encode())
        result.update(status="VALIDATED_DATED_RECORDS", captured_unique_rows=len(final),
                      pagination_stable=False, unique_ids=True, record_dates_match=True,
                      reconciliation="Original page bytes and all displaced source positions verified",
                      complete_stable_return=stable, observed_counts=counts, mixed_count_verified=True,
                      prefix_count=len(final)-expected, boundary_overlaps=duplicate_count, duplicate_records=0)
        return final
    initial_lag = bool(lower and result.get("additional_reversals") and "initial_rows" not in result)
    rolling = len(result.get("return_growth_pages", [])) > 1
    if initial_lag or rolling or (forward[-1][0] > expected and (lower or late)):
        returning.reverse()
        additional = result.get("additional_reversals", [])
        for change in ([lower] if lower else []) + additional:
            # The completeness target never shrank. Restore each actual count
            # only to locate that observation in the final ordering.
            observations = returning if change.get("backward") else forward
            at = change["page"] - 1
            observations[at] = (change["observed"], observations[at][1])
        if initial_lag or rolling:
            final = _verify_changing_prefix(forward, returning, target, result["requests"],
                                            result["expected_rows"], initial_lag=initial_lag)
        else:
            final = verify_mixed_counts(forward, returning, target, lower["page"] if lower else None,
                                        repeated=bool(additional))
        if len(final) != result["expected_rows"]:
            raise ValueError("Reconciled announcement target mismatch")
        result.update(status="VALIDATED_DATED_RECORDS", captured_unique_rows=len(final),
                      pagination_stable=False, unique_ids=True, record_dates_match=True,
                      reconciliation="Bounded changes verified at every observed position",
                      mixed_count_verified=True, prefix_count=len(final) - expected,
                      boundary_overlaps=duplicate_count, duplicate_records=0)
        write_blob(dest, f"{target}_partial_checkpoint.json", json.dumps(final, ensure_ascii=False).encode())
        return final
    if "lower_count" in result:
        final = verify_lower_count(forward, returning[::-1], target, result["lower_count"]["page"])
        result.update(status="VALIDATED_DATED_RECORDS", captured_unique_rows=len(final),
                      pagination_stable=False, unique_ids=True, record_dates_match=True,
                      reconciliation="Original total restored, every observed row verified on full return",
                      boundary_overlaps=duplicate_count, duplicate_records=0)
        write_blob(dest, f"{target}_partial_checkpoint.json", json.dumps(final, ensure_ascii=False).encode())
        return final
    if result.get("return_increase_at"):
        final = reconcile_late_prefix(forward, returning[::-1], target)
        result.update(status="VALIDATED_DATED_RECORDS", captured_unique_rows=len(final),
                      pagination_stable=False, unique_ids=True, record_dates_match=True,
                      reconciliation="Stable original plus verified late prefix across observed slices",
                      prefix_count=len(final) - expected, duplicate_records=0)
        write_blob(dest, f"{target}_partial_checkpoint.json", json.dumps(final, ensure_ascii=False).encode())
        return final
    if result.get("row_count_changes"):
        final = verify_announcement_growth(forward, returning[::-1], target)
        result.update(status="VALIDATED_DATED_RECORDS", captured_unique_rows=len(final),
                      pagination_stable=True, unique_ids=True, record_dates_match=True,
                      reconciliation="Verified newer prefix and stable return traversal",
                      boundary_overlaps=duplicate_count, duplicate_records=0)
        write_blob(dest, f"{target}_partial_checkpoint.json", json.dumps(final, ensure_ascii=False).encode())
        return final
    if pages == 1:
        check = fetch(1, "ann_page_001_recheck")
        returning = [(expected, check["Table"])]
    # The pivot is visited only once. Compare every already-observed return
    # page, even when ROWCNT and page-one identifiers have stayed constant.
    stable = len(returning) == len(forward) and all(
        _same_announcement_page(original, observed)
        for (_, original), (_, observed) in zip(forward, reversed(returning))
    )
    allrows = list(unique.values())
    if len({str(row["NEWSID"]).strip().casefold() for row in allrows}) != len(allrows):
        result.update(pagination_stable=False, unique_ids=False)
        raise ValueError("Duplicate normalized announcement identity")
    dates_ok = all(str(x["NEWS_DT"])[:10] == target for x in allrows)
    result.update(pagination_stable=stable, unique_ids=True, record_dates_match=dates_ok)
    if len(allrows) != expected:
        raise ValueError("Unique announcement count mismatch: %s != %s" % (len(allrows), expected))
    if not stable or not dates_ok:
        raise ValueError("Announcement stability/date verification failed")
    result["status"] = "VALIDATED_DATED_RECORDS"
    return allrows


def announcement_pages(
    page: Any, target: str, dest: Path, responses: list[dict[str, Any]], result: dict[str, Any]
) -> None:
    # BSE requires a category/security for multi-day submissions. An unfiltered
    # single-day submission includes all categories, including on holidays.
    first = date.fromisoformat(result.get("requested_from_date", target))
    last = date.fromisoformat(target)
    if first > last:
        raise ValueError("Inverted BSE announcements window")
    result.update(exports=[], daily_reconciliation=[], retry_policy="One UI collection per calendar day")
    allrows = []
    seen = set()
    for offset in range((last - first).days + 1):
        day = first + timedelta(days=offset)
        daily = {"date": day.isoformat()}
        result["daily_reconciliation"].append(daily)
        for control in ("from", "to"):
            field = page.locator(f"#corporates-ann-{control}-date")
            field.fill(day.strftime("%d/%m/%Y"))
            field.press("Tab")
        rows = announcement_day(page, day.isoformat(), dest, daily)
        for row in rows:
            news_id = str(row["NEWSID"]).strip().casefold()
            if news_id in seen:
                raise ValueError(f"NEWSID repeated across BSE dates: {news_id}")
            seen.add(news_id)
        allrows.extend(rows)
    days = result["daily_reconciliation"]
    result["requests"] = [request for day in days for request in day["requests"]]
    result["exports"] = [
        export_rows(
            dest,
            "announcements",
            allrows,
            ["NEWSID", "SCRIP_CD", "NEWS_DT"],
            days[0]["requests"][0]["url"],
            "All categories, with separate verified daily responses for the inclusive window",
        )
    ] if allrows else []
    result.update(
        status="VALIDATED_DATED_RECORDS",
        expected_rows=sum(d["expected_rows"] for d in days),
        captured_unique_rows=len(seen), duplicate_records=sum(d["duplicate_records"] for d in days),
        pagination_stable=all(d["pagination_stable"] for d in days), record_dates_match=True, unique_ids=True,
        coverage=("Changing totals reconciled by verified positions. Attachment review is separate."
                  if any(d.get("mixed_count_verified") for d in days)
                  else "One lower count checked against the full original total and all observed rows"
                  if any(d.get("lower_count") for d in days)
                  else "Late prefix reconciled. Count changed on return. Attachment review is separate."
                  if any(d.get("return_increase_at") for d in days)
                  else "Newer prefix verified against stable return ROWCNT; material attachments remain research work"
                  if any(d.get("row_count_changes") for d in days)
                  else "All unique rows reconciled to stable official ROWCNT; publication times retained; material attachments remain research work"),
    )


def fill_dates(page: Any, target: str) -> list[str]:
    value = date.fromisoformat(target).strftime("%d/%m/%Y")
    loc = page.locator("input")
    filled = []
    for i in range(loc.count()):
        e = loc.nth(i)
        ident = e.get_attribute("id") or ""
        if (
            ("date" in ident.lower() or ident in ["SelectFromDt", "SelectToDt"])
            and e.is_visible()
            and e.get_attribute("type") not in ["checkbox", "radio", "button", "submit"]
        ):
            try:
                e.fill(value)
                e.press("Tab")
                filled.append(ident)
            except Exception:
                pass
    return filled


def select_deals(page, target, result):
    """Select each report before setting its filters. Require a dated response downstream."""
    result["requested_controls"] = {}
    for value in ("1", "2"):
        select = page.locator("#SelectDeal")
        select.select_option(value)
        market = page.locator("#checkId")
        if not market.count():
            raise ValueError("Missing whole-market deal control")
        market.check()
        fields = fill_dates(page, target)
        expected = date.fromisoformat(target).strftime("%d/%m/%Y")
        if (select.input_value() != value or not market.is_checked()
                or len(set(fields)) != 2 or len(fields) != 2
                or any(page.locator("#"+key).input_value() != expected for key in fields)):
            raise ValueError("Unverified deal controls")
        if result.get("access_errors"):
            raise PermissionError("Deal access denied")
        result["date_controls_filled"] = fields
        receipt = dict(day=target, fields=fields, all_market=True, submitted_at=now())
        result["requested_controls"][value] = receipt
        submit(page)
        receipt["settled_at"] = now()
        if result.get("access_errors"):
            raise PermissionError("Deal access denied")


def _dated_deals(responses, dest, target, value, receipt):
    """Bind one whole-market response to this submission, not a helper or a prior result."""
    from titan.pipeline.review_contract import parse

    day = date.fromisoformat(target).strftime("%d/%m/%Y")
    start, end = (datetime.fromisoformat(receipt[k]) for k in ("submitted_at", "settled_at"))
    if (receipt["day"] != target or receipt["all_market"] is not True
            or start.utcoffset() is None or end.utcoffset() is None or not start <= end <= datetime.now(IST)):
        raise ValueError("Missing deal submission evidence")
    candidates = []
    for item in responses:
        base, _, query = item["url"].partition("?")
        if base != "https://api.bseindia.com/BseIndiaAPI/api/BulkDealData_ng/w" or item["method"] == "OPTIONS":
            continue
        params = parse_qs(query, keep_blank_values=True, strict_parsing=True)
        observed = datetime.fromisoformat(item["response_observed_at"])
        if start <= observed <= end or value in params.get("DealType", []):
            candidates.append((item, params, observed))
    if len(candidates) != 1:
        raise ValueError("Missing or ambiguous dated deal response")
    item, params, observed = candidates[0]
    if (item["http_status"] != 200 or item["method"] != "GET" or "#" in item["url"]
            or params != dict(DealType=[value], sc_code=[""], FDate=[day], TDate=[day])
            or not start <= observed <= datetime.fromisoformat(item["retrieved_at"]) <= end
            or item.get("capture_error") or not re.fullmatch(r"response_[0-9]+[.]json", item["file"])):
        raise ValueError("Unverified deal scope or clock")
    path = dest / item["file"]
    if path.is_symlink() or not path.is_file() or not 0 < path.stat().st_size <= MAX_BYTES:
        raise ValueError("Missing original deal response")
    raw = path.read_bytes()
    if fingerprint(raw) != {"bytes": item["bytes"], "sha256": item["sha256"]}:
        raise ValueError("Changed deal response")
    doc = parse(raw)
    if not isinstance(doc, dict) or set(doc) != {"Table"} or not isinstance(doc["Table"], list):
        raise ValueError("Invalid deal table")
    for row in doc["Table"]:
        if (not isinstance(row, dict)
                or not re.fullmatch(r"[1-9][0-9]{5}", str(row.get("SCRIP_CODE")))
                or row.get("TRANSACTION_TYPE") not in ("P", "S")
                or any(not isinstance(row.get(k), str) or not row[k].strip()
                       for k in ("CLIENT_NAME", "scripname"))):
            raise ValueError("Missing or invalid deal identity or side")
        for field in ("QUANTITY", "PRICE"):
            value = str(row.get(field))
            if not re.fullmatch(r"[0-9]+(?:[.][0-9]+)?", value) or Decimal(value) <= 0:
                raise ValueError("Invalid deal " + field)
            if field == "QUANTITY" and Decimal(value) != Decimal(value).to_integral_value():
                raise ValueError("Fractional share quantity")
    return item, doc["Table"]


def submit(page: Any) -> None:
    loc = page.locator("input[value='Submit'],button:has-text('Submit'),#btnSubmit,#ContentPlaceHolder1_btnSubmit")
    for i in range(loc.count()):
        if loc.nth(i).is_visible():
            loc.nth(i).click()
            settled(page)
            return
    raise ValueError("No visible report Submit control")


def file_candidates(snapshot: dict[str, Any], objects: list[Any], key: str) -> list[str]:
    urls: list[str] = []
    for x in snapshot["links"]:
        u = x["url"]
        text = (x["text"] or "").lower()
        base = urlparse(u).path.lower()
        if key == "delivery":
            keep = bool(re.search(r"/SCBSEALL.*\.(zip|txt)$", base, re.I))
        elif key == "regulatory_files":
            keep = bool(re.search(r"/(scrip\.zip|reg_ind[^/]*\.(zip|txt|csv))$", base))
        else:
            keep = bool(re.search(r"\.(csv|zip|xlsx?|pdf)$", base)) and any(
                w in (base + " " + text)
                for w in {
                    "asm": ["asm", "surveil", "short term", "long term"],
                    "gsm": ["gsm", "graded"],
                    "var_margin": ["varmargin", "var margin"],
                }[key]
            )
        if keep and official(u):
            urls.append(u)
    for obj in objects:
        for _, rows in row_arrays(obj):
            for r in rows:
                for k, v in r.items():
                    if k.lower() in ["url", "filepath", "file_path", "file_path_csv"] and isinstance(v, str):
                        u = urljoin(ROOT + "/", v.replace("\\", "/"))
                        if official(u) and re.search(r"\.(zip|csv|xlsx?|pdf)$", urlparse(u).path, re.I):
                            urls.append(u)
    return list({u.lower(): u for u in reversed(urls)}.values())


def dated_bse_links(
    key: str, target: str, snap: dict[str, Any], relevant: list[dict[str, Any]],
    dest: Path, result: dict[str, Any],
) -> list[str]:
    """Select one published report. Never fetch a constructed or stale link."""
    d = date.fromisoformat(target)
    if key == "delivery":
        report_path = f"/BSEDATA/gross/{d:%Y}/SCBSEALL{d:%d%m}.zip"
        endpoints = {"/bseindiaapi/api/grossposns/w", "/bseindiaapi/api/grossshortpos/w"}
    elif key == "gsm":
        report_path = f"/downloads1/List_of_GSM_Securities_{d:%d%m%Y}.CSV"
        endpoints = {"/bseindiaapi/api/mkt_eqt_eq_report_graded_serveil_gsm_ng/w"}
    else:
        raise ValueError("Unsupported dated BSE report")

    objects = []
    excluded: list[str] = []
    result["excluded_capture_files"] = excluded
    for rec in relevant:
        u = urlparse(rec["url"])
        name = rec.get("file", "")
        if (u.hostname != "api.bseindia.com" or u.scheme != "https"
                or u.path.rstrip("/").lower() not in endpoints):
            if rec.get("capture_error"):
                excluded.append(name)
            continue
        # Never treat a malformed report response as an ancillary script.
        if rec.get("capture_error") or rec.get("http_status") != 200 or not name.endswith(".json"):
            raise ValueError(f"Invalid {key} report capture: {name}")
        objects.append(safe_json_bytes((dest / name).read_bytes()))

    for link in file_candidates(snap, objects, key):
        if link == ROOT + report_path:
            return [link]
    result["publication_gap"] = f"No matching published {key} link for {target}"
    return []


def inspect_download(body: bytes, name: str) -> dict[str, Any]:
    if body.lstrip().lower().startswith((b"<!doctype html", b"<html")):
        raise ValueError("HTML returned instead of file")
    if name.lower().endswith(".zip"):
        with zipfile.ZipFile(io.BytesIO(body)) as z:
            if sum(i.file_size for i in z.infolist()) > MAX_BYTES * 4:
                raise ValueError("Expanded archive too large")
            bad = z.testzip()
            if bad:
                raise ValueError("Bad ZIP CRC: " + bad)
            return {"format": "zip", "members": [{"name": i.filename, "bytes": i.file_size} for i in z.infolist()]}
    if name.lower().endswith(".csv"):
        rows = list(csv.reader(io.StringIO(body.decode("utf-8-sig"))))
        if len(rows) < 2:
            raise ValueError("CSV has no data records")
        return {"format": "csv", "rows_including_header": len(rows), "first_rows": rows[:3]}
    if name.lower().endswith(".pdf") and body.startswith(b"%PDF"):
        return {"format": "pdf", "semantic_validation": "PENDING"}
    if name.lower().endswith((".xls", ".xlsx")):
        return {"format": "spreadsheet", "semantic_validation": "PENDING"}
    raise ValueError("Unsupported or invalid file format")


def download_dated_report(page: Any, dest: Path, url: str, key: str, target: str) -> dict[str, Any]:
    """Use the browser's download handler once for a previously selected BSE link."""
    from playwright.sync_api import Error as PlaywrightError

    if not official(page.url) or not url.startswith(ROOT + "/"):
        raise ValueError("Unexpected BSE report origin")
    with page.expect_download(timeout=40000) as event:
        try:
            response = page.goto(url, referer=page.url, wait_until="commit", timeout=30000)
        except PlaywrightError as exc:
            # Chromium aborts document navigation when a download begins.
            if "Download is starting" not in str(exc) and "ERR_ABORTED" not in str(exc):
                raise
        else:
            if response is not None:
                raise ValueError(f"Expected a browser download, received HTTP {response.status}")
    download = event.value
    if download.url != url or download.failure():
        raise ValueError("BSE download failed or returned an unexpected source")
    path = download.path()
    if path is None or not 0 < path.stat().st_size <= MAX_BYTES:
        raise ValueError("Empty, missing or oversized BSE report")
    name = "00_" + Path(urlparse(url).path).name
    body = path.read_bytes()
    check = inspect_download(body, name)
    if key == "delivery":
        expected = f"SCBSEALL{date.fromisoformat(target):%d%m}.TXT"
        if [Path(m["name"]).name.upper() for m in check["members"]] != [expected]:
            raise ValueError("Unexpected delivery ZIP content")
    elif key == "gsm":
        rows = list(csv.DictReader(io.StringIO(body.decode("utf-8-sig"))))
        require_rows(rows, ["Scrip Code", "ISIN", "GSM Stage"])
        codes = {r["Scrip Code"].strip() for r in rows}
        if len(codes) != len(rows) or not all(
            re.fullmatch(r"[0-9]{6}", r["Scrip Code"].strip())
            and re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", r["ISIN"].strip())
            and r["GSM Stage"].strip()
            for r in rows
        ):
            raise ValueError("Invalid GSM identity, stage or duplicate scrip code")
    meta = write_blob(dest, name, body)
    if fingerprint((dest / name).read_bytes()) != fingerprint(body):
        raise ValueError("BSE report readback mismatch")
    return dict(source_url=url, retrieved_at=now(), method="browser_download", validation=check, **meta)


def download_asm_lists(page: Any, dest: Path, target: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    files, errors = [], []
    for term in ("Short", "Long"):
        name = f"List_of_{term}_Term_ASM_Securities_{date.fromisoformat(target):%d%m%Y}.CSV"
        url = f"{ROOT}/downloads1/{name}"
        try:
            link = page.get_by_role("link", name=f"List of {term} Term ASM Securities", exact=True)
            if not link.is_visible():
                page.get_by_role("button", name=f"{term} Term ASM Framework", exact=True).click()
            link.wait_for(state="visible")
            if urljoin(page.url, link.get_attribute("href") or "") != url:
                errors.append({"url": url, "error": "Published ASM link does not match the requested list and session"})
                # A stale short-term list must not suppress a separate, dated long-term list.
                continue
            with page.expect_download(timeout=30000) as event:
                link.click()
            download = event.value
            if download.url != url or download.failure():
                raise ValueError("BSE ASM browser download failed or returned an unexpected source")
            path = download.path()
            if path is None or path.stat().st_size > MAX_BYTES:
                raise ValueError("Missing or oversized ASM file")
            body = path.read_bytes()
            check = inspect_download(body, name)
            meta = write_blob(dest, name, body)
            if fingerprint((dest / name).read_bytes())["sha256"] != meta["sha256"]:
                raise ValueError("ASM readback hash mismatch")
            files.append(dict(source_url=url, retrieved_at=now(), method="browser_download", validation=check, **meta))
        except Exception as exc:
            errors.append({"url": url, "error": str(exc).splitlines()[0]})
            break
    return files, errors


def download_files(context: Any, dest: Path, urls: list[str]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    files = []
    errors = []
    for i, url in enumerate(urls):
        try:
            r = context.request.get(url, timeout=30000, max_redirects=0)
            if r.status in [401, 403, 429]:
                raise PermissionError("Access denied " + str(r.status))
            if r.status != 200:
                raise ValueError("HTTP " + str(r.status))
            b = r.body()
            name = "%02d_" % i + re.sub(r"[^A-Za-z0-9_.-]", "_", unquote(urlparse(url).path.rsplit("/", 1)[-1]))
            check = inspect_download(b, name)
            meta = write_blob(dest, name, b)
            assert fingerprint((dest / name).read_bytes())["sha256"] == meta["sha256"]
            files.append(dict(source_url=url, retrieved_at=now(), http_status=r.status, validation=check, **meta))
        except PermissionError as e:
            errors.append({"url": url, "error": str(e)})
            break
        except Exception as e:
            errors.append({"url": url, "error": str(e)})
    return files, errors


def parse_source_date(value: Any) -> date:
    s = str(value).strip()
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).date()
    except ValueError:
        pass
    for fmt in ["%d/%m/%Y", "%d-%b-%Y", "%d %b %Y", "%d/%m/%y", "%d-%b-%y", "%Y%m%d", "%d%m%Y"]:
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            pass
    raise ValueError("Unrecognized source date: " + s)


def validate_delivery(rows: list[dict[str, Any]], target: str) -> None:
    require_rows(rows, ["DATE", "SCRIP CODE", "DELIVERY QTY", "DAY'S VOLUME", "DELV. PER."])
    seen: set[str] = set()
    for r in rows:
        if parse_source_date(r["DATE"]) != date.fromisoformat(target):
            raise ValueError("Delivery record date mismatch")
        code = r["SCRIP CODE"].strip()
        if code in seen or not re.fullmatch(r"\d{6}", code):
            raise ValueError("Invalid/duplicate delivery code")
        seen.add(code)
        qty = int(r["DELIVERY QTY"])
        volume = int(r["DAY'S VOLUME"])
        pct = Decimal(r["DELV. PER."])
        if qty < 0 or volume < 0 or qty > volume or not pct.is_finite() or not 0 <= pct <= 100:
            raise ValueError("Invalid delivery quantities/percentage")
        if volume and abs(Decimal(qty) * 100 / Decimal(volume) - pct) > Decimal("0.011"):
            raise ValueError("Delivery percentage arithmetic mismatch")
        if volume == 0 and (qty != 0 or pct != 0):
            raise ValueError("Nonzero delivery with zero volume")


def extract_reference_files(dest: Path, files: list[dict[str, Any]]) -> list[dict[str, Any]]:
    import xml.etree.ElementTree as ET

    result = []
    for f in files:
        if f["validation"]["format"] != "zip":
            continue
        with zipfile.ZipFile(dest / f["file"]) as z:
            for item in z.infolist():
                base = Path(item.filename).name
                if item.is_dir() or not base.lower().endswith((".csv", ".txt", ".docx")):
                    continue
                body = z.read(item)
                name = re.sub(r"[^A-Za-z0-9_.-]", "_", Path(f["file"]).stem + "_" + base)
                rec: dict[str, Any] = dict(archive=f["file"], member=item.filename, **write_blob(dest, name, body))
                if base.lower().endswith(".docx"):
                    with zipfile.ZipFile(io.BytesIO(body)) as doc:
                        root = ET.fromstring(doc.read("word/document.xml"))
                        ns = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}
                        textparts = [
                            "".join(t.text or "" for t in p.findall(".//w:t", ns))
                            for p in root.findall(".//w:p", ns)
                        ]
                        txt = "\n".join(textparts)
                        write_blob(dest, name + ".txt", txt.encode())
                        snippets = [
                            txt[max(0, m.start() - 200) : m.start() + 1100]
                            for m in re.finditer("REG_IND|REG1_IND|ESM|Trade.to.Trade|price band|circuit", txt, re.I)
                        ]
                        rec["documentation_excerpt"] = snippets[:14]
                        rec["documentation_text"] = txt[:35000]
                else:
                    txt, encoding = decode_reference(body)
                    rec["encoding"] = encoding
                    delim = "|" if txt.splitlines() and "|" in txt.splitlines()[0] else ","
                    records = list(csv.reader(io.StringIO(txt), delimiter=delim))
                    rec.update(line_count=len(records), delimiter=delim, first_rows=records[:3])
                result.append(rec)
    return result


SCRIP_URL = ROOT + "/downloads/Help/file/scrip.zip"


def regulatory_tables(body: bytes, target: str) -> list[tuple[str, list[str], list[dict[str, str]]]]:
    """Check all four report editions before exporting any. Index and settlement dates differ."""
    day = date.fromisoformat(target)
    required = {
        "BSE_EQ_SCRIP_": ("%d%m%Y", ["FinInstrmId", "ISIN"]),
        "REG1_IND": ("%d%m%y", ["ScripCode", "ESM", "GSM", "Status"]),
        "REG_IND": ("%d%m%y", ["ScripCode", "ESM", "GSM", "Status"]),
        "BannedSecurities_": ("%d%m%Y", ["Date", "ISIN", "Scrip Code"]),
    }
    tables = []
    with zipfile.ZipFile(io.BytesIO(body)) as archive:
        members = {}
        for entry in archive.infolist():
            if entry.is_dir():
                continue
            path = Path(entry.filename)
            key = path.name.casefold()
            if (path.is_absolute() or ".." in path.parts or "\\" in entry.filename
                    or key in members or not re.fullmatch(r"[A-Za-z0-9_.-]+", path.name)):
                raise ValueError("Ambiguous or unsafe SCRIP member")
            members[key] = entry
        for stem, (fmt, columns) in required.items():
            expected = stem + day.strftime(fmt) + ".csv"
            found = [k for k in members if k.startswith(stem.casefold()) and k.endswith(".csv")]
            if found != [expected.casefold()]:
                raise ValueError(f"Expected only {expected}, found {found[:3]}")
            raw = archive.read(members[found[0]])
            text, _ = decode_reference(raw)
            reader = csv.DictReader(io.StringIO(text, newline=""), strict=True)
            fields = reader.fieldnames or []
            names = [x.strip().casefold() for x in fields]
            if (not set(columns) <= set(fields) or "" in names or len(set(names)) != len(fields)):
                raise ValueError("Invalid regulatory header in " + expected)
            # A source edition is not permission for the next trading session.
            date_fields = [h for h in fields if re.sub("[^a-z]", "", h.casefold()) in
                           {"date", "reportdate", "effectivedate", "effectivedt", "effectivefrom"}]
            code = columns[0] if stem != "BannedSecurities_" else "Scrip Code"
            seen = set()
            rows = []
            for row in reader:
                if None in row or None in row.values():
                    raise ValueError("Incorrect row width in " + expected)
                identity = row[code].strip()
                if (not re.fullmatch(r"[0-9]{6}", identity) or identity in seen
                        or not all(row[h].strip() for h in columns)):
                    raise ValueError("Missing field or invalid/duplicate scrip in " + expected)
                seen.add(identity)
                for field in date_fields:
                    if parse_source_date(row[field]) != day:
                        raise ValueError(f"Inconsistent {field} in {expected}")
                rows.append(row)
            if not rows and stem != "BannedSecurities_":
                raise ValueError("Empty required regulatory table " + expected)
            tables.append((found[0], columns, rows))
    return tables


def collect_regulatory(page: Any, dest: Path, snap: dict[str, Any], target: str, result: dict[str, Any]) -> None:
    """One native browser transfer. Keep failed editions out of current exports and watermarks."""
    urls = [u for u in file_candidates(snap, [], "regulatory_files") if u == SCRIP_URL]
    result.update(status="PARTIAL", download_candidates=urls, downloads=[], download_errors=[],
                  archive_members=[], exports=[], record_dates_match=False, trading_access="Unknown",
                  coverage="Pending dated BSE SCRIP validation")
    if not urls:
        result["publication_gap"] = "No official SCRIP.ZIP link on the BSE members page"
        return
    try:
        receipt = download_dated_report(page, dest, SCRIP_URL, "regulatory_files", target)
        result["downloads"].append(receipt)
        members = receipt.get("validation", {}).get("members", [])
        observed = [Path(x["name"]).name.upper() for x in members
                    if Path(x["name"]).name.upper().startswith("BSE_EQ_SCRIP_")]
        if len(observed) == 1 and re.fullmatch(r"BSE_EQ_SCRIP_[0-9]{8}\.CSV", observed[0]):
            observed_day = datetime.strptime(observed[0], "BSE_EQ_SCRIP_%d%m%Y.CSV").date().isoformat()
            if observed_day < target:
                result.update(edition_state="PENDING_PUBLICATION", observed_edition=observed_day,
                              publication_gap="Earlier SCRIP edition. Retain the original receipt for the morning check.")
        tables = regulatory_tables((dest / receipt["file"]).read_bytes(), target)
        members = extract_reference_files(dest, [receipt])
        lookup = {Path(m["member"]).name.casefold(): m for m in members}
        exports = []
        for filename, columns, rows in tables:
            member = lookup[filename]
            member["report_date"] = target
            if not rows:
                result.setdefault("empty_members", []).append(
                    dict(member=member["member"], status="EMPTY_SCHEMA_VALID", rows=0))
                continue
            exports.append(export_rows(dest, Path(member["file"]).stem + "_records", rows, columns,
                                       SCRIP_URL, "Raw dated BSE reference records"))
        result.update(status="VALIDATED_DATED_RECORDS", record_dates_match=True, report_date=target,
                      archive_members=members, exports=exports,
                      coverage="Four dated SCRIP tables checked. Trading-session applicability unverified.")
    except Exception as exc:
        # Playwright's detailed request log can include cookies. Keep only the first line.
        message = str(exc).partition("\n")[0][:300] or type(exc).__name__
        result["download_errors"].append(dict(url=SCRIP_URL, error=message))
        result["coverage"] = "SCRIP unavailable or quarantined. No dated regulatory exports accepted."


def _var_groups(dest: Path, target: str, result: dict[str, Any]) -> None:
    """A dated grouping snapshot cannot establish applicable rates or trading clearance."""
    result.update(status="PARTIAL", exports=[], group_file_session=target,
                  coverage="Group files only. Effective dates and numerical VaR rates unverified.")
    files = {f["file"]: f for f in result["downloads"]}
    groups, codes = {}, set()
    try:
        if not files or result["download_errors"] or len(files) != len(result["downloads"]):
            raise ValueError("Missing, failed or ambiguous VaR downloads")
        for member in result["archive_members"]:
            match = re.fullmatch(r"gr([12])_(\d{8})\.csv", Path(member["member"]).name, re.I)
            if not match:
                continue
            group, stamp = match.groups()
            if group in groups or parse_source_date(stamp).isoformat() != target:
                raise ValueError("Duplicate group or unexpected file session")
            source = files[member["archive"]]
            if (not official(source["source_url"]) or source["http_status"] != 200
                    or fingerprint((dest / source["file"]).read_bytes())["sha256"] != source["sha256"]):
                raise ValueError("Unverified group source")
            payload = (dest / member["file"]).read_bytes()
            with zipfile.ZipFile(dest / source["file"]) as archive:
                if (archive.namelist().count(member["member"]) != 1 or archive.read(member["member"]) != payload
                        or fingerprint(payload)["sha256"] != member["sha256"]):
                    raise ValueError("Archive member mismatch")
            reader = csv.DictReader(io.StringIO(decode_reference(payload)[0]), strict=True)
            fields = reader.fieldnames or []
            if len(set(fields)) != len(fields):
                raise ValueError("Repeated group fields")
            [code] = [k for k in ("Scrip Code", "SCRIP_CODE") if k in fields]
            rows = require_rows(list(reader), [code, "ISIN"])
            for row in rows:
                value = row[code].strip()
                if (None in row or None in row.values() or not re.fullmatch(r"\d{6}", value)
                        or value in codes or not re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", row["ISIN"].strip())):
                    raise ValueError("Invalid or duplicate group listing")
                codes.add(value)
            groups[group] = (member, source, rows, code)
        if set(groups) != {"1", "2"}:
            raise ValueError("Both dated grouping files required for a complete snapshot")
    except (ValueError, TypeError, AttributeError, LookupError, OSError, csv.Error, zipfile.BadZipFile) as exc:
        result["group_hold"] = str(exc)
        return
    for member, source, rows, code in groups.values():
        export = export_rows(dest, Path(member["file"]).stem + "_records", rows, [code, "ISIN"],
                             source["source_url"], result["coverage"])
        export.update(archive_sha256=source["sha256"], member=member["member"], member_sha256=member["sha256"])
        result["exports"].append(export)
    result.update(status="VALIDATED_SNAPSHOT")


# An adjacent edition is never evidence of a requested year's holidays.
# Updating a bundled calendar requires reviewing its pin before rollover use.
_ROLLOVER_PINS = {
    2026: "10840be7ca32272dddfe70169f9b1238a7e801ac6372ec9793ff83b13b6252e5",
    2027: "eeb65d9e66278128897b4e401a1e4a63a4d38a48a07c136660f5e929d1316255",
}


def _calendar_rollover(target, rows, caption, source, result, observed, directory=None):
    """Allow a reviewed December rollover only for Bhavcopy candidate selection."""
    day = date.fromisoformat(target)
    start = datetime.fromisoformat(result["started_at"])
    stop = datetime.fromisoformat(observed)
    year = day.year + 1
    if (day.month != 12 or start.utcoffset() is None or stop.utcoffset() is None or start > stop
            or start.astimezone(IST).date() != day or stop.astimezone(IST).date() != day
            or result.get("requested_report_date") != target
            or result.get("page_http_status") != 200 or result.get("access_errors") != []
            or source != result.get("source_url") or source != ROOT + SOURCES["calendar"][0]
            or not caption.startswith(f"Trading Holidays for {year} - Equity Segment,")):
        raise ValueError("Unverified equity calendar rollover")
    base = directory or Path(__file__).resolve().parents[1] / "calendars"
    verified = {}
    for y in (day.year, year):
        path = base / f"nse_bse_{y}.json"
        data = path.read_bytes()
        pin = hashlib.sha256(data).hexdigest()
        if pin != _ROLLOVER_PINS.get(y):
            raise ValueError("Unreviewed equity calendar version")
        saved = json.loads(data)
        if (saved["year"] != y or not official(saved["source"])
                or date.fromisoformat(saved["reviewed_at"]) >= day
                or saved.get("official") is False or saved.get("status") == "provisional"):
            raise ValueError("Unavailable equity calendar as of requested day")
        verified[str(y)] = dict(file=path.name, sha256=pin, source=saved["source"],
                                nse_sources=saved["nse_sources"], reviewed_at=saved["reviewed_at"])
        if y == day.year:
            prior = saved
    if (saved.get("official") is not True or saved.get("segment") != "Equity"
            or date.fromisoformat(saved["published_at"]) > day
            or [r["date"] for r in rows] != saved["holidays"]):
        raise ValueError("Live equity dates disagree with reviewed next-year edition")
    return dict(requested_date=target, observed_at=observed, observed_year=year,
                live_source=source, live_caption=caption, editions=verified,
                published_at=saved["published_at"], circulars=saved["circulars"],
                requested_holidays=prior["holidays"], special_sessions=prior.get("special_sessions", []),
                pending_special_sessions=list(prior.get("pending_special_sessions", {})),
                scope="Reviewed requested-year dates only. Final dated Bhavcopy still required.")


def adapt(
    context: Any,
    page: Any,
    key: str,
    target: str,
    dest: Path,
    responses: list[dict[str, Any]],
    result: dict[str, Any],
) -> None:
    result["exports"] = []
    if key == "announcements":
        announcement_pages(page, target, dest, responses, result)
        return
    if key == "pledges":
        pledge_csv(page, target, dest, result)
        return
    if key == "security_master":
        page.locator("#ddlsegment").select_option("Equity")
        page.locator("#ddlstatus").select_option(label="Active")
        submit(page)
    if key in ["delivery", "high_low"]:
        if page.locator("#Period").count():
            page.locator("#Period").select_option("D")
            settled(page)
        result["date_controls_filled"] = fill_dates(page, target)
        try:
            submit(page)
        except ValueError:
            result["form_note"] = "No visible report Submit; preserve page controls and downloads"
    if key == "bulk_block":
        select_deals(page, target, result)

    snap = snapshot_page(page)
    (dest / "page_snapshot_after.json").write_text(json.dumps(snap, indent=2))
    relevant = [
        r
        for r in responses
        if not any(t in r["url"] for t in ["appConfig", "Mkt_GetTicker", "GetSensexDatanew", "GetINDUSTRYWATCHLIST"])
    ]
    result["observed_data_responses"] = [{"url": r["url"], "arrays": r.get("arrays", [])} for r in relevant]

    contracts = {
        "security_master": (
            "ListofScripData_new/w",
            ["SCRIP_CD", "ISIN_NUMBER", "Status", "Segment"],
            "Active Equity T+1 securities returned by official all-group endpoint; other statuses and segments excluded",
        ),
        "shareholding": (
            "Corp_Shareholding_ng",
            ["FLD_ScripCode", "EndDate"],
            "All industries; last one year of filing metadata requested; underlying ownership tables are linked, not parsed",
        ),
        "corporate_actions": (
            "DefaultData/w",
            ["scrip_code", "Ex_date", "Purpose"],
            "All equity actions for requested 370-day history plus 30-day forward Ex Date window; raw actions, not adjustment factors",
        ),
        "breadth": ("tradinghighlight/w", ["DTTM", "Gainer", "Loser"], "Source date-window market breadth"),
        "market_quotes": (
            "GetMktData/w",
            ["scrip_cd", "FileDTTM", "trd_vol"],
            "AllMkt endpoint snapshot; not order-book depth or same-time intraday history",
        ),
    }

    if key in contracts:
        term, keys, scope = contracts[key]
        try:
            r, obj = matched(responses, dest, term)
        except ValueError:
            known = {
                "security_master": "https://api.bseindia.com/BseIndiaAPI/api/ListofScripData_new/w?Group=&Scripcode=&segment=Equity&status=Active&scripName="
            }
            if key not in known or result.get("access_errors"):
                raise
            obj, m = browser_json(page, known[key], dest, "explicit_" + key)
            result["requests"] = [m]
            r = {"url": m["url"]}
        rows = obj.get("Table") if isinstance(obj, dict) else obj
        if key == "shareholding":
            obj, m = browser_json(page, query_url(r["url"], flag="6"), dest, "shareholding_one_year")
            result["requests"] = [m]
            rows = obj.get("Table")
            r = {"url": m["url"]}
        if key == "corporate_actions":
            start = date.fromisoformat(target) - timedelta(days=370)
            end = date.fromisoformat(target) + timedelta(days=30)
            obj, m = browser_json(
                page,
                query_url(r["url"], Fdate=start.strftime("%Y%m%d"), TDate=end.strftime("%Y%m%d"), strSearch="S"),
                dest,
                "corporate_actions_window",
            )
            result["requests"] = [m]
            rows = obj.get("Table") if isinstance(obj, dict) else obj
            r = {"url": m["url"]}
            result["requested_action_window"] = {"from": start.isoformat(), "to": end.isoformat(), "field": "Ex Date"}
        if key == "breadth":
            d = target.replace("-", "")
            obj, m = browser_json(page, query_url(r["url"], fromdate=d, todate=d), dest, "dated_breadth")
            result["requests"] = [m]
            rows = obj.get("Table")
            scope = "Requested single-date breadth; source DTTM retained"
        result["exports"] = [export_rows(dest, key, rows, keys, m["url"] if key == "breadth" else r["url"], scope)]
        if key == "breadth" and not all(str(x["DTTM"]).startswith(target) for x in rows):
            raise ValueError("Breadth date mismatch")
        result.update(status="VALIDATED_SNAPSHOT", coverage=scope, point_in_time_reconstruction=False)
        if key == "shareholding":
            from titan.ingest.bse_details import fetch_details
            from titan.ingest.ownership_selection import plan

            items = plan(rows, datetime.fromisoformat(now()))
            result["issuer_population"] = len({x["scrip_code"] for x in items})
            result["interpretation"] = "Period eligibility needs issuer, revision and body checks."
            result["_detail_capture_active"] = True
            try:
                details, errors = fetch_details(page, items, dest, "ownership", target)
            finally:
                result.pop("_detail_capture_active", None)
            result["detail_population"] = len(items)
            result["detail_validated"] = len(details)
            result["detail_errors"] = errors
            if details:
                result["exports"].append(
                    export_rows(
                        dest,
                        "latest_original_ownership",
                        details,
                        ["scrip_code", "url", "quarter", "tables"],
                        r["url"],
                        "Latest disclosures and period candidates, including unresolved ties. No current position inferred.",
                    )
                )
            result.update(
                status="VALIDATED_SNAPSHOT" if len(details) == len(items) and not errors else "PARTIAL",
                coverage="Latest publication and reporting-period candidates from the one-year index. Capture only.",
            )
        if key == "corporate_actions":
            dates = [datetime.strptime(str(x["exdate"]), "%Y%m%d").date() for x in rows]
            ok = all(start <= d <= end for d in dates)
            result.update(
                status="VALIDATED_DATED_RECORDS" if ok else "PARTIAL",
                window_dates_match=ok,
                observed_ex_date_min=min(dates).isoformat(),
                observed_ex_date_max=max(dates).isoformat(),
            )
        if key == "breadth":
            result["status"] = "VALIDATED_DATED_RECORDS"
    elif key == "bulk_block":
        result["deal_types"] = []
        for value, label in [("1", "bulk"), ("2", "block")]:
            try:
                r, rows = _dated_deals(responses, dest, target, value, result["requested_controls"][value])
                if not rows:
                    result["deal_types"].append(
                        {
                            "type": label,
                            "status": "EMPTY_RESPONSE",
                            "rows": 0,
                            "source_url": r["url"],
                            "evidence": r["file"],
                            "meaning": "Official dated endpoint returned no rows; not proof of no institutional activity",
                        }
                    )
                    continue
                require_rows(rows, ["DEAL_DATE", "SCRIP_CODE", "QUANTITY", "PRICE"])
                parsed = [parse_source_date(x["DEAL_DATE"]) for x in rows]
                if any(x != date.fromisoformat(target) for x in parsed):
                    raise ValueError("Deal record date mismatch")
                result["exports"].append(
                    export_rows(
                        dest,
                        label + "_deals",
                        rows,
                        ["DEAL_DATE", "SCRIP_CODE", "QUANTITY", "PRICE"],
                        r["url"],
                        "Official dated " + label + " deal records",
                    )
                )
                result["deal_types"].append(
                    {"type": label, "status": "VALIDATED_DATED_RECORDS", "rows": len(rows), "source_url": r["url"]}
                )
            except Exception as e:
                result["deal_types"].append({"type": label, "status": "FAILED", "error": str(e)})
        result.update(
            status="VALIDATED_DATED_RECORDS"
            if all(x["status"] in ["VALIDATED_DATED_RECORDS", "EMPTY_RESPONSE"] for x in result["deal_types"])
            else "PARTIAL",
            coverage="Both deal types requested separately for exact date",
        )
    elif key == "high_low":
        r, obj = matched(responses, dest, "MktHighLowDataNew/w")
        for table, label, field in [("Table", "high", "Cur52wkHigh"), ("Table1", "low", "Cur52wkLow")]:
            rows = require_rows(obj.get(table), ["SCRIP_CD", field, "dt_tm"])
            result["exports"].append(
                export_rows(
                    dest,
                    "52_week_" + label,
                    rows,
                    ["SCRIP_CD", field, "dt_tm"],
                    r["url"],
                    "All returned current 52-week " + label + " events",
                )
            )
        result.update(
            status="VALIDATED_SNAPSHOT",
            coverage="Both high and low arrays, all returned groups; may include non-ordinary instruments",
        )
    elif key == "regulatory_files":
        collect_regulatory(page, dest, snap, target, result)
    elif key in ["asm", "gsm", "var_margin", "delivery"]:
        if key == "asm":
            files, errors = download_asm_lists(page, dest, target)
            urls = [item["source_url"] for item in files] + [item["url"] for item in errors]
        elif key in ("delivery", "gsm"):
            urls = dated_bse_links(key, target, snap, relevant, dest, result)
            files, errors = [], []
            if urls:
                try:
                    files.append(download_dated_report(page, dest, urls[0], key, target))
                except Exception as exc:
                    errors.append({"url": urls[0], "error": str(exc).partition("\n")[0] or type(exc).__name__})
        else:
            objects = [
                safe_json_bytes((dest / r["file"]).read_bytes())
                for r in relevant
                if r.get("file", "").endswith(".json")
            ]
            urls = file_candidates(snap, objects, key)
            files, errors = download_files(context, dest, urls)
        result["download_candidates"] = urls
        result.update(downloads=files, download_errors=errors)
        result.update(
            status="DOWNLOADED_UNVALIDATED" if files else "NO_DOWNLOAD_FOUND",
            coverage="File integrity checked; effective dates and security restriction semantics require validation",
        )
        if key in ["asm", "gsm"]:
            token = date.fromisoformat(target).strftime("%d%m%Y")
            valid = len(files) == (2 if key == "asm" else 1) and not errors
            for f in files:
                rows = list(csv.DictReader(io.StringIO((dest / f["file"]).read_text(encoding="utf-8-sig"))))
                valid = (
                    valid
                    and token in f["file"]
                    and bool(rows)
                    and all(re.fullmatch(r"\d{6}", r.get("Scrip Code", "").strip()) and r.get("ISIN", "").strip() for r in rows)
                )
                result["exports"].append(
                    export_rows(
                        dest,
                        Path(f["file"]).stem + "_records",
                        rows,
                        ["Scrip Code", "ISIN"],
                        f["source_url"],
                        "Official dated surveillance list; stage definitions retained",
                    )
                )
            result.update(status="VALIDATED_DATED_RECORDS" if valid else "PARTIAL", record_dates_match=valid)
        if key in ["var_margin", "delivery"]:
            result["archive_members"] = extract_reference_files(dest, files)
            if key == "delivery":
                for member in result["archive_members"]:
                    if not re.fullmatch(r"SCBSEALL\d{4}\.TXT", Path(member["member"]).name, re.I):
                        continue
                    text, _enc = decode_reference((dest / member["file"]).read_bytes())
                    rows = list(csv.DictReader(io.StringIO(text), delimiter="|"))
                    validate_delivery(rows, target)
                    result["exports"].append(
                        export_rows(
                            dest,
                            "delivery",
                            rows,
                            ["DATE", "SCRIP CODE", "DELIVERY QTY", "DAY'S VOLUME", "DELV. PER."],
                            files[0]["source_url"],
                            "Exact-date BSE delivery report",
                        )
                    )
                result.update(status="VALIDATED_DATED_RECORDS" if result["exports"] else "PARTIAL")
            if key == "var_margin":
                _var_groups(dest, target, result)
    elif key == "calendar":
        tables = page.locator("table").evaluate_all(
            """ts=>ts.map(t=>({caption:t.caption?.innerText||'',rows:[...t.rows].map(r=>[...r.cells].map(c=>c.innerText))}))"""
        )
        table_receipt = write_blob(dest, "holiday_tables.json", json.dumps(
            {"text": snap["text"], "tables": tables}, ensure_ascii=False, indent=2).encode())
        chosen = [t for t in tables if "Equity Segment" in t["caption"] and "Currency" not in t["caption"]]
        if len(chosen) != 1:
            raise ValueError("Cannot uniquely identify equity holiday table by caption")
        t = chosen[0]
        rows = []
        for position, row in enumerate(t["rows"][1:], 1):
            if len(row) != 4 or not row[1].strip() or row[0].strip().rstrip(".") != str(position):
                raise ValueError("Holiday row shape changed")
            d = datetime.strptime(row[2], "%d-%b-%y").date()
            if d.strftime("%A") != row[3] or (rows and d.isoformat() <= rows[-1]["date"]):
                raise ValueError("Holiday year/weekday mismatch")
            rows.append({"date": d.isoformat(), "holiday": row[1], "weekday": row[3], "segment": "Equity and Equity Derivatives"})
        years = {date.fromisoformat(r["date"]).year for r in rows}
        caption_years = {int(y) for y in re.findall(r"\b20[0-9]{2}\b", t["caption"])}
        if len(years) != 1 or (caption_years and years != caption_years):
            raise ValueError("Missing, mixed or contradictory calendar years")
        if years != {date.fromisoformat(target).year}:
            receipt = _calendar_rollover(target, rows, t["caption"], page.url, result, now())
            result["calendar_rollover"] = dict(receipt, live_table=table_receipt)
        result["exports"] = [export_rows(dest, "equity_holidays", rows, ["date", "holiday", "weekday"], page.url, t["caption"])]
        result["special_session_notices"] = [
            line for line in snap["text"].splitlines() if "Muhurat" in line or "separate circular" in line
        ]
        if "calendar_rollover" in result:
            # A valid adjacent edition must never advance the requested year's watermark.
            result.update(status="NEXT_YEAR_TABLE_ONLY", coverage=result["calendar_rollover"]["scope"])
        else:
            result.update(status="VALIDATED_DATED_RECORDS", coverage="Annual equity holiday table")
    elif key == "price_bands":
        from titan.ingest.bse_details import fetch_details

        master_url = "https://api.bseindia.com/BseIndiaAPI/api/ListofScripData_new/w?Group=&Scripcode=&segment=Equity&status=Active&scripName="
        master, meta = browser_json(page, master_url, dest, "price_band_universe")
        result["requests"] = [meta]
        population = master.get("Table") if isinstance(master, dict) else master
        require_rows(population, ["SCRIP_CD", "ISIN_NUMBER", "Status", "Segment"])
        codes = sorted({str(x["SCRIP_CD"]) for x in population})
        if any(not re.fullmatch(r"\d{6}", x) for x in codes):
            raise ValueError("Invalid active-universe code")
        items = [{"scrip_code": x, "url": "https://api.bseindia.com/BseIndiaAPI/api/PriceBand/w?scripcode=" + x} for x in codes]
        result["_detail_capture_active"] = True
        try:
            details, errors = fetch_details(page, items, dest, "bands", target)
        finally:
            result.pop("_detail_capture_active", None)
        result.update(
            universe_rows=len(population),
            unique_codes=len(codes),
            validated_codes=len(details),
            detail_errors=errors,
            status="VALIDATED_SNAPSHOT" if len(details) == len(codes) and not errors else "PARTIAL",
            coverage="All active Equity T+1 codes returned by official master; returned price-band dates retained separately.",
        )
        if details:
            result["exports"] = [
                export_rows(
                    dest,
                    "price_band_universe_snapshot",
                    details,
                    ["scrip_code", "UpperT", "LowerT", "PBdate", "date_relation"],
                    master_url,
                    result["coverage"],
                )
            ]
    elif key == "preopen":
        minutes = datetime.now(IST).hour * 60 + datetime.now(IST).minute
        result.update(
            status="NOT_APPLICABLE" if not 540 <= minutes <= 555 else "SOURCE_ONLY",
            coverage="Information page only; no live auction feed configured.",
            future_trigger="Trading day 09:00-09:15 Asia/Kolkata",
        )
    else:
        result.update(
            status="CAPTURED_UNVALIDATED" if relevant else "SOURCE_ONLY",
            coverage="Adapter still requires endpoint-specific schema, date and coverage validation",
        )
    result["diagnostic_links"] = [
        x for x in snap["links"] if re.search(r"\.(zip|csv|xlsx?|pdf)(?:\?|$)", x["url"], re.I)
    ]


def collect_one(context: Any, key: str, target: str, out: Path, from_date: str | None = None) -> dict[str, Any]:
    path, label = SOURCES[key]
    dest = out / key
    dest.mkdir(parents=True, exist_ok=True)
    responses: list[dict[str, Any]] = []
    blocks: list[dict[str, Any]] = []
    result: dict[str, Any] = {
        "dataset": key,
        "description": label,
        "requested_report_date": target,
        "started_at": now(),
        "source_url": ROOT + path,
        "response_clock": "RESPONSE_AND_BODY_V1",
        "status": "STARTED",
        "coverage": "UNVERIFIED",
    }
    if from_date:
        result["requested_from_date"] = from_date
    page = context.new_page()
    page.set_default_timeout(20_000)

    def receive(r: Any) -> None:
        if not official(r.url) or result.get("_detail_capture_active"):
            return
        if r.status in [401, 403, 429]:
            blocks.append({"url": r.url, "status": r.status})
        ct = r.headers.get("content-type", "").lower()
        if (r.status >= 400 and r.request.resource_type in ("fetch", "xhr")) or (
            "json" in ct or "xml" in ct or "csv" in ct
        ):
            rec: dict[str, Any] = {
                "url": r.url,
                "method": r.request.method,
                "http_status": r.status,
                "content_type": ct,
                "response_observed_at": now(),
            }
            try:
                body = r.body()
                # The response callback can fire before the payload is available.
                # A failed read has an observation only, never a retrieval time.
                rec["retrieved_at"] = now()
                if r.request.method == "POST" and not body and r.status in (200, 202):
                    return
                ext = "json" if "json" in ct else "xml" if "xml" in ct else "csv"
                rec["body_prefix"] = body.decode("utf-8", errors="replace")[:200]
                rec.update(write_blob(dest, f"response_{len(responses):03}.{ext}", body))
                if ext == "json":
                    obj = safe_json_bytes(body)
                    rec["arrays"] = [
                        {"path": p, "rows": len(rows), "keys": sorted(set().union(*(x.keys() for x in rows)))[:100]}
                        for p, rows in row_arrays(obj)
                    ]
            except Exception as e:
                rec["capture_error"] = str(e)
            responses.append(rec)

    page.on("response", receive)
    page.on(
        "requestfailed",
        lambda req: result.setdefault("network_failures", []).append(
            {"url": req.url, "failure": req.failure, "at": now()}
        )
        if official(req.url)
        else None,
    )

    try:
        if key == "pledges":
            try:
                pledge_with_reloads(page, target, dest, result)
            except PermissionError:
                raise
            except Exception as csv_err:
                result["csv_fallback_reason"] = f"{type(csv_err).__name__}: {csv_err}"
                with timed(result, "pledge_json_fallback"):
                    pledge_json_fallback(page, dest, responses, result)
            return result

        with timed(result, "initial_page_load", dataset=key):
            main_resp = page.goto(ROOT + path, wait_until="domcontentloaded", timeout=40_000)
        page.wait_for_timeout(1500)
        text = page.locator("body").inner_text(timeout=10_000)
        if (main_resp and main_resp.status in [401, 403, 429]) or page_blocked(text):
            result.update(status="ACCESS_BLOCKED", error="Official page denied access; no retry/bypass")
            return result
        try:
            page.wait_for_load_state("networkidle", timeout=12_000)
        except Exception:
            pass
        snapshot = snapshot_page(page)
        (dest / "page_snapshot.json").write_text(json.dumps(snapshot, indent=2))
        result["page_title"] = snapshot["title"]
        result["page_http_status"] = main_resp.status if main_resp else None
        result["observed_controls"] = len(snapshot["inputs"])
        result["observed_tables"] = len(snapshot["tables"])
        result["access_errors"] = blocks
        if blocks:
            raise PermissionError("An official endpoint denied access: " + str(blocks))
        adapt(context, page, key, target, dest, responses, result)
    except Exception as e:
        result.update(status="FAILED", error=f"{type(e).__name__}: {e}")
    finally:
        result.update(finished_at=now(), responses=responses, access_errors=blocks)
        (dest / "manifest.json").write_text(json.dumps(result, indent=2))
        page.close()
    return result


EOD_DATASETS = {"delivery", "bulk_block", "breadth", "asm", "gsm", "regulatory_files", "price_bands", "var_margin"}


def _fallback_previous_session(ref: date, holidays: set[date], special: set[date]) -> date:
    d = ref
    while d not in special and (d.weekday() >= 5 or d in holidays):
        d -= timedelta(days=1)
    return d


def dataset_dates(
    clock: datetime, explicit: str | None = None, calendar_dir: Path | None = None
) -> dict[str, Any]:
    if clock.tzinfo is None:
        raise ValueError("Aware clock required")
    clock = clock.astimezone(IST)

    # Prefer official JSON calendars if present; fall back cleanly to 2026 verified holiday set
    cal_dir = calendar_dir or (Path(__file__).resolve().parents[1] / "calendars")
    holidays: set[date] = set()
    special: set[date] = set()
    years: set[int] = set()
    evidence: list[dict[str, Any]] = []

    if cal_dir.exists() and list(cal_dir.glob("*.json")):
        for f in sorted(cal_dir.glob("*.json")):
            c = json.loads(f.read_text())
            if not official(c["source"]):
                raise ValueError("Non-official calendar provenance")
            year = int(c["year"])
            days = {date.fromisoformat(x) for x in c["holidays"]}
            if not days or any(d.year != year for d in days):
                raise ValueError("Invalid calendar coverage")
            years.add(year)
            holidays.update(days)
            special.update(date.fromisoformat(x) for x in c.get("special_sessions", []))
            evidence.append(dict(file=f.name, source=c["source"], sha256=fingerprint(f.read_bytes())["sha256"]))
    else:
        from titan.ingest.nse_reports import HOLIDAYS as NSE_HOLIDAYS, SPECIAL as NSE_SPECIAL

        years.add(2026)
        holidays = {date.fromisoformat(d) for d in NSE_HOLIDAYS}
        special = {date.fromisoformat(d) for d in NSE_SPECIAL}
        evidence.append(dict(file="nse_reports_2026_calendar", source="NSE_2026_SNAPSHOT"))

    if clock.year not in years:
        raise RuntimeError("Calendar unavailable for " + str(clock.year))
    event_day = date.fromisoformat(explicit) if explicit else clock.date()
    if event_day > clock.date():
        raise ValueError("Future report date")

    try:
        from titan.ingest.bse_bhavcopy import targets

        if explicit:
            if event_day.year not in years:
                raise RuntimeError("Calendar unavailable for " + str(event_day.year))
            if event_day not in special and (event_day.weekday() >= 5 or event_day in holidays):
                raise ValueError("Explicit report date is not an eligible BSE session")
            eod = event_day
        else:
            eod = targets(clock, holidays=holidays, calendar_years=years, special_sessions=special)[0]
        overlap = (
            event_day
            if explicit
            else targets(
                clock.replace(hour=0, minute=0, second=0, microsecond=0),
                holidays=holidays,
                calendar_years=years,
                special_sessions=special,
            )[0]
        )
    except ImportError:
        if explicit:
            if event_day not in special and (event_day.weekday() >= 5 or event_day in holidays):
                raise ValueError("Explicit report date is not an eligible BSE session")
            eod = event_day
        else:
            base_day = clock.date() if clock.hour >= 19 else (clock.date() - timedelta(days=1))
            eod = _fallback_previous_session(base_day, holidays, special)
        overlap = event_day if explicit else _fallback_previous_session(clock.date() - timedelta(days=1), holidays, special)

    first_year = event_day.year
    while first_year - 1 in years:
        first_year -= 1
    return {
        "calendar_from_date": date(first_year, 1, 1).isoformat(),
        "event_date": event_day.isoformat(),
        "announcement_from_date": overlap.isoformat(),
        "eod_date": eod.isoformat(),
        "calendar_evidence": evidence,
        "policy": "Before 19:00 previous eligible session; after 19:00 latest eligible session; disclosures overlap previous eligible session through execution date",
    }


def record_bse_results_to_sop(
    results: list[dict[str, Any]],
    *,
    finished_ist: str,
    watermark_ledger: WatermarkLedger | None = None,
    coverage_builder: NineRouteCoverageBuilder | None = None,
    date_plan: dict[str, Any] | None = None,
    closure_disclosures: bool = False,
) -> None:
    """SOP-03 & SOP-04: Record per-dataset fail-closed watermarks and route statuses."""
    route_states: dict[int, list[tuple[str, bool]]] = {}

    for rec in results:
        ds = rec["dataset"]
        ok = rec.get("status") in VALIDATED_STATUSES
        feed_key = BSE_DATASET_TO_FEED.get(ds, f"BSE_{ds.upper()}")

        covered_through = finished_ist
        advance = ok and not (date_plan and date_plan["historical_replay"])
        if date_plan and (closure_disclosures or ds == "announcements"):
            first_receipt = next((
                receipt["retrieved_at"] for receipt in rec.get("requests", [])
                if receipt.get("http_status") == 200 and receipt.get("retrieved_at")
            ), None)
            # Conservative live coverage stops at attempt start, ahead of pagination.
            covered_through = rec.get("started_at")
            advance = bool(advance and first_receipt and covered_through
                           and covered_through[:10] == date_plan["event_date"])
            if ds == "announcements" and date_plan.get("announcement_window_truncated"):
                advance = False
        if watermark_ledger:
            status = RouteStatus.DONE if ok else RouteStatus.UNAVAILABLE
            if ok and not advance:
                status = RouteStatus.PARTIAL
            watermark_ledger.record_attempt(
                feed_key,
                status=status,
                new_covered_through_ist=covered_through if status == RouteStatus.DONE else None,
                overlap_minutes=30,
                attempted_at_ist=finished_ist,
            )

        route_id = BSE_DATASET_TO_ROUTE.get(ds)
        if route_id is not None and closure_disclosures and date_plan:
            if coverage_builder:
                event_day = date_plan["event_date"]
                if ds == "announcements":
                    window = f"{date_plan['announcement_from_date']} through {event_day}"
                    scope = "BSE official corporate-announcement metadata across all categories"
                else:
                    window = f"Corporate-action snapshot requested on {event_day}"
                    scope = "BSE official corporate-action records by ex-date"
                timing = f"first response received {first_receipt}" if first_receipt else "source receipt time unavailable"
                if date_plan["historical_replay"]:
                    timing = "retrospective collection, " + timing
                coverage_builder.record_route(
                    route_id, status=RouteStatus.PARTIAL if ok else RouteStatus.UNAVAILABLE,
                    source=f"BSE {ds}: {rec.get('status', 'FAILED')}",
                    window=f"{window}; {timing}", scope=scope,
                )
        elif route_id is not None:
            route_states.setdefault(route_id, []).append((ds, ok))

    if coverage_builder:
        for route_id, items in route_states.items():
            if all(ok for _, ok in items):
                r_status = RouteStatus.PARTIAL if route_id == 8 else RouteStatus.DONE
            elif any(ok for _, ok in items):
                r_status = RouteStatus.PARTIAL
            else:
                r_status = RouteStatus.UNAVAILABLE
            summary = ", ".join(f"{ds}={'OK' if ok else 'FAIL'}" for ds, ok in items)
            suffix = "; domestic breadth only, global cues pending" if route_id == 8 else ""
            coverage_builder.record_route(route_id, status=r_status, source=f"BSE ({summary}{suffix})")


def run_bse_data_ingest(
    *,
    datasets: list[str] | str = "all",
    explicit_date: str | None = None,
    now_ist: datetime | None = None,
    output_dir: Path = Path("data_local/staging/bse_data"),
    watermark_ledger: WatermarkLedger | None = None,
    coverage_builder: NineRouteCoverageBuilder | None = None,
    allow_nonempty: bool = True,
    closure_disclosures: bool = False,
    late_reference: bool = False,
) -> dict[str, Any]:
    """Programmatic SOP V3.0 entrypoint for BSE multi-source acquisition."""
    clock = (now_ist or datetime.now(IST)).astimezone(IST)
    output_dir.mkdir(parents=True, exist_ok=True)
    if not allow_nonempty and any(output_dir.iterdir()):
        raise ValueError("Output must be empty; never reuse stale outputs")

    names = list(SOURCES) if datasets == "all" else (datasets.split(",") if isinstance(datasets, str) else list(datasets))
    if not set(names) <= set(SOURCES):
        raise ValueError(f"Unknown BSE dataset(s): {set(names) - set(SOURCES)}")

    if closure_disclosures:
        event_day = date.fromisoformat(explicit_date) if explicit_date else clock.date()
        if event_day > clock.date():
            raise ValueError("Future report date")
        historical = event_day < clock.date()
        permitted = {"announcements"} if historical else {"announcements", "corporate_actions"}
        if not names or not set(names) <= permitted:
            raise ValueError("Only dated disclosures are permitted in a closed-session collection")
        # Give the automatic calendar policy the requested closure day as its anchor.
        anchor = datetime.combine(event_day, clock.timetz())
        date_plan = dataset_dates(anchor.replace(hour=23, minute=59, second=0, microsecond=0))
        if date_plan["eod_date"] == event_day.isoformat():
            raise ValueError("Expected a non-trading disclosure date")
    else:
        date_plan = dataset_dates(clock, explicit_date)
    target = date_plan["event_date"]
    date_plan["historical_replay"] = target < clock.date().isoformat()
    if watermark_ledger and "announcements" in names:
        anchor = datetime.combine(date.fromisoformat(target), clock.timetz())
        since = watermark_ledger.get_resume_window_start(
            BSE_DATASET_TO_FEED["announcements"], reference_now_ist=anchor,
        ).astimezone(IST).date().isoformat()
        if not explicit_date or closure_disclosures:
            requested = min(date_plan["announcement_from_date"], since)
            date_plan["announcement_from_date"] = max(requested, date_plan["calendar_from_date"])
        # Preserve explicitly requested trading-day windows, without claiming omitted dates.
        date_plan["announcement_window_truncated"] = since < date_plan["announcement_from_date"]

    names = [n for n in names if n not in ["price_bands", "shareholding"]] + [
        n for n in ["price_bands", "shareholding"] if n in names
    ]

    os.environ["BSE_RUN_DEADLINE_MONOTONIC"] = str(time.monotonic() + 2700)
    started = now()
    results: list[dict[str, Any]] = []
    bootstrap: dict[str, Any] = {}

    from playwright.sync_api import sync_playwright

    headless_mode = os.getenv("PLAYWRIGHT_HEADLESS", "false").lower() == "true"
    with sync_playwright() as pw:
        browser = pw.chromium.launch(
            headless=headless_mode,
            args=["--disable-blink-features=AutomationControlled", "--no-sandbox", "--disable-dev-shm-usage"],
        )
        try:
            context = browser.new_context(accept_downloads=True)
            with timed(bootstrap, "context_warm_up"):
                home = context.new_page()
                r = home.goto("https://bseindia.com", wait_until="domcontentloaded", timeout=40_000)
                body = home.locator("body").inner_text()
            if (r and r.status in [401, 403, 429]) or page_blocked(body):
                results = [
                    {
                        "dataset": n,
                        "status": "ACCESS_BLOCKED",
                        "error": "BSE home denied access; no source retries",
                        "requested_report_date": target,
                    }
                    for n in names
                ]
            else:
                home.close()
                for n in names:
                    dataset_target = date_plan["eod_date"] if n in EOD_DATASETS else target
                    x = collect_one(
                        context,
                        n,
                        dataset_target,
                        output_dir,
                        from_date=date_plan["announcement_from_date"] if n == "announcements" else None,
                    )
                    x["execution_calendar_date"] = clock.date().isoformat()
                    x["date_policy"] = date_plan["policy"]
                    if n == "announcements" and date_plan.get("announcement_window_truncated"):
                        x["announcement_window_truncated"] = True
                    results.append(x)
                if late_reference and not closure_disclosures:
                    from titan.ingest.late_bse import recover
                    date_plan["late_reference"] = recover(
                        context, output_dir, clock, explicit_date, results, collect_one)
        except Exception as e:
            seen = {x["dataset"] for x in results}
            results += [{"dataset": n, "status": "FAILED", "error": str(e)} for n in names if n not in seen]
        finally:
            browser.close()

    finished_ist = now()
    record_bse_results_to_sop(
        results,
        finished_ist=finished_ist,
        watermark_ledger=watermark_ledger,
        coverage_builder=coverage_builder,
        date_plan=date_plan, closure_disclosures=closure_disclosures,
    )

    complete = results and all(x["status"] in VALIDATED_STATUSES for x in results)
    status = "COMPLETE" if complete and not date_plan.get("announcement_window_truncated") else "PARTIAL"
    manifest = {
        "schema_version": 2,
        "date_plan": date_plan,
        "started_at": started,
        "finished_at": finished_ist,
        "requested_report_date": target,
        "status": status,
        "datasets": results,
    }
    (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--date")
    p.add_argument("--datasets", default="all")
    p.add_argument("--output", type=Path, default=Path("bse_data_output"))
    args = p.parse_args()
    manifest = run_bse_data_ingest(
        datasets=args.datasets,
        explicit_date=args.date,
        output_dir=args.output,
        allow_nonempty=False,
    )
    return 0 if manifest["status"] == "COMPLETE" else 2


if __name__ == "__main__":
    sys.exit(main())
