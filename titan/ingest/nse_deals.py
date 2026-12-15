"""Exact-date NSE bulk and block deals acquisition (SOP-03, SOP-04).

Uses NSE published historicalOR CSV export via browser fetch with optional curl_cffi
cookie-handover fallback, independent JSON table confirmation for empty dates, and
strict Decimal/date schema validation.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import io
import json
import os
import sys
import time
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from urllib.parse import urlencode, urlparse

from pydantic import BaseModel

from titan.common.nse_sources import WEB_ORIGIN
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.ingest.nse_reports import CALENDAR_SOURCES, IST, PAGE, NseAccessDenied, check_nse_access, select_date
from titan.ledger.watermarks import WatermarkLedger
from titan.schemas.sop_v3_models import RouteStatus

REQUIRED_DEAL_COLUMNS = {
    "Date",
    "Symbol",
    "Security Name",
    "Client Name",
    "Buy / Sell",
    "Quantity Traded",
    "Trade Price / Wght. Avg. Price",
}

VALID_DATASET_STATUSES = {"VALIDATED_DATE_CSV", "CONFIRMED_EMPTY_DATE_EXPORT"}


class NseDealRow(BaseModel):
    """Parsed and validated NSE bulk or block deal record."""

    deal_type: str
    deal_date: str
    symbol: str
    security_name: str
    client_name: str
    side: str
    quantity: int
    trade_price: Decimal
    remarks: str = ""


def confirm_empty_deal_table(obj: Any) -> bool:
    """Confirm official JSON endpoint explicitly reports zero records without error."""
    return (
        isinstance(obj, dict)
        and obj.get("data") == []
        and not obj.get("error")
        and not obj.get("showMessage")
    )


def validate_deal_csv(body: bytes, target_day: dt.date) -> dict[str, Any]:
    """
    Validate raw NSE bulk/block CSV bytes against exact schema, date, side, and Decimal rules.
    Returns parsed normalized rows when non-empty, or empty=True (requiring JSON confirmation).
    """
    text = body.decode("utf-8-sig")
    if text.lstrip().startswith("<"):
        raise ValueError("HTML instead of CSV")

    reader = csv.DictReader(io.StringIO(text))
    fields = [k.strip() for k in (reader.fieldnames or []) if k is not None]
    if not REQUIRED_DEAL_COLUMNS.issubset(set(fields)):
        raise ValueError("Missing required deal columns")

    raw_rows = list(reader)
    if not raw_rows:
        return {
            "empty": True,
            "fields": fields,
            "rows": [],
            "row_count": 0,
            "source_dates": [],
        }

    datecols = [k for k in raw_rows[0] if k is not None and "date" in k.lower()]
    if len(datecols) != 1:
        raise ValueError("Missing/ambiguous date field")

    observed = {str(r[datecols[0]] or "").strip() for r in raw_rows}
    expected = {
        target_day.strftime("%d-%b-%Y"),
        target_day.strftime("%d-%m-%Y"),
        target_day.strftime("%d/%m/%Y"),
        str(target_day),
    }
    if not {x.upper() for x in observed}.issubset({x.upper() for x in expected}):
        raise ValueError("Source dates differ: " + str(observed))

    normalized: list[dict[str, str]] = []
    for raw in raw_rows:
        row = {k.strip(): str(v or "").strip() for k, v in raw.items() if k is not None}
        if (
            not row.get("Symbol")
            or not row.get("Client Name")
            or row.get("Buy / Sell") not in ("BUY", "SELL")
        ):
            raise ValueError("Invalid identifier or side")
        try:
            q = Decimal(row["Quantity Traded"].replace(",", ""))
            price = Decimal(row["Trade Price / Wght. Avg. Price"].replace(",", ""))
        except InvalidOperation as exc:
            raise ValueError("Invalid quantity or price") from exc
        if (
            not q.is_finite()
            or not price.is_finite()
            or q <= 0
            or q != q.to_integral_value()
            or price <= 0
        ):
            raise ValueError("Invalid quantity or price")
        normalized.append(row)

    return {
        "empty": False,
        "fields": fields,
        "rows": normalized,
        "row_count": len(normalized),
        "source_dates": sorted(observed),
    }


def parse_nse_deals_csv(body: bytes, target_day: dt.date, deal_type: str) -> list[NseDealRow]:
    """Validate and convert NSE bulk/block deal CSV bytes into typed NseDealRow objects."""
    checked = validate_deal_csv(body, target_day)
    out: list[NseDealRow] = []
    for row in checked["rows"]:
        out.append(
            NseDealRow(
                deal_type=deal_type,
                deal_date=target_day.isoformat(),
                symbol=row["Symbol"].upper(),
                security_name=row["Security Name"],
                client_name=row["Client Name"],
                side=row["Buy / Sell"],
                quantity=int(Decimal(row["Quantity Traded"].replace(",", ""))),
                trade_price=Decimal(row["Trade Price / Wght. Avg. Price"].replace(",", "")),
                remarks=row.get("Remarks", ""),
            )
        )
    return out


def run_nse_deals_ingest(
    *,
    explicit_date: str | None = None,
    output_dir: Path = Path("data_local/staging/nse_deals"),
    watermark_ledger: WatermarkLedger | None = None,
    coverage_builder: NineRouteCoverageBuilder | None = None,
    now_ist: dt.datetime | None = None,
) -> dict[str, Any]:
    """
    Fetch exact-date NSE bulk_deals and block_deals exports once via Playwright + optional
    curl_cffi fallback, updating SOP-03 WatermarkLedger (fail-closed) and SOP-04 Route 4.
    """
    clock = (now_ist or dt.datetime.now(IST)).astimezone(IST)
    output_dir.mkdir(parents=True, exist_ok=True)

    manifest: dict[str, Any] = {
        "route": "NSE published historicalOR CSV export; not a static archive",
        "retry_policy": "NONE",
        "datasets": [],
        "commit": os.environ.get("GITHUB_SHA"),
        "run_id": os.environ.get("GITHUB_RUN_ID"),
        "attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
        "started_at": clock.isoformat(),
        "calendar_sources": CALENDAR_SOURCES,
        "publication_timestamp": None,
    }

    try:
        day, gate = select_date(clock, explicit_date)
        manifest.update(report_date=str(day), publication_status=gate)
        if gate == "PENDING_PUBLICATION_WINDOW":
            manifest["status"] = gate
            finished_ist = dt.datetime.now(IST).isoformat()
            manifest["finished_at"] = finished_ist
            (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
            if coverage_builder:
                coverage_builder.record_route(
                    6,
                    status=RouteStatus.UNAVAILABLE,
                    source="NSE Bulk/Block Deals (Deferred to TITAN collection window)",
                )
            return manifest
    except Exception as exc:
        manifest.update(status="BLOCKED", error=str(exc), finished_at=dt.datetime.now(IST).isoformat())
        (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        if watermark_ledger:
            watermark_ledger.record_attempt(
                "NSE_BULK_BLOCK_DEALS",
                status=RouteStatus.UNAVAILABLE,
                attempted_at_ist=manifest["finished_at"],
            )
        if coverage_builder:
            coverage_builder.record_route(
                6,
                status=RouteStatus.UNAVAILABLE,
                source=f"NSE Bulk/Block Deals (BLOCKED: {exc})",
            )
        raise

    from playwright.sync_api import sync_playwright

    headless_mode = os.getenv("PLAYWRIGHT_HEADLESS", "false").lower() == "true"

    with sync_playwright() as p:
        browser = p.chromium.launch(
            headless=headless_mode,
            args=["--disable-blink-features=AutomationControlled", "--no-sandbox", "--disable-dev-shm-usage"],
        )
        context = browser.new_context()
        page = context.new_page()
        cffi_sess_box: list[Any] = [None]

        def get_cffi(referer_url: str) -> Any:
            if cffi_sess_box[0] is None:
                from curl_cffi import requests as cffi_requests

                sess = cffi_requests.Session(impersonate="chrome")
                for c in context.cookies():
                    sess.cookies.set(
                        c["name"],
                        c["value"],
                        domain=c.get("domain", ""),
                        path=c.get("path", "/"),
                    )
                sess.headers.update(
                    {
                        "Referer": referer_url,
                        "Accept": "text/csv,application/json,text/plain,*/*",
                        "Accept-Language": "en-US,en;q=0.9",
                    }
                )
                cffi_sess_box[0] = sess
            return cffi_sess_box[0]

        def smart_get(target_url: str, referer_url: str) -> tuple[int, bytes, str, str]:
            res = page.evaluate(
                """async (u) => {
                 const r = await fetch(u, {credentials: 'include'});
                 const text = await r.text();
                 return {status: r.status, content_type: r.headers.get('content-type') || '', text};
                }""",
                target_url,
            )
            check_nse_access(target_url, res["status"])
            if res["status"] == 200:
                return res["status"], res["text"].encode("utf-8"), res["content_type"], "browser_fetch"
            try:
                resp = get_cffi(referer_url).get(target_url, timeout=60)
                check_nse_access(target_url, resp.status_code)
                return resp.status_code, resp.content, resp.headers.get("content-type", ""), "curl_cffi"
            except ImportError:
                return res["status"], res["text"].encode("utf-8"), res["content_type"], "browser_fetch_no_cffi"

        try:
            response = page.goto(PAGE, wait_until="domcontentloaded", timeout=60000)
            check_nse_access(page.url, response.status if response else None, page.title())
            response = page.goto(
                WEB_ORIGIN + "/report-detail/display-bulk-and-block-deals",
                wait_until="domcontentloaded",
                timeout=60000,
            )
            selector = "#HistBulkBlockDeals-download"

            def dom_state() -> dict[str, Any]:
                try:
                    return page.evaluate(
                        """s => ({url:location.href,ready:document.readyState,title:document.title,matches:document.querySelectorAll(s).length,tables:[...document.querySelectorAll('table')].map(t=>({id:t.id,rows:t.rows.length,text:t.innerText.slice(0,200)}))})""",
                        selector,
                    )
                except Exception as err:
                    return {"diagnostic_error": str(err)}

            wait: dict[str, Any] = {"selector": selector, "before": dom_state()}
            manifest["download_control_wait"] = wait
            start_ns = time.perf_counter_ns()
            try:
                check_nse_access(page.url, response.status if response else None, wait["before"].get("title", ""))
                page.locator(selector).wait_for(state="attached", timeout=30000)
            finally:
                wait["elapsed_ms"] = (time.perf_counter_ns() - start_ns) / 1_000_000
                wait["after"] = dom_state()

            p_url = urlparse(page.url)
            base = f"{p_url.scheme}://{p_url.netloc}"
            manifest["resolved_base_url"] = base

            try:
                js_status, source, _, js_via = smart_get(
                    base + "/dist/js/sections/bulk-block-deals-short-selling.js", page.url
                )
                (output_dir / "official_route.js").write_bytes(source)
                manifest["route_js_check"] = {
                    "http_status": js_status,
                    "via": js_via,
                    "bytes": len(source),
                    "route_confirmed": b"/api/historicalOR/bulk-block-short-deals" in source,
                }
            except Exception as js_err:
                manifest["route_js_check"] = {"error": str(js_err)}
                if isinstance(js_err, NseAccessDenied):
                    raise

            for kind in ("bulk_deals", "block_deals"):
                url = (
                    base
                    + "/api/historicalOR/bulk-block-short-deals?"
                    + urlencode(
                        {
                            "optionType": kind,
                            "from": day.strftime("%d-%m-%Y"),
                            "to": day.strftime("%d-%m-%Y"),
                            "csv": "true",
                        }
                    )
                )
                rec: dict[str, Any] = {
                    "dataset": kind,
                    "url": url,
                    "requested_date": str(day),
                    "attempt_started_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
                }
                try:
                    status, body, ctype, via = smart_get(url, page.url)
                    rec["retrieval_time_utc"] = dt.datetime.now(dt.timezone.utc).isoformat()
                    rec.update(
                        http_status=status,
                        via=via,
                        bytes=len(body),
                        sha256=hashlib.sha256(body).hexdigest(),
                    )
                    if status != 200:
                        raise ValueError("HTTP " + str(status))

                    name = kind + "_" + day.strftime("%d%m%Y") + ".csv"
                    checked = validate_deal_csv(body, day)
                    rec["rows"] = checked["row_count"]
                    rec["fields"] = checked["fields"]

                    if checked["empty"]:
                        rec.update(
                            status="EMPTY_SCHEMA_VALID_UNCONFIRMED",
                            error="Header-only export; no-deal status not independently confirmed",
                            empty_csv_state={
                                "dom": dom_state(),
                                "content_type": ctype,
                                "body_prefix": body.decode("utf-8-sig", errors="replace")[:200],
                            },
                        )
                        confirmation_url = url.rsplit("&csv=true", 1)[0]
                        c_status, evidence, c_ctype, _ = smart_get(confirmation_url, page.url)
                        evidence_name = kind + "_" + day.strftime("%d%m%Y") + "_table.json"
                        (output_dir / evidence_name).write_bytes(evidence)
                        rec["table_confirmation"] = {
                            "url": confirmation_url,
                            "http_status": c_status,
                            "file": evidence_name,
                            "bytes": len(evidence),
                            "sha256": hashlib.sha256(evidence).hexdigest(),
                            "retrieved_at": dt.datetime.now(IST).isoformat(),
                            "content_type": c_ctype,
                            "body_prefix": evidence.decode("utf-8", errors="replace")[:200],
                        }
                        obj = json.loads(evidence.decode("utf-8-sig")) if c_status == 200 else None
                        if confirm_empty_deal_table(obj):
                            rec.update(
                                status="CONFIRMED_EMPTY_DATE_EXPORT",
                                error=None,
                                source_dates=[],
                                coverage="CSV header and official table both report zero records for exact requested date",
                            )
                    else:
                        rec.update(status="VALIDATED_DATE_CSV", source_dates=checked["source_dates"])
                    if rec["status"] in VALID_DATASET_STATUSES:
                        tmp = output_dir / (name + ".part")
                        tmp.write_bytes(body)
                        tmp.replace(output_dir / name)
                        rec["file"] = name
                except NseAccessDenied as exc:
                    rec.update(status="BLOCKED", error=str(exc))
                    manifest["datasets"].append(rec)
                    raise
                except Exception as exc:
                    rec.update(status="BLOCKED", error=str(exc))
                manifest["datasets"].append(rec)
        except Exception as exc:
            manifest["navigation_error"] = str(exc)
        finally:
            all_valid = len(manifest["datasets"]) == 2 and all(
                r["status"] in VALID_DATASET_STATUSES for r in manifest["datasets"]
            )
            any_valid = any(r["status"] in VALID_DATASET_STATUSES for r in manifest["datasets"])
            manifest["status"] = "VALIDATED_DOWNLOADS" if all_valid else "PARTIAL_OR_BLOCKED"
            finished_ist = dt.datetime.now(IST).isoformat()
            manifest["finished_at"] = finished_ist
            (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
            browser.close()

            route_status = (
                RouteStatus.DONE
                if all_valid
                else RouteStatus.PARTIAL
                if any_valid
                else RouteStatus.UNAVAILABLE
            )
            if watermark_ledger:
                watermark_ledger.record_attempt(
                    "NSE_BULK_BLOCK_DEALS",
                    status=route_status,
                    new_covered_through_ist=finished_ist if all_valid else None,
                    overlap_minutes=30,
                    attempted_at_ist=finished_ist,
                )
            if coverage_builder:
                coverage_builder.record_route(
                    6,
                    status=route_status,
                    source=f"NSE Bulk/Block Deals ({manifest['status']})",
                )

    return manifest


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default=os.environ.get("REPORT_DATE") or None)
    ap.add_argument("--output", type=Path, default=Path("nse-deals-output"))
    args = ap.parse_args()
    manifest = run_nse_deals_ingest(explicit_date=args.date, output_dir=args.output)
    print(json.dumps(manifest, indent=2))
    if manifest.get("status") in ("VALIDATED_DOWNLOADS", "PENDING_PUBLICATION_WINDOW"):
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
