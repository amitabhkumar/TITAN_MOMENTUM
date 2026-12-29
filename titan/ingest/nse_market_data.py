"""Exact-date NSE final equity/delivery and index files (SOP-03, SOP-04, SOP-08, SOP-16).

One attempt per required date, exact NSE archive host and path checks, no older-date fallback.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import urllib.request
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlparse
from pydantic import BaseModel

from titan.features.market_metrics import DailyOhlcvBar, OhlcvValidationResult, validate_ohlcv_bar
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.ingest.nse_reports import CALENDAR_SOURCES, IST, select_date
from titan.ledger.watermarks import WatermarkLedger
from titan.schemas.sop_v3_models import RouteStatus


class NseEquityDeliveryRow(BaseModel):
    """Parsed single-security row from NSE sec_bhavdata_full_DDMMYYYY.csv."""

    symbol: str
    series: str
    session_date: str
    prev_close: float | None = None
    bar: DailyOhlcvBar
    validation: OhlcvValidationResult
    delivery_qty: int | None = None
    delivery_pct: float | None = None
    turnover_lacs: float | None = None
    no_of_trades: int | None = None


class NseIndexCloseRow(BaseModel):
    """Parsed single-index row from NSE ind_close_all_DDMMYYYY.csv."""

    index_name: str
    session_date: str
    open_value: float | None = None
    high_value: float | None = None
    low_value: float | None = None
    close_value: float
    points_change: float | None = None
    change_pct: float | None = None


def _parse_float(raw: str | None) -> float | None:
    val = (raw or "").strip()
    if not val or val == "-":
        return None
    try:
        return float(val.replace(",", ""))
    except ValueError:
        return None


def _parse_int(raw: str | None) -> int | None:
    val = (raw or "").strip()
    if not val or val == "-":
        return None
    try:
        return int(float(val.replace(",", "")))
    except ValueError:
        return None


def plan(now: datetime, explicit: str | None = None) -> tuple[date, str, list[tuple[str, str, str]]]:
    day, gate = select_date(now, explicit)
    return (
        day,
        gate,
        [
            (
                "equity_delivery",
                "sec_bhavdata_full_" + day.strftime("%d%m%Y") + ".csv",
                "https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_"
                + day.strftime("%d%m%Y")
                + ".csv",
            ),
            (
                "indices",
                "ind_close_all_" + day.strftime("%d%m%Y") + ".csv",
                "https://nsearchives.nseindia.com/content/indices/ind_close_all_"
                + day.strftime("%d%m%Y")
                + ".csv",
            ),
        ],
    )


def validate(body: bytes, kind: str, day: date) -> dict[str, Any]:
    rows = [
        {k.strip(): str(v or "").strip() for k, v in r.items() if k is not None}
        for r in csv.DictReader(io.StringIO(body.decode("utf-8-sig")))
    ]
    if not rows:
        raise ValueError("Empty CSV; no coverage inferred")
    fields = (
        {
            "SYMBOL",
            "SERIES",
            "DATE1",
            "PREV_CLOSE",
            "OPEN_PRICE",
            "HIGH_PRICE",
            "LOW_PRICE",
            "CLOSE_PRICE",
            "TTL_TRD_QNTY",
            "DELIV_QTY",
        }
        if kind == "equity_delivery"
        else {"Index Name", "Index Date", "Closing Index Value"}
    )
    if not fields <= rows[0].keys():
        raise ValueError("Required columns missing; not a valid report")
    col, fmt = ("DATE1", "%d-%b-%Y") if kind == "equity_delivery" else ("Index Date", "%d-%m-%Y")
    if any(datetime.strptime(r[col], fmt).date() != day for r in rows):
        raise ValueError("Wrong or mixed source dates")
    return dict(
        rows=len(rows),
        bytes=len(body),
        sha256=hashlib.sha256(body).hexdigest(),
        source_date=str(day),
        scope="Date/schema validated; corporate-action, metric and instrument-quality checks still required",
    )


def market_attempt_name(manifest: dict, raw: bytes) -> str:
    """Name a receipt by the exact equity bytes, acquisition time and receipt bytes."""
    equity_sha = next((r["sha256"] for r in manifest["datasets"]
                       if r.get("dataset") == "equity_delivery" and r.get("status") == "VALIDATED_DATED_CSV"), "none")
    finished = datetime.fromisoformat(manifest["finished_at"]).astimezone(timezone.utc)
    return f"attempt-{equity_sha}-{finished:%Y%m%dT%H%M%S%fZ}-{hashlib.sha256(raw).hexdigest()}.json"


def parse_equity_delivery_csv(body: bytes) -> list[NseEquityDeliveryRow]:
    """
    Parse validated sec_bhavdata_full CSV bytes into SOP V3.0 DailyOhlcvBar + delivery records.
    Malformed OHLCV rows are quarantined via validate_ohlcv_bar rather than raising.
    """
    rows = [
        {k.strip(): str(v or "").strip() for k, v in r.items() if k is not None}
        for r in csv.DictReader(io.StringIO(body.decode("utf-8-sig")))
    ]
    parsed: list[NseEquityDeliveryRow] = []
    for r in rows:
        session_dt = datetime.strptime(r["DATE1"], "%d-%b-%Y").date().isoformat()
        bar = DailyOhlcvBar(
            session_date=session_dt,
            open=_parse_float(r.get("OPEN_PRICE")),
            high=_parse_float(r.get("HIGH_PRICE")),
            low=_parse_float(r.get("LOW_PRICE")),
            close=_parse_float(r.get("CLOSE_PRICE")),
            volume=_parse_int(r.get("TTL_TRD_QNTY")),
        )
        validation = validate_ohlcv_bar(bar)
        parsed.append(
            NseEquityDeliveryRow(
                symbol=r["SYMBOL"].upper(),
                series=r["SERIES"].upper(),
                session_date=session_dt,
                prev_close=_parse_float(r.get("PREV_CLOSE")),
                bar=bar,
                validation=validation,
                delivery_qty=_parse_int(r.get("DELIV_QTY")),
                delivery_pct=_parse_float(r.get("DELIV_PER")),
                turnover_lacs=_parse_float(r.get("TURNOVER_LACS")),
                no_of_trades=_parse_int(r.get("NO_OF_TRADES")),
            )
        )
    return parsed


def parse_indices_close_csv(body: bytes) -> dict[str, NseIndexCloseRow]:
    """Parse validated ind_close_all CSV bytes into an uppercase-keyed index close map."""
    rows = [
        {k.strip(): str(v or "").strip() for k, v in r.items() if k is not None}
        for r in csv.DictReader(io.StringIO(body.decode("utf-8-sig")))
    ]
    out: dict[str, NseIndexCloseRow] = {}
    for r in rows:
        close_val = _parse_float(r.get("Closing Index Value"))
        if close_val is None:
            continue
        session_dt = datetime.strptime(r["Index Date"], "%d-%m-%Y").date().isoformat()
        name = r["Index Name"].strip()
        out[name.upper()] = NseIndexCloseRow(
            index_name=name,
            session_date=session_dt,
            open_value=_parse_float(r.get("Open Index Value")),
            high_value=_parse_float(r.get("High Index Value")),
            low_value=_parse_float(r.get("Low Index Value")),
            close_value=close_val,
            points_change=_parse_float(r.get("Points Change")),
            change_pct=_parse_float(r.get("Change(%)")),
        )
    return out


def _check_reports(page, status):
    import re
    from titan.ingest.nse_reports import check_nse_access
    loc = urlparse(page.url)
    if (loc.scheme != "https" or loc.netloc not in ("www.nseindia.com", "www.nseindia.in")
            or loc.path.rstrip("/") != "/all-reports"):
        raise PermissionError("Unexpected NSE reports page")
    check_nse_access(page.url, status, page.title())
    if status != 200:
        raise PermissionError("NSE reports page unavailable")
    if re.search(r"access denied|verify you are human|captcha|request blocked",
                 page.locator("body").inner_text(), re.I):
        raise PermissionError("NSE access restriction")


_ARCHIVES = ("nsearchives.nseindia.com", "nsearchives.nseindia.in")


class _Receipts(dict):
    """Preserve the existing result format while carrying per-file observations."""
    def __init__(self):
        super().__init__()
        self.observations = {}


def _archive_urls(kind, name, planned):
    import re
    folder, prefix = {
        "equity_delivery": ("products/content", "sec_bhavdata_full_"),
        "indices": ("content/indices", "ind_close_all_"),
    }[kind]
    if not re.fullmatch(prefix + r"[0-9]{8}\.csv", name):
        raise PermissionError("Unexpected archive filename pattern")
    urls = tuple(f"https://{host}/{folder}/{name}" for host in _ARCHIVES)
    if planned not in urls:
        raise PermissionError("Unexpected planned NSE report path")
    return urls


def _select_download(page, kind, name, url, status, observation=None):
    import re
    _check_reports(page, status)
    allowed = _archive_urls(kind, name, url)
    info = observation if observation is not None else {}
    cards = page.locator(".card-body").filter(has=page.get_by_text(name, exact=True)).filter(visible=True)
    if cards.count() == 0 and kind == "indices":
        tabs = page.get_by_role("tab", name=re.compile(r"^(?:Nifty )?Indices$", re.I)).filter(visible=True)
        if not tabs.count():
            tabs = page.get_by_role("link", name=re.compile(r"^(?:Nifty )?Indices$", re.I)).filter(visible=True)
        if tabs.count() != 1 or tabs.get_attribute("aria-selected") == "true":
            raise ValueError("No unique visible index tab with the required report")
        tabs.click()
        _check_reports(page, status)
        cards.first.wait_for(state="visible", timeout=45000)
    if cards.count() != 1:
        raise ValueError("Missing or ambiguous visible dated card: " + name)
    action = cards.get_by_label("Download File", exact=True).filter(visible=True)
    if action.count() != 1:
        raise ValueError("Missing or ambiguous visible download control")
    _check_reports(page, status)
    statuses = info.setdefault("file_http_statuses", [])

    def observe(response):
        if response.url in allowed:
            statuses.append(response.status)

    listening = callable(getattr(page, "on", None))
    if listening:
        page.on("response", observe)
    try:
        info["clicked_at_utc"] = datetime.now(timezone.utc).isoformat()
        with page.expect_download(timeout=60000) as pending:
            action.click()
        obj = pending.value
    finally:
        if listening:
            page.remove_listener("response", observe)
        failures = [n for n in statuses if n >= 400]
        if failures:
            raise PermissionError(f"NSE file HTTP {failures[0]}")
    # Do not log untrusted URLs, credentials, query strings or arbitrary filenames.
    actual = obj.url
    host = urlparse(actual).netloc
    info.update(archive_host=host if host in _ARCHIVES else "UNVERIFIED",
                exact_url=actual in allowed, exact_filename=obj.suggested_filename == name)
    if actual not in allowed:
        raise PermissionError("Unexpected NSE archive origin or path")
    info["download_url"] = actual
    if not info["exact_filename"]:
        raise PermissionError("NSE suggested filename differs from selected card")
    if statuses and statuses[-1] != 200:
        raise PermissionError("Unexpected NSE download response status")
    if obj.failure():
        raise IOError("NSE download incomplete")
    path = obj.path()
    if path is None or path.stat().st_size > 50_000_000:
        raise ValueError("Missing or oversized NSE file")
    body = path.read_bytes()
    if not body or body.lstrip().startswith(b"<"):
        raise ValueError("NSE download not a CSV")
    info["received_at_utc"] = datetime.now(timezone.utc).isoformat()
    return body


def _market_clicks(page, items):
    import re
    results = _Receipts()
    status = None
    try:
        response = page.goto("https://www.nseindia.com/all-reports", wait_until="domcontentloaded", timeout=60000)
        status = response.status if response else None
        _check_reports(page, status)
        page.locator(".reportCardSegmentDaily").filter(has_text=re.compile(r"\.csv$")).first.wait_for(timeout=45000)
    except Exception as error:
        for kind, _, _ in items:
            results[kind] = (None, error)
            results.observations[kind] = {"page_http_status": status, "state": "PAGE_FAILED"}
        return results

    stopped = None
    for kind, name, url in items:
        info = results.observations[kind] = {
            "page_http_status": status, "page_host": urlparse(page.url).netloc,
            "state": "NOT_ATTEMPTED", "file_http_statuses": [],
        }
        if stopped is not None:
            results[kind] = (None, stopped)
            continue
        try:
            info["state"] = "SELECTION_FAILED"
            results[kind] = (_select_download(page, kind, name, url, status, info), None)
            info["state"] = "RECEIVED"
        except Exception as error:
            if info.get("clicked_at_utc"):
                info["state"] = "DOWNLOAD_FAILED"
            results[kind] = (None, error)
            if not isinstance(error, ValueError):
                stopped = PermissionError("Acquisition stopped after a denied or uncertain interaction")
            elif str(error) == "NSE download not a CSV":
                stopped = PermissionError("Acquisition stopped on a non-CSV response")
    return results


def _fetch_all_playwright(items: list[tuple[str, str, str]]) -> dict[str, tuple[bytes | None, Exception | None]]:
    from playwright.sync_api import sync_playwright
    with sync_playwright() as engine:
        browser = engine.chromium.launch(headless=False, args=["--disable-dev-shm-usage"])
        try:
            context = browser.new_context(accept_downloads=True)
            return _market_clicks(context.new_page(), items)
        finally:
            browser.close()


def collect(
    now: datetime,
    out: Path | str,
    explicit: str | None = None,
    opener: Callable[..., Any] | None = None,
    *,
    allow_nonempty: bool = True,
    selected_kinds: list[str] | None = None,
    watermark_ledger: WatermarkLedger | None = None,
    coverage_builder: NineRouteCoverageBuilder | None = None,
) -> dict[str, Any]:
    """
    Acquire exact-date NSE sec_bhavdata_full and ind_close_all CSVs, validating dates/schema
    and updating SOP-03 WatermarkLedger (fail-closed) + SOP-04 Routes 2, 3, and 8.
    """
    out_dir = Path(out)
    out_dir.mkdir(parents=True, exist_ok=True)
    if not allow_nonempty and any(out_dir.iterdir()):
        raise ValueError("Use empty output directory")

    manifest: dict[str, Any] = dict(
        started_at=now.isoformat(),
        run_id=os.getenv("GITHUB_RUN_ID"),
        attempt=os.getenv("GITHUB_RUN_ATTEMPT"),
        commit=os.getenv("GITHUB_SHA"),
        calendar_sources=CALENDAR_SOURCES,
        retry_policy="NONE",
        publication_timestamp=None,
        datasets=[],
    )
    dataset_status_map: dict[str, str] = {}

    try:
        day, gate, items = plan(now, explicit)
        manifest.update(report_date=str(day), publication_status=gate)
        if gate == "PENDING_PUBLICATION_WINDOW":
            manifest["status"] = gate
            return manifest

        if selected_kinds is not None:
            if not selected_kinds or set(selected_kinds) - {kind for kind, _, _ in items}:
                raise ValueError("Unknown or empty selection of NSE price files")
            items = [item for item in items if item[0] in selected_kinds]
        pw_results = _fetch_all_playwright(items) if opener is None else None
        for kind, name, url in items:
            rec: dict[str, Any] = dict(
                dataset=kind,
                file=name,
                source=url,
                required_date=str(day),
                retrieval_utc=datetime.now(IST).astimezone(timezone.utc).isoformat(),
            )
            try:
                if opener is not None:
                    with opener(
                        urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}),
                        timeout=60,
                    ) as response:
                        parsed = urlparse(response.geturl())
                        if parsed.scheme != "https" or parsed.hostname != "nsearchives.nseindia.com":
                            raise ValueError("Unexpected source redirect")
                        body = response.read(50_000_001)
                    if len(body) > 50_000_000:
                        raise ValueError("Oversized report")
                else:
                    assert pw_results is not None
                    if info := getattr(pw_results, "observations", {}).get(kind):
                        rec["observation"] = info
                        rec["planned_source"] = url
                        if info.get("download_url"):
                            rec["source"] = info["download_url"]
                        rec["retrieval_utc"] = info.get("received_at_utc")
                    body, err = pw_results[kind]
                    if err is not None:
                        raise err
                    assert body is not None

                rec.update(validate(body, kind, day))
                tmp = out_dir / (name + ".part")
                tmp.write_bytes(body)
                tmp.replace(out_dir / name)
                rec["status"] = "VALIDATED_DATED_CSV"
            except Exception as exc:
                rec.update(status="UNAVAILABLE_REQUIRED_DATE", error=f"{type(exc).__name__}: {exc}")
            dataset_status_map[kind] = rec["status"]
            manifest["datasets"].append(rec)

        manifest["status"] = (
            "VALIDATED_DOWNLOADS"
            if all(r["status"] == "VALIDATED_DATED_CSV" for r in manifest["datasets"])
            else "PARTIAL_OR_BLOCKED"
        )
    except Exception as exc:
        manifest.update(status="BLOCKED", error=f"{type(exc).__name__}: {exc}")
    finally:
        finished_ist = datetime.now(IST).isoformat()
        manifest["finished_at"] = finished_ist
        raw_receipt = (json.dumps(manifest, indent=2) + "\n").encode()
        (out_dir / market_attempt_name(manifest, raw_receipt)).write_bytes(raw_receipt)
        (out_dir / "manifest.json").write_bytes(raw_receipt)

        eq_ok = dataset_status_map.get("equity_delivery") == "VALIDATED_DATED_CSV"
        idx_ok = dataset_status_map.get("indices") == "VALIDATED_DATED_CSV"

        if watermark_ledger and manifest.get("status") != "PENDING_PUBLICATION_WINDOW":
            watermark_ledger.record_attempt(
                "NSE_BHAVCOPY_EOD",
                status=RouteStatus.DONE if eq_ok else RouteStatus.UNAVAILABLE,
                new_covered_through_ist=finished_ist if eq_ok else None,
                overlap_minutes=30,
                attempted_at_ist=finished_ist,
            )
            watermark_ledger.record_attempt(
                "NSE_INDEX_CLOSES",
                status=RouteStatus.DONE if idx_ok else RouteStatus.UNAVAILABLE,
                new_covered_through_ist=finished_ist if idx_ok else None,
                overlap_minutes=30,
                attempted_at_ist=finished_ist,
            )

        if coverage_builder:
            eq_status = RouteStatus.DONE if eq_ok else RouteStatus.UNAVAILABLE
            idx_status = RouteStatus.PARTIAL if idx_ok else RouteStatus.UNAVAILABLE
            eq_tag = dataset_status_map.get("equity_delivery", manifest.get("status"))
            idx_tag = dataset_status_map.get("indices", manifest.get("status"))
            coverage_builder.record_route(
                1,
                status=eq_status,
                source=f"NSE sec_bhavdata_full ({eq_tag})",
            )
            coverage_builder.record_route(
                2,
                status=eq_status,
                source=f"NSE sec_bhavdata_full ({eq_tag})",
            )
            coverage_builder.record_route(
                3,
                status=eq_status,
                source=f"NSE sec_bhavdata_full Delivery ({eq_tag})",
            )
            coverage_builder.record_route(
                4,
                status=eq_status,
                source=f"NSE sec_bhavdata_full OHLC ({eq_tag})",
            )
            coverage_builder.record_route(
                8,
                status=idx_status,
                source=f"NSE ind_close_all ({idx_tag}; domestic indices only, global cues pending)",
            )

    return manifest
