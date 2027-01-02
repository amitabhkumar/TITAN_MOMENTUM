"""Normal browser BSE UDiFF Bhavcopy acquisition & SOP V3.0 parser (SOP-03, SOP-04, SOP-05, SOP-08).

Never bypasses access controls. Preserves exact BSE prices separate from NSE.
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
import zipfile
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse
from zoneinfo import ZoneInfo

from pydantic import BaseModel

from titan.features.market_metrics import DailyOhlcvBar, OhlcvValidationResult, validate_ohlcv_bar
from titan.features.universe import UniverseRegistry
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.ledger.watermarks import WatermarkLedger
from titan.schemas.sop_v3_models import RouteStatus

IST = ZoneInfo("Asia/Kolkata")
MAX_BYTES = 50_000_000
REQUIRED = {
    "TradDt",
    "Src",
    "Sgmt",
    "FinInstrmId",
    "ISIN",
    "OpnPric",
    "HghPric",
    "LwPric",
    "ClsPric",
    "TtlTradgVol",
}


class Blocked(RuntimeError):
    pass


class Unavailable(RuntimeError):
    pass


class BseUdiffEquityRow(BaseModel):
    """Parsed single-security row from BSE UDiFF BhavCopy_BSE_CM CSV."""

    scrip_code: str
    ticker: str
    issuer_name: str
    series: str
    isin: str
    session_date: str
    prev_close: float | None = None
    bar: DailyOhlcvBar
    validation: OhlcvValidationResult
    turnover_value: float | None = None
    no_of_trades: int | None = None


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


def _apply_pending_sessions(saved: dict[str, Any], holidays: set[date], special: set[date]) -> None:
    """A live notice announcing a date alone cannot verify special session hours."""
    pending = {date.fromisoformat(day) for day in saved.get("pending_special_sessions", {})}
    special.difference_update(pending)
    holidays.update(pending)


def targets(
    now: datetime,
    explicit: str | None = None,
    holidays: set[date] | None = None,
    calendar_years: set[int] | None = None,
    special_sessions: set[date] | tuple[date, ...] = (),
) -> list[date]:
    """Before 19:00 IST use previous session; after 19:00 use latest session."""
    if now.tzinfo is None:
        raise ValueError("An aware execution timestamp is required")
    now = now.astimezone(IST)
    if explicit:
        day = date.fromisoformat(explicit)
        if day > now.date():
            raise ValueError("Future report date")
        return [day]
    if holidays is None or calendar_years is None:
        raise Unavailable("Verified exchange holiday calendar required")
    day = now.date() if now.time() >= time(19) else now.date() - timedelta(days=1)
    for _ in range(370):
        if day.year not in calendar_years:
            raise Unavailable(f"Calendar unavailable for {day.year}; do not guess across year boundary")
        if day in special_sessions or (day.weekday() < 5 and day not in holidays):
            return [day]
        day -= timedelta(days=1)
    raise Unavailable("No eligible session in verified calendar")


def date_controls(controls: list[dict[str, Any]], target: date) -> dict[str, tuple[int, Any]]:
    """Identify date dropdowns by their complete options, not DOM position."""
    choices: dict[str, tuple[int, Any]] = {}
    for index, control in enumerate(controls):
        if not control.get("visible", True):
            continue
        options = control["options"]
        numbers = {int(o["text"].strip()) for o in options if o["text"].strip().isdigit()}
        month_names = {datetime(2000, m, 1).strftime("%b").lower(): m for m in range(1, 13)}
        labels = {o["text"].strip().lower()[:3] for o in options}
        role = (
            "year"
            if target.year in numbers and any(n >= 2000 for n in numbers)
            else "day"
            if set(range(1, 29)).issubset(numbers)
            else "month"
            if set(month_names).issubset(labels) or numbers == set(range(1, 13))
            else None
        )
        if not role:
            continue
        wanted = getattr(target, role)
        matches = []
        for option in options:
            label = option["text"].strip()
            value = (
                int(label)
                if label.isdigit()
                else month_names.get(label.lower()[:3])
                if role == "month"
                else None
            )
            if value == wanted:
                matches.append(option["value"])
        if len(matches) != 1 or role in choices:
            raise ValueError(f"Ambiguous {role} dropdown/options")
        choices[role] = (index, matches[0])
    if set(choices) != {"day", "month", "year"}:
        raise ValueError("Cannot identify unique date controls; inspect date_controls.json")
    return choices


def csv_bytes(payload: bytes) -> bytes:
    if len(payload) > MAX_BYTES:
        raise ValueError("Oversized download")
    if payload.startswith(b"PK"):
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            members = [i for i in archive.infolist() if not i.is_dir()]
            if len(members) != 1 or not members[0].filename.lower().endswith(".csv"):
                raise ValueError("Expected exactly one CSV in ZIP")
            if members[0].file_size > MAX_BYTES:
                raise ValueError("Oversized uncompressed CSV")
            payload = archive.read(members[0])  # CRC verified; no filesystem extraction
    return payload


def validate(payload: bytes, target: date) -> tuple[bytes, dict[str, Any]]:
    payload = csv_bytes(payload)
    reader = csv.DictReader(io.StringIO(payload.decode("utf-8-sig")))
    if not REQUIRED.issubset(reader.fieldnames or []):
        raise ValueError("Missing UDiFF columns (or HTML instead of CSV)")
    count = 0
    for row in reader:
        if row["TradDt"].strip() != target.isoformat():
            raise ValueError("Wrong or mixed report dates")
        if row["Src"].strip().upper() != "BSE" or row["Sgmt"].strip().upper() != "CM":
            raise ValueError("Not BSE cash-market data")
        if not row["FinInstrmId"].strip():
            raise ValueError("Missing instrument ID")
        count += 1
    if count == 0:
        raise ValueError("Empty bhavcopy")
    return payload, {
        "report_date": target.isoformat(),
        "rows": count,
        "bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
    }


def parse_bse_udiff_bhavcopy(payload: bytes) -> list[BseUdiffEquityRow]:
    """
    Parse validated BSE UDiFF BhavCopy CSV bytes into SOP V3.0 DailyOhlcvBar records.
    Malformed OHLCV rows are quarantined via validate_ohlcv_bar rather than raising.
    """
    raw = csv_bytes(payload)
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
    parsed: list[BseUdiffEquityRow] = []
    for row in reader:
        session_dt = row["TradDt"].strip()
        scrip_code = row["FinInstrmId"].strip()
        ticker = (row.get("TckrSymb") or scrip_code).strip().upper()
        issuer_name = (row.get("FinInstrmNm") or ticker).strip()
        series = (row.get("SctySrs") or "X").strip().upper()
        isin = row["ISIN"].strip().upper()

        bar = DailyOhlcvBar(
            session_date=session_dt,
            open=_parse_float(row.get("OpnPric")),
            high=_parse_float(row.get("HghPric")),
            low=_parse_float(row.get("LwPric")),
            close=_parse_float(row.get("ClsPric")),
            volume=_parse_int(row.get("TtlTradgVol")),
        )
        validation = validate_ohlcv_bar(bar)
        parsed.append(
            BseUdiffEquityRow(
                scrip_code=scrip_code,
                ticker=ticker,
                issuer_name=issuer_name,
                series=series,
                isin=isin,
                session_date=session_dt,
                prev_close=_parse_float(row.get("PrvsClsgPric")),
                bar=bar,
                validation=validation,
                turnover_value=_parse_float(row.get("TtlTrfVal")),
                no_of_trades=_parse_int(row.get("TtlNbOfTxsExctd")),
            )
        )
    return parsed


def populate_universe_from_bse_bhavcopy(
    rows: list[BseUdiffEquityRow],
    registry: UniverseRegistry | None = None,
    *,
    nse_known_isins: set[str] | None = None,
) -> UniverseRegistry:
    """
    SOP-05: Register all BSE ordinary equities from UDiFF Bhavcopy, keeping BSE prices
    strictly separate from NSE prices and preserving BSE-only, SME, and Restricted series.
    """
    reg = registry or UniverseRegistry()
    nse_isins = {i.strip().upper() for i in (nse_known_isins or set())}

    for row in rows:
        if not row.isin:
            continue
        reg.register_listing(
            issuer_name=row.issuer_name,
            exchange="BSE",
            ticker=row.scrip_code,
            series=row.series,
            isin=row.isin,
            has_nse_listing=(row.isin in nse_isins),
            has_bse_listing=True,
            close_price=row.bar.close if row.validation.is_valid else None,
        )
    return reg


def matching_url(href: str, target: date) -> bool:
    u = urlparse(href)
    return (
        u.scheme == "https"
        and (u.hostname == "bseindia.com" or (u.hostname or "").endswith(".bseindia.com"))
        and re.fullmatch(
            r"BhavCopy_BSE_CM_0_0_0_" + target.strftime("%Y%m%d") + r"_F_0000\.csv(?:\.zip)?",
            unquote(u.path).split("/")[-1],
            re.I,
        )
        is not None
    )


def _click_markets(page: Any) -> None:
    """Require one visible Markets link. Conference banners can also contain that word."""
    menu = page.locator("a[href]:visible").filter(has_text=re.compile(r"^\s*Markets\s*$"))
    # Both actions are strict. Check the resolved URL (including any base tag),
    # then constrain the click itself in case the page replaces the anchor.
    if menu.evaluate("(a) => a.href") != "https://www.bseindia.com/markets":
        raise RuntimeError("BSE Markets link has an unexpected destination")
    menu.and_(page.locator('a[href="/markets"], a[href="https://www.bseindia.com/markets"]')).click()


_MARKETS = "https://www.bseindia.com/markets"
_BHAV_COPY = _MARKETS + "/MarketInfo/BhavCopy"


def _click_equity(page: Any) -> str:
    """Accept only a unique Equity anchor in the Markets area, never QIP Equity or Market Watch."""
    if page.url not in (_MARKETS, _MARKETS + "/"):
        raise RuntimeError("Unexpected BSE Markets landing page")
    equity = page.locator("a[href]:visible").filter(has_text=re.compile(r"^\s*Equity\s*$"))
    href = equity.evaluate("(a) => a.href")
    # No recorded Equity URL. Require an Equity path segment or an Equity tab on
    # this page. Constrain the raw attribute at click time. No query or off-site links.
    if re.fullmatch(re.escape(_MARKETS) + r"/(?i:equity)(?:/[A-Za-z0-9_-]+)*/?", href):
        relative = urlparse(href).path
    elif re.fullmatch(re.escape(page.url) + r"#(?i:equity)", href):
        relative = "#" + urlparse(href).fragment
    else:
        raise RuntimeError("Unverified BSE Equity link")
    equity.and_(page.locator(f'a[href="{relative}"], a[href="{href}"]')).click()
    return href


def _click_bhav_copy(page: Any, equity_url: str) -> None:
    """The saved BSE menu uses Daily Bhav Copy. Check the final page before using the form."""
    if page.url != equity_url:
        raise RuntimeError("Unexpected BSE Equity landing page")
    menu = page.locator("a[href]:visible").filter(has_text=re.compile(r"^\s*(?:Daily\s+)?Bhav\s+Copy\s*$"))
    if menu.evaluate("(a) => a.href") != _BHAV_COPY:
        raise RuntimeError("Unverified BSE Bhav Copy link")
    menu.and_(page.locator(f'a[href="/markets/MarketInfo/BhavCopy"], a[href="{_BHAV_COPY}"]')).click()


def wait_for_date_form(page: Any, target: date, out: Path) -> dict[str, tuple[int, Any]]:
    """Wait for the actual dated report form, never a Market Watch select."""
    script = """year => {
      const visible = s => !!(s.offsetWidth || s.offsetHeight || s.getClientRects().length);
      const controls = [...document.querySelectorAll('select')].filter(visible);
      const nums = s => [...s.options].map(o=>o.text.trim()).filter(x=>/^\\d+$/.test(x)).map(Number);
      const hasYear = controls.some(s=>nums(s).includes(year));
      const hasDay = controls.some(s=>Array.from({length:28},(_,i)=>i+1).every(n=>nums(s).includes(n)));
      const months = ['jan','feb','mar','apr','may','jun','jul','aug','sep','oct','nov','dec'];
      const hasMonth = controls.some(s=>months.every(m=>[...s.options].some(o=>o.text.trim().toLowerCase().slice(0,3)===m)) || (nums(s).length===12 && Array.from({length:12},(_,i)=>i+1).every(n=>nums(s).includes(n))));
      return /bhav/i.test(location.pathname) && hasYear && hasDay && hasMonth;
    }"""
    try:
        page.wait_for_function(script, arg=target.year, timeout=60_000)
    finally:
        state = page.evaluate(
            """() => ({url:location.href,title:document.title,controls:[...document.querySelectorAll('select')].map(s=>({id:s.id,name:s.name,visible:!!(s.offsetWidth||s.offsetHeight||s.getClientRects().length),options:[...s.options].map(o=>({text:o.text,value:o.value}))}))})"""
        )
        (out / "navigation_state.json").write_text(json.dumps(state, indent=2))
        (out / "date_controls.json").write_text(json.dumps(state["controls"], indent=2))
    return date_controls(state["controls"], target)


def collect(
    candidates: list[date] | None,
    out: Path,
    now: datetime | None = None,
    explicit: str | None = None,
    manifest: dict[str, Any] | None = None,
) -> dict[str, Any]:
    from playwright.sync_api import TimeoutError as BrowserTimeout, sync_playwright

    blocked: list[int] = []
    manifest = manifest if manifest is not None else {}
    headless_mode = os.getenv("PLAYWRIGHT_HEADLESS", "false").lower() == "true"

    with sync_playwright() as p:
        browser = p.chromium.launch(
            headless=headless_mode,
            args=["--disable-blink-features=AutomationControlled", "--no-sandbox", "--disable-dev-shm-usage"],
        )
        try:
            context = browser.new_context(accept_downloads=True)
            if candidates is None:
                from titan.ingest.bse_data import collect_one

                assert now is not None
                result = collect_one(context, "calendar", now.date().isoformat(), out)
                rollover = result.get("calendar_rollover")
                if result["status"] == "NEXT_YEAR_TABLE_ONLY" and rollover:
                    if rollover["requested_date"] != now.date().isoformat():
                        raise Unavailable("Calendar rollover belongs to a different run date")
                elif result["status"] != "VALIDATED_DATED_RECORDS" or rollover:
                    raise Unavailable(
                        "Official BSE calendar retrieval/validation failed: " + str(result.get("error"))
                    )
                rows = json.loads((out / "calendar" / "equity_holidays.json").read_text())
                holidays = {date.fromisoformat(x["date"]) for x in rows}
                if not holidays:
                    raise Unavailable("Empty annual holiday calendar")
                notices = result.get("special_session_notices", [])
                special: set[date] = set()
                for notice in notices:
                    match = re.search(r"([A-Z][a-z]+ \d{1,2}, \d{4})", notice)
                    if "Muhurat Trading" in notice and match:
                        special.add(datetime.strptime(match.group(1), "%B %d, %Y").date())
                manifest["calendar_evidence"] = {
                    "source": result["source_url"],
                    "rows": len(rows),
                    "special_session_notices": notices,
                }
                years = {d.year for d in holidays}
                cal_dir = Path(__file__).resolve().parents[1] / "calendars"
                if rollover:
                    # Keep observed dates in their actual year. Only the reviewed
                    # prior-year snapshot can determine this run's candidate.
                    manifest["calendar_evidence"]["rollover"] = rollover
                    holidays = set(map(date.fromisoformat, rollover["requested_holidays"]))
                    special = set(map(date.fromisoformat, rollover["special_sessions"]))
                    _apply_pending_sessions(rollover, holidays, special)
                    years = {now.date().year}
                elif cal_dir.exists():
                    for file in cal_dir.glob("*.json"):
                        saved = json.loads(file.read_text())
                        _apply_pending_sessions(saved, holidays, special)
                        if saved["year"] in years:
                            continue
                        holidays.update(date.fromisoformat(x) for x in saved["holidays"])
                        special.update(date.fromisoformat(x) for x in saved.get("special_sessions", []))
                        years.add(saved["year"])
                candidates = targets(now, explicit, holidays, years, special)
                manifest["calendar_status"] = (
                    "OFFICIAL_CALENDAR; FINAL_FILE_REQUIRED; SPECIAL_SESSION_HOURS_NOT_INFERRED"
                )
                manifest["requested_dates"] = [d.isoformat() for d in candidates]

            page = context.new_page()
            page.set_default_timeout(30_000)

            def response_seen(response: Any) -> None:
                host = urlparse(response.url).hostname or ""
                if (host == "bseindia.com" or host.endswith(".bseindia.com")) and response.status in (
                    401,
                    403,
                    429,
                ):
                    blocked.append(response.status)

            page.on("response", response_seen)

            def check() -> None:
                body = page.locator("body").inner_text()
                if blocked or re.search(
                    r"access denied|verify you are human|captcha|request blocked", body, re.I
                ):
                    raise Blocked(f"Access restriction; stop without retry. HTTP={blocked}")

            page.goto("https://www.bseindia.com", wait_until="domcontentloaded")
            check()
            _click_markets(page)
            check()
            equity_url = _click_equity(page)
            check()
            _click_bhav_copy(page, equity_url)
            check()
            if page.url != _BHAV_COPY:
                raise RuntimeError("Unexpected BSE Bhav Copy landing page")

            for target in candidates:
                try:
                    choices = wait_for_date_form(page, target, out)
                except BrowserTimeout:
                    check()
                    raise RuntimeError(
                        "BHAVCOPY_FORM_NOT_READY: navigation/date form unavailable; see navigation_state.json"
                    )
                check()
                for role in ["year", "month", "day"]:
                    index, value = choices[role]
                    page.locator("select").nth(index).select_option(value=value)
                page.locator("#Submit, input[value='Submit'], button:has-text('Submit')").first.click()
                token = "BhavCopy_BSE_CM_0_0_0_" + target.strftime("%Y%m%d") + "_F_0000"
                try:
                    page.wait_for_function(
                        """token => [...document.querySelectorAll('a[href]')].some(a => a.href.toLowerCase().includes(token.toLowerCase())) || /no (?:records|data|file).*?(?:found|available)|access denied|captcha/i.test(document.body.innerText)""",
                        arg=token,
                    )
                except BrowserTimeout:
                    check()
                    raise RuntimeError("No confirmed report/no-data response; inspect BSE page layout")
                check()
                links = page.locator("a[href]")
                matches_by_url: dict[str, Any] = {}
                for i in range(links.count()):
                    link = links.nth(i)
                    href = link.evaluate("(a) => a.href")
                    if matching_url(href, target) and link.is_visible():
                        matches_by_url.setdefault(href, link)
                matches = list(matches_by_url.values())
                if not matches:
                    continue
                if len(matches) != 1:
                    raise ValueError("Ambiguous report links")
                source = matches[0].evaluate("(a) => a.href")
                with page.expect_download(timeout=60_000) as event:
                    matches[0].click()
                download = event.value
                if download.failure():
                    check()
                    raise RuntimeError("Browser download failed")
                temp = out / "download.part"
                try:
                    download.save_as(temp)
                    if temp.stat().st_size > MAX_BYTES:
                        raise ValueError("Oversized download")
                    payload, info = validate(temp.read_bytes(), target)
                finally:
                    temp.unlink(missing_ok=True)
                filename = "BhavCopy_BSE_CM_0_0_0_" + target.strftime("%Y%m%d") + "_F_0000.csv"
                (out / filename).write_bytes(payload)
                return dict(info, filename=filename, source_url=source)
            raise Unavailable("No published file found for the requested date range")
        finally:
            browser.close()


def run_bse_bhavcopy_ingest(
    *,
    explicit_date: str | None = None,
    now_ist: datetime | None = None,
    output_dir: Path = Path("data_local/staging/bse_bhavcopy"),
    watermark_ledger: WatermarkLedger | None = None,
    coverage_builder: NineRouteCoverageBuilder | None = None,
    allow_nonempty: bool = True,
) -> dict[str, Any]:
    """Programmatic SOP V3.0 entrypoint for exact-date BSE UDiFF Bhavcopy acquisition."""
    output_dir.mkdir(parents=True, exist_ok=True)
    if not allow_nonempty and any(output_dir.iterdir()):
        raise ValueError("Output directory must be empty; use a new run directory")

    started = datetime.now(IST)
    clock = (now_ist or started).astimezone(IST)
    manifest: dict[str, Any] = {
        "started_at": started.isoformat(),
        "status": "STARTED",
        "calendar_status": "VERIFY_IN_SOP_TASK",
        "date_policy": "Before 19:00 IST previous completed session; at/after 19:00 latest eligible session; explicit date overrides",
    }

    try:
        manifest.update(collect(None, output_dir, now=clock, explicit=explicit_date, manifest=manifest))
        manifest["status"] = "VALIDATED_DOWNLOAD"
    except Blocked as e:
        manifest.update(status="ACCESS_BLOCKED", error=str(e))
    except Unavailable as e:
        manifest.update(status="NOT_PUBLISHED_OR_NO_SESSION", error=str(e))
    except Exception as e:
        manifest.update(status="FAILED", error=f"{type(e).__name__}: {e}")

    finished_ist = datetime.now(IST).isoformat()
    manifest["finished_at"] = finished_ist
    (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")

    is_valid = manifest["status"] == "VALIDATED_DOWNLOAD"
    r_status = RouteStatus.DONE if is_valid else RouteStatus.UNAVAILABLE

    if watermark_ledger:
        watermark_ledger.record_attempt(
            "BSE_BHAVCOPY_EOD",
            status=r_status,
            new_covered_through_ist=finished_ist if is_valid else None,
            overlap_minutes=30,
            attempted_at_ist=finished_ist,
        )
    if coverage_builder:
        coverage_builder.record_route(
            1,
            status=r_status,
            source=f"BSE UDiFF Bhavcopy ({manifest['status']})",
        )
        coverage_builder.record_route(
            2,
            status=r_status,
            source=f"BSE UDiFF Bhavcopy ({manifest['status']})",
        )
        coverage_builder.record_route(
            4,
            status=r_status,
            source=f"BSE UDiFF Bhavcopy OHLC ({manifest['status']})",
        )

    return manifest


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", help="Explicit YYYY-MM-DD; otherwise India-time mode")
    parser.add_argument("--output", type=Path, default=Path("output"))
    args = parser.parse_args()
    manifest = run_bse_bhavcopy_ingest(
        explicit_date=args.date,
        output_dir=args.output,
        allow_nonempty=False,
    )
    print(json.dumps(manifest, indent=2))
    status = manifest["status"]
    if status == "VALIDATED_DOWNLOAD":
        return 0
    if status == "NOT_PUBLISHED_OR_NO_SESSION":
        return 2
    if status == "ACCESS_BLOCKED":
        return 3
    return 1


if __name__ == "__main__":
    sys.exit(main())
