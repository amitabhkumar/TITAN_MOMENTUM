"""TITAN MOMENTUM SOP V3.0 (Rev 1) — NSE Reference Data Fetcher (SOP-03, SOP-04, SOP-05, SOP-08).

Acquires and stages locally:
1. EQUITY_L.csv            (NSE master equity & ISIN list)
2. symbol_sector_map.csv   (18 NSE sectoral index constituents -> exact index_name in ind_close_all)
3. etf_list_DDMMYYYY.csv   (Official NSE ETF exclusion list)
4. ca_feed_DDMMYYYY.csv    (NSE corporate actions with verified split/bonus price_factor & rights review flag)

Each fetch is isolated so partial upstream throttling never blocks remaining feeds.
"""
from __future__ import annotations

from contextlib import contextmanager
import csv
import hashlib
import io
import json
import os
import re
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable
from zoneinfo import ZoneInfo

import requests

from titan.common.nse_sources import WEB_ORIGIN, CA_PATH
from titan.features.universe import UniverseRegistry
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.ingest.nse_reports import check_nse_access
from titan.ingest.nse_stop import denied
from titan.ledger.watermarks import WatermarkLedger
from titan.schemas.sop_v3_models import RouteStatus

IST = ZoneInfo("Asia/Kolkata")

NSE_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36"
    ),
    "Accept": "text/csv,application/json,text/plain,*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/",
}

# Exact (slug, exact index_name in ind_close_all_*.csv) pairs
SECTOR_INDICES: list[tuple[str, str]] = [
    ("niftyauto", "Nifty Auto"),
    ("niftybank", "Nifty Bank"),
    ("niftyfinancialservices", "Nifty Financial Services"),
    ("niftyfmcg", "Nifty FMCG"),
    ("niftyit", "Nifty IT"),
    ("niftymedia", "Nifty Media"),
    ("niftymetal", "Nifty Metal"),
    ("niftypharma", "Nifty Pharma"),
    ("niftypsubank", "Nifty PSU Bank"),
    ("niftyprivatebank", "Nifty Private Bank"),
    ("niftyrealty", "Nifty Realty"),
    ("niftyhealthcare", "Nifty Healthcare Index"),
    ("niftyconsumerdurables", "Nifty Consumer Durables"),
    ("niftyoilgas", "Nifty Oil & Gas"),
    ("niftyenergy", "Nifty Energy"),
    ("niftyinfra", "Nifty Infrastructure"),
    ("niftycommodities", "Nifty Commodities"),
    ("niftypse", "Nifty PSE"),
]

# The Index Constituent links published on the two official sector index pages.
SECTOR_CONSTITUENT_URLS = {
    "niftyfinancialservices": "https://www.niftyindices.com/IndexConstituent/ind_niftyfinancelist.csv",
    "niftyprivatebank": "https://www.niftyindices.com/IndexConstituent/ind_nifty_privatebanklist.csv",
}

UploaderFn = Callable[[str, bytes, str], str]


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _dicts_to_csv_bytes(rows: list[dict[str, Any]], fieldnames: list[str]) -> bytes:
    buf = io.StringIO(newline="")
    writer = csv.DictWriter(buf, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8")


def _parse_ex_date(raw: str) -> str | None:
    s = raw.strip()
    if not s or s == "-":
        return None
    for fmt in ("%d-%b-%Y", "%d-%m-%Y", "%Y-%m-%d", "%d/%m/%Y", "%d %b %Y", "%d-%B-%Y"):
        try:
            return datetime.strptime(s, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


class _PlaywrightResponse:
    """Minimal requests.Response-compatible wrapper around Playwright APIResponse."""

    def __init__(self, status_code: int, content: bytes, url: str) -> None:
        self.status_code = status_code
        self.content = content
        self.url = url

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(
                f"{self.status_code} Client Error for url: {self.url}",
                response=self,  # type: ignore[arg-type]
            )

    def json(self) -> Any:
        return json.loads(self.content.decode("utf-8"))


class _PlaywrightContextSession:
    """Adapter exposing .get() backed by an Akamai-warmed Playwright BrowserContext."""

    morning_session: str | None = None
    weekly_session: str | None = None

    def __init__(self, context: Any) -> None:
        self._context = context

    def get(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        timeout: float = 30,
    ) -> _PlaywrightResponse:
        if url.startswith((WEB_ORIGIN + "/api/etf", WEB_ORIGIN + CA_PATH)):
            from titan.ingest.reference_browser import visible_response
            if self.weekly_session and url == WEB_ORIGIN + "/api/etf":
                received, body = visible_response(self._context, url, weekly_session=self.weekly_session)
            elif self.morning_session and url == WEB_ORIGIN + "/api/etf":
                received, body = visible_response(self._context, url, morning_session=self.morning_session)
            else:
                received, body = visible_response(self._context, url)
            return _PlaywrightResponse(200, body, received)
        # Preserve Chromium's native User-Agent / sec-ch-ua headers so Akamai _abck cookies match
        merged = {
            k: v
            for k, v in NSE_HEADERS.items()
            if k.lower() != "user-agent"
        }
        if headers:
            for k, v in headers.items():
                if k.lower() != "user-agent":
                    merged[k] = v
        resp = self._context.request.get(url, headers=merged, timeout=int(timeout * 1000))
        return _PlaywrightResponse(
            status_code=int(resp.status),
            content=bytes(resp.body()),
            url=url,
        )


def make_nse_session() -> requests.Session:
    sess = requests.Session()
    sess.headers.update(NSE_HEADERS)
    try:
        sess.get("https://www.nseindia.com/", timeout=20)
    except Exception:
        pass
    return sess


@contextmanager
def _open_live_nse_session() -> Any:
    """A single visible browser session. Do not replay requests outside the browser."""
    from playwright.sync_api import sync_playwright
    with sync_playwright() as engine:
        browser = engine.chromium.launch(headless=False, args=["--no-sandbox", "--disable-dev-shm-usage"])
        try:
            context = browser.new_context()
            yield _PlaywrightContextSession(context)
        finally:
            browser.close()


def parse_ca_purpose(purpose: str) -> tuple[str, float | None, bool]:
    """Return (ca_type, price_factor, needs_manual_review).

    Split (F_old -> F_new): price_factor = F_new / F_old  (e.g. Rs 10 -> Rs 1 = 0.1)
    Bonus (a:b = a new for b held): price_factor = b / (a + b) (e.g. 1:1 = 0.5)
    Rights: flagged needs_manual_review=True (never silently adjusted).
    """
    p = str(purpose or "").strip()
    pl = p.lower()

    # Ratios for preference shares/debentures or composite schemes do not rebase ordinary shares.
    if re.search(r"\b(?:de[- ]?merger|amalgamation|scheme of arrangement|capital reduction|"
                 r"reduction of (?:share )?capital|consolidation of (?:equity )?shares|"
                 r"special dividend|preference shares?|ncrps|ocrps|ccps|debentures?|warrants?)\b", pl):
        return ("capital_action", None, True)

    if "rights" in pl:
        return ("rights", None, True)

    if "split" in pl or "sub-division" in pl or "sub division" in pl:
        m = re.search(
            r"from\s*(?:rs\.?|re\.?|inr)?\s*(\d+(?:\.\d+)?)\s*/?-?.*?to\s*(?:rs\.?|re\.?|inr)?\s*(\d+(?:\.\d+)?)",
            pl,
        )
        if m:
            f_old, f_new = float(m.group(1)), float(m.group(2))
            if f_old > 0 and f_new > 0 and f_new != f_old:
                return ("split", round(f_new / f_old, 8), False)
        return ("split", None, True)

    if "bonus" in pl:
        m = re.search(r"(\d+(?:\.\d+)?)\s*:\s*(\d+(?:\.\d+)?)", pl)
        if m:
            a, b = float(m.group(1)), float(m.group(2))
            if (a + b) > 0:
                return ("bonus", round(b / (a + b), 8), False)
        return ("bonus", None, True)

    return ("other", None, False)


def fetch_equity_l(
    sess: requests.Session,
    output_dir: Path,
    *,
    uploader: UploaderFn | None = None,
) -> dict[str, Any]:
    url = "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv"
    r = sess.get(url, headers=NSE_HEADERS, timeout=30)
    check_nse_access(url, getattr(r, "status_code", None))
    r.raise_for_status()
    raw = r.content
    rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))
    if not rows:
        raise RuntimeError("EQUITY_L.csv returned 0 rows.")

    out_path = output_dir / "EQUITY_L.csv"
    out_path.write_bytes(raw)
    result: dict[str, Any] = {
        "status": "ok",
        "file": "EQUITY_L.csv",
        "path": str(out_path),
        "rows": len(rows),
        "sha256": _sha256(raw),
        "source_url": url,
    }
    if uploader:
        result["remote_id"] = uploader("EQUITY_L.csv", raw, "text/csv")
    return result


def fetch_symbol_sector_map(
    sess: requests.Session,
    output_dir: Path,
    today_iso: str,
    *,
    uploader: UploaderFn | None = None,
) -> dict[str, Any]:
    rows: list[dict[str, Any]] = []
    seen_symbols: set[str] = set()
    memberships = set()
    loaded_indices: list[str] = []
    failed_indices: list[str] = []

    nse_denied = False
    for slug, index_name in SECTOR_INDICES:
        url = SECTOR_CONSTITUENT_URLS.get(
            slug, f"https://nsearchives.nseindia.com/content/indices/ind_{slug}list.csv",
        )
        try:
            r = sess.get(url, headers=NSE_HEADERS, timeout=20)
            check_nse_access(url, r.status_code)
            if r.status_code != 200 or not r.content:
                failed_indices.append(f"{index_name} (HTTP {r.status_code})")
                continue
            reader = csv.DictReader(io.StringIO(r.content.decode("utf-8-sig")))
            raw_fields = reader.fieldnames or []
            norm_map = {
                re.sub(r"[^A-Z0-9]+", "_", str(c).strip().upper()).strip("_"): c
                for c in raw_fields
            }
            sym_col = norm_map.get("SYMBOL")
            isin_col = (
                norm_map.get("ISIN_CODE")
                or norm_map.get("ISIN")
                or norm_map.get("ISIN_NUMBER")
            )
            if not sym_col:
                failed_indices.append(f"{index_name} (no SYMBOL col)")
                continue
            has_members = False
            for rec in reader:
                sym = str(rec.get(sym_col) or "").strip().upper()
                if not sym or sym == "NAN":
                    continue
                has_members = True
                isin = str(rec.get(isin_col) or "").strip().upper() if isin_col else ""
                key = (sym, isin, index_name)
                if key in memberships:
                    continue
                memberships.add(key)
                seen_symbols.add(sym)
                rows.append(
                    {
                        "symbol": sym,
                        "isin": str(rec.get(isin_col) or "").strip().upper() if isin_col else "",
                        "sector_index_name": index_name,
                        "sector_effective_date": today_iso,
                        "source_url": url,
                    }
                )
            if has_members:
                loaded_indices.append(index_name)
            else:
                failed_indices.append(f"{index_name} (no constituent symbols)")
        except Exception as exc:
            failed_indices.append(f"{index_name} ({exc})")
            if denied({"error": f"{type(exc).__name__}: {exc}"}):
                nse_denied = True
                break

    if not rows:
        raise RuntimeError(f"No sector constituent CSVs loaded. Failures: {failed_indices}")

    fieldnames = ["symbol", "isin", "sector_index_name", "sector_effective_date", "source_url"]
    raw = _dicts_to_csv_bytes(rows, fieldnames)
    out_path = output_dir / "symbol_sector_map.csv"
    out_path.write_bytes(raw)
    result: dict[str, Any] = {
        "status": "partial" if failed_indices else "ok",
        **({"nse_denied": True} if nse_denied else {}),
        "file": "symbol_sector_map.csv",
        "path": str(out_path),
        "unique_symbols": len(seen_symbols),
        "constituent_rows": len(rows),
        "indices_loaded": len(loaded_indices),
        "indices_expected": len(SECTOR_INDICES),
        "indices_failed": failed_indices,
        "sha256": _sha256(raw),
    }
    if uploader:
        result["remote_id"] = uploader("symbol_sector_map.csv", raw, "text/csv")
    return result


def fetch_etf_list(
    sess: requests.Session,
    output_dir: Path,
    ddmmyyyy: str,
    *,
    uploader: UploaderFn | None = None,
) -> dict[str, Any]:
    live = isinstance(sess, _PlaywrightContextSession)
    url = WEB_ORIGIN + "/api/etf" if live else "https://www.nseindia.com/api/etf"
    r = sess.get(url, timeout=30)
    check_nse_access(url, getattr(r, "status_code", None))
    r.raise_for_status()
    payload = r.json()
    if live:
        url = r.url
    data = payload.get("data", []) if isinstance(payload, dict) else []
    rows: list[dict[str, str]] = []
    seen: set[str] = set()
    for item in data:
        sym = str(item.get("symbol") or "").strip().upper()
        if sym and sym not in seen:
            seen.add(sym)
            rows.append(
                {
                    "SYMBOL": sym,
                    "UNDERLYING_SYMBOL": str(item.get("assets") or "").strip(),
                    "SECURITY_NAME": str((item.get("meta") or {}).get("companyName") or "").strip(),
                }
            )
    if not rows:
        raise RuntimeError("NSE /api/etf returned 0 rows.")

    prior = live and payload.get("edition_scope") == "PRIOR_CLOSE_EXCLUSIONS_ONLY"
    if prior:
        ddmmyyyy = datetime.fromisoformat(payload["as_of"]).strftime("%d%m%Y")
    fname = f"etf_list_{ddmmyyyy}.csv"
    raw = _dicts_to_csv_bytes(rows, ["SYMBOL", "UNDERLYING_SYMBOL", "SECURITY_NAME"])
    out_path = output_dir / fname
    out_path.write_bytes(raw)
    result: dict[str, Any] = {
        "status": "ok",
        "file": fname,
        "path": str(out_path),
        "rows": len(rows),
        "sha256": _sha256(raw),
        "source_url": url,
    }
    if live and isinstance(payload, dict) and "as_of" in payload:
        result.update(as_of=payload["as_of"], raw_count=payload["raw_count"],
                      edition_scope=payload.get("edition_scope", "SAME_DAY"))
    if uploader:
        result["remote_id"] = uploader(fname, raw, "text/csv")
    return result


def fetch_ca_feed(
    sess: requests.Session,
    output_dir: Path,
    ddmmyyyy: str,
    now_ist: datetime,
    *,
    uploader: UploaderFn | None = None,
) -> dict[str, Any]:
    live = isinstance(sess, _PlaywrightContextSession)
    from_dt = (now_ist - timedelta(days=100)).strftime("%d-%m-%Y")
    to_dt = (now_ist + timedelta(days=14)).strftime("%d-%m-%Y")
    url = (
        f"https://www.nseindia.com/api/corporates-corporateActions"
        f"?index=equities&from_date={from_dt}&to_date={to_dt}"
    )
    if live:
        url = WEB_ORIGIN + CA_PATH + url[url.index("?"):]
    r = sess.get(url, timeout=30)
    check_nse_access(url, getattr(r, "status_code", None))
    r.raise_for_status()
    if live:
        url = r.url
    items = r.json()
    if not isinstance(items, list) or (live and not items):
        raise RuntimeError("Unexpected NSE corporateActions response format.")

    rows: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str, str]] = set()
    for it in items:
        sym = str(it.get("symbol") or "").strip().upper()
        ex_raw = str(it.get("exDate") or "").strip()
        purpose = str(it.get("subject") or it.get("purpose") or "").strip()
        if not ex_raw or ex_raw == "-":
            continue
        if live and (not sym or not purpose or not _parse_ex_date(ex_raw)):
            raise ValueError("Incomplete record in NSE equity actions")
        if live and not ((now_ist.date() - timedelta(days=100)).isoformat() <= _parse_ex_date(ex_raw)
                         <= (now_ist.date() + timedelta(days=14)).isoformat()):
            raise ValueError("NSE action outside requested window")
        if not sym:
            continue
        ca_type, factor, manual_rev = parse_ca_purpose(purpose)
        if ca_type == "other":
            continue
        ex_iso = _parse_ex_date(ex_raw)
        if not ex_iso:
            continue
        dedup_key = (sym, ex_iso, ca_type)
        if dedup_key in seen_keys:
            continue
        seen_keys.add(dedup_key)
        rows.append(
            {
                "symbol": sym,
                "isin": str(it.get("isin") or "").strip().upper(),
                "ex_date": ex_iso,
                "purpose": purpose,
                "price_factor": "" if factor is None else factor,
                "ca_type": ca_type,
                "needs_manual_review": manual_rev,
                "source_url": url,
            }
        )

    if live and not rows:
        raise ValueError("No supported corporate actions in reference window")
    fname = f"ca_feed_{ddmmyyyy}.csv"
    fieldnames = [
        "symbol",
        "isin",
        "ex_date",
        "purpose",
        "price_factor",
        "ca_type",
        "needs_manual_review",
        "source_url",
    ]
    raw = _dicts_to_csv_bytes(rows, fieldnames)
    out_path = output_dir / fname
    out_path.write_bytes(raw)
    auto_adjustable = sum(1 for row in rows if not row["needs_manual_review"])
    result: dict[str, Any] = {
        "status": "ok",
        "file": fname,
        "path": str(out_path),
        "events_total": len(rows),
        "auto_adjustable": auto_adjustable,
        "manual_review_required": len(rows) - auto_adjustable,
        "sha256": _sha256(raw),
        "source_url": url,
    }
    if uploader:
        result["remote_id"] = uploader(fname, raw, "text/csv")
    return result


def populate_universe_from_equity_l(
    equity_l_bytes: bytes,
    registry: UniverseRegistry | None = None,
    *,
    etf_symbols: set[str] | None = None,
    bse_known_isins: set[str] | None = None,
) -> UniverseRegistry:
    """SOP-05: Populate NSE ordinary equities from EQUITY_L.csv while excluding verified ETFs."""
    reg = registry or UniverseRegistry()
    excluded_syms = {s.strip().upper() for s in (etf_symbols or set())}
    bse_isins = {i.strip().upper() for i in (bse_known_isins or set())}

    reader = csv.DictReader(io.StringIO(equity_l_bytes.decode("utf-8-sig")))
    for raw in reader:
        row = {k.strip().upper(): (v or "").strip() for k, v in raw.items() if k is not None}
        symbol = row.get("SYMBOL", "").upper()
        series = row.get("SERIES", "EQ").upper()
        isin = (row.get("ISIN NUMBER") or row.get("ISIN") or "").upper()
        name = row.get("NAME OF COMPANY") or symbol
        if not symbol or not isin or symbol in excluded_syms:
            continue
        reg.register_listing(
            issuer_name=name,
            exchange="NSE",
            ticker=symbol,
            series=series,
            isin=isin,
            has_nse_listing=True,
            has_bse_listing=(isin in bse_isins),
        )
    return reg


def run_reference_data_ingest(
    *,
    morning_session: str | None = None,
    weekly_session: str | None = None,
    now_ist: datetime | None = None,
    output_dir: Path = Path("data_local/staging/reference_data"),
    session: requests.Session | None = None,
    uploader: UploaderFn | None = None,
    watermark_ledger: WatermarkLedger | None = None,
    coverage_builder: NineRouteCoverageBuilder | None = None,
) -> dict[str, Any]:
    """
    Execute all 4 isolated NSE reference fetches, recording fail-closed SOP-03 watermarks
    and SOP-04 Route 5 / Route 8 coverage without requiring external cloud storage.
    """
    clock = (now_ist or datetime.now(IST)).astimezone(IST)
    today_iso = clock.strftime("%Y-%m-%d")
    ddmmyyyy = clock.strftime("%d%m%Y")
    output_dir.mkdir(parents=True, exist_ok=True)

    results: dict[str, Any] = {
        "generated_at_ist": clock.isoformat(),
        "fetches": {},
    }

    feed_map = {
        "equity_l": "NSE_EQUITY_L_MASTER",
        "symbol_sector_map": "NSE_SECTOR_MAP",
        "etf_list": "NSE_ETF_EXCLUSION_LIST",
        "ca_feed": "NSE_CORPORATE_ACTIONS",
    }

    @contextmanager
    def _session_scope() -> Any:
        if session is not None:
            yield session
        else:
            with _open_live_nse_session() as live_sess:
                if morning_session and morning_session == today_iso:
                    live_sess.morning_session = morning_session
                if weekly_session and weekly_session == today_iso and not morning_session:
                    live_sess.weekly_session = weekly_session
                yield live_sess

    with _session_scope() as sess:
        tasks: list[tuple[str, Callable[[], dict[str, Any]]]] = [
            ("equity_l", lambda: fetch_equity_l(sess, output_dir, uploader=uploader)),
            ("symbol_sector_map", lambda: fetch_symbol_sector_map(sess, output_dir, today_iso, uploader=uploader)),
            ("etf_list", lambda: fetch_etf_list(sess, output_dir, ddmmyyyy, uploader=uploader)),
            ("ca_feed", lambda: fetch_ca_feed(sess, output_dir, ddmmyyyy, clock, uploader=uploader)),
        ]

        stopped_by = None
        for name, fn in tasks:
            if stopped_by:
                results["fetches"][name] = dict(status="BLOCKED_PRIOR_NSE_DENIAL",
                                                blocked_by=stopped_by, network_attempted=False)
                continue
            try:
                res = fn()
            except Exception as exc:
                res = {"status": "failed", "error": f"{type(exc).__name__}: {exc}"}
            if session is None and name in ("etf_list", "ca_feed"):
                res["method"] = "NSE_VISIBLE_PAGE"
            if denied(res):
                stopped_by = name
                results["nse_denied"] = True
            results["fetches"][name] = res

            finished_ist = datetime.now(IST).isoformat()
            if watermark_ledger:
                feed_status = {"ok": RouteStatus.DONE, "partial": RouteStatus.PARTIAL}.get(
                    res.get("status"), RouteStatus.UNAVAILABLE
                )
                watermark_ledger.record_attempt(
                    feed_map[name],
                    status=feed_status,
                    new_covered_through_ist=(res.get("as_of", finished_ist) if name == "etf_list"
                                             else finished_ist) if feed_status == RouteStatus.DONE else None,
                    overlap_minutes=30,
                    attempted_at_ist=finished_ist,
                )

    if coverage_builder:
        ca_info = results["fetches"].get("ca_feed", {})
        sec_info = results["fetches"].get("symbol_sector_map", {})
        eq_info = results["fetches"].get("equity_l", {})
        ca_ok = ca_info.get("status") == "ok"
        sec_rows = int(sec_info.get("unique_symbols") or 0)
        eq_rows = int(eq_info.get("rows") or 0)
        cov_str = (
            f"{sec_rows}/{eq_rows} ({100.0 * sec_rows / eq_rows:.2f}%)"
            if eq_rows > 0
            else f"{sec_rows} rows"
        )
        coverage_builder.record_route(
            9,
            status=RouteStatus.DONE if ca_ok else RouteStatus.UNAVAILABLE,
            source=f"NSE Corporate Actions ({ca_info.get('status', 'missing')})",
        )
        coverage_builder.record_route(
            8,
            status=RouteStatus.PARTIAL if sec_rows else RouteStatus.UNAVAILABLE,
            source=f"NSE Sector Constituents ({sec_info.get('status', 'missing')}, {cov_str} downloaded before identity checks, global/index cues pending)",
        )

    statuses = {v["status"] for v in results["fetches"].values()}
    results["status"] = "COMPLETE" if statuses == {"ok"} else ("PARTIAL" if statuses & {"ok", "partial"} else "FAILED")
    (output_dir / "fetch_reference_data_summary.json").write_text(
        json.dumps(results, indent=2) + "\n", encoding="utf-8"
    )
    return results


def main() -> None:
    res = run_reference_data_ingest()
    print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
