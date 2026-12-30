"""NSE All Reports: REG1, security master, and price-band acquisition (SOP-03, SOP-04, SOP-11)."""
from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import logging
import os
import re
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

from titan.features.restrictions import TFT_SERIES_BY_EXCHANGE
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.ingest.nse_stop import DENIAL_CODES, denied
from titan.ingest.nse_access import decode_master, official_url, reconcile
from titan.ledger.watermarks import WatermarkLedger
from titan.schemas.sop_v3_models import AccessLabel, AccessStatus, RouteStatus

logger = logging.getLogger("titan.ingest.nse_reports")

IST = ZoneInfo("Asia/Kolkata")
PAGE = "https://www.nseindia.com/all-reports"
PATTERN = re.compile(
    r"^(REG1_IND\d{6}|sec_list_\d{8}|eq_band_changes_\d{8}|sme_bands_complete_\d{8})\.csv$"
)

# Official equity calendar sources reviewed 2026-12-26. Fail closed outside coverage.
CALENDAR_SOURCES = [
    "https://nsearchives.nseindia.com/content/circulars/CMTR71775.pdf",
    "https://www.nseindia.com/resources/exchange-communication-holidays?apiversion=v2",
    "https://nsearchives.nseindia.com/content/circulars/CMTR72349.pdf",
    "https://nsearchives.nseindia.com/content/circulars/CMTR76941.pdf",
    "https://nsearchives.nseindia.in/content/circulars/CMTR78111.pdf",
]
from titan.common.calendar_gate import DEFAULT_CALENDAR_DIR, load_exchange_calendar

_CAL_HOLIDAYS, _CAL_SPECIAL, _ = load_exchange_calendar(DEFAULT_CALENDAR_DIR)
HOLIDAYS = set(_CAL_HOLIDAYS.keys())
SPECIAL = set(_CAL_SPECIAL)

REG1_DEFINITION_SOURCE = "https://nsearchives.nseindia.com/content/circulars/SURV76993.zip"
REG1_EFFECTIVE_SOURCE = "https://nsearchives.nseindia.com/content/circulars/SURV67801.pdf#page=81"
PRICE_HISTORY_SOURCE = "https://www.nseindia.com/reports/price-band-changes"
GSM_RULE_SOURCE = "https://nsearchives.nseindia.com//web/mediaattachment/2026-06/FAQs_-_Graded_Surveillance_Measure_GSM_Version_1.1_20260612125858.pdf"
ESM_RULE_SOURCE = "https://nsearchives.nseindia.com/content/circulars/SURV69315.pdf"

# Annexure pages 1-2. Per-field REG1 codes (NOT REG_IND composite codes).
REG1_MAPS: dict[str, dict[str, str]] = {
    "Status": {"A": "Active", "S": "Suspended", "I": "Inactive"},
    "GSM": {
        "100": "Not applicable",
        "0": "GSM identified",
        **{str(n): "GSM stage " + str(n) for n in (1, 2, 3, 4, 6)},
    },
    "Long_Term_Additional_Surveillance_Measure (Long Term ASM)": {
        "100": "Not under LTASM",
        **{str(n): "LTASM stage " + str(n) for n in (1, 2, 3, 4)},
    },
    "Short_Term_Additional_Surveillance_Measure (Short Term ASM)": {
        "100": "Not under STASM",
        "1": "STASM stage 1",
        "2": "STASM stage 2",
    },
    "ESM": {"100": "Not applicable", "1": "ESM stage 1", "2": "ESM stage 2"},
    "Cautionary Alert Message for International ETF": {
        "100": "Not under this category",
        "1": "International ETF may trade away from NAV",
    },
}

REG1_MAPS.update(
    {
        "Nse Exclusive": {"Y": "NSE exclusive", "N": "Not NSE exclusive"},
        "Unsolicited_SMS": {
            "100": "Not under SMS",
            "0": "Information list",
            "1": "Current watchlist",
        },
        "Insolvency_Resolution_Process(IRP)": {
            "100": "Not under IRP",
            "0": "Corporate disclosure received",
            "1": "IBC stage I",
            "2": "IBC stage II",
        },
        "Default": {
            "100": "Not under default disclosure",
            "0": "Default disclosure",
            "1": "Default surveillance measure",
        },
        "ICA": {
            "100": "Not under ICA",
            "0": "ICA identified",
            "1": "ICA surveillance measure",
        },
        "Social Media Platforms": {
            "100": "Not identified",
            "2": "Surveillance measure list",
        },
        "Pledge": {"100": "Not identified", "1": "Identified"},
        "Add-on_PB": {"100": "Not identified", "1": "Identified"},
        "Total Pledge": {"100": "Not identified", "1": "Identified"},
        "Loss making": {"100": "Not under category", "0": "Under category"},
        "The Overall encumbered share in the scrip is more than 50 Percent.": {
            "100": "Not under category",
            "0": "Under category",
        },
        "Under BZ/SZ Series": {"100": "Not under category", "0": "Under category"},
        "Company has failed to pay Annual listing fee": {
            "100": "Not under category",
            "0": "Under category",
        },
        "Derivative contracts in the scrip to be moved out of F and O": {
            "100": "Not under category",
            "0": "Under category",
        },
        "Scrip PE is greater than 50 (4 trailing quarters)": {
            "100": "Not under category",
            "0": "Under category",
        },
        "EPS in the scrip is zero (4 trailing quarters)": {
            "100": "Not under category",
            "0": "Under category",
        },
        "Less than 100 unique PAN traded in previous 30 days": {
            "100": "Not under category",
            "0": "Under category",
        },
        "Mandatory Market making period in SME scrip is over": {
            "100": "Not under category",
            "0": "Under category",
        },
        "SME scrip is not regularly traded": {
            "100": "Not under category",
            "0": "Under category",
        },
        "Close to Close price movement greater than 25perc in previous 5 trading days": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "Close to Close price movement greater than 40perc in previous 15 trading days": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "Close to Close price movement greater than 100perc in previous 60 trading Days": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "Close to Close price movement greater than 25perc in previous 15 Days": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "Close to Close price movement greater than 50perc in previous 1 month": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "Close to Close price movement greater than 90perc in previous 3 months": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "Close to Close price movement greater than 25perc in previous 1 month": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "Close to Close price movement greater than 50perc in previous 3 months": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "Close to Close price movement greater than 200perc in previous 365 Days": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "Close to Close price movement greater than 75perc in previous 6 months": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "Close to Close price movement greater than 100perc in previous 365 days": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "High low price variation greater than 75perc in previous 1 month": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "High low price variation greater than 150perc in previous 3 months": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "High low price variation greater than 75perc in previous 3 months": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "High low price variation greater than 300perc in previous 365 Days": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "High low price variation greater than 100perc in previous 6 months": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "High low price variation greater than 200perc in previous 365 Days": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
        "High low price variation greater than 150perc in previous 12 months": {
            "100": "Not flagged among selected criteria",
            "0": "Under category",
        },
    }
)


class NseAccessDenied(PermissionError):
    """NSE explicitly declined the request."""


def check_nse_access(url: str, status: int | None, title: str = "") -> None:
    if status in DENIAL_CODES or re.search(r"access denied|verify you are human|captcha|request blocked", str(title or ""), re.I):
        raise NseAccessDenied(f"NSE access denied: {url} (HTTP {status}, title={title!r})")


def is_session(d: date) -> bool:
    from titan.common.calendar_gate import _load_calendar_year_metadata

    covered_years, _provisional = _load_calendar_year_metadata()
    if d.year not in covered_years:
        raise ValueError("CALENDAR_COVERAGE_MISSING: " + str(d))
    return d.isoformat() in SPECIAL or (d.weekday() < 5 and d.isoformat() not in HOLIDAYS)


EOD_COLLECTION_TIME = time(20, 35)  # TITAN collection policy, not an exchange publication timestamp.


def select_date(now: datetime, explicit: str | None = None) -> tuple[date, str]:
    now = now.astimezone(IST)
    today = now.date()
    is_session(today)  # Even an explicit old date must not conceal expired coverage.
    if explicit:
        d = date.fromisoformat(explicit)
        if d > today or not is_session(d):
            raise ValueError("Requested date is future or not an eligible equity session")
    elif now.time() < time(16, 0):
        # Morning targets only the latest completed eligible session, with no EOD clock gate.
        d = today - timedelta(days=1)
        while not is_session(d):
            d -= timedelta(days=1)
        return d, "ELIGIBLE_FOR_SINGLE_ATTEMPT"
    elif is_session(today):
        d = today  # 16:30 records today's pending publication, never yesterday as final.
    else:
        d = today - timedelta(days=1) if is_session(today) else today
        while not is_session(d):
            d -= timedelta(days=1)
    return d, (
        "PENDING_PUBLICATION_WINDOW"
        if d == today and now.time() < EOD_COLLECTION_TIME
        else "ELIGIBLE_FOR_SINGLE_ATTEMPT"
    )


def next_session(report_date: date) -> date:
    d = report_date + timedelta(days=1)
    while not is_session(d):
        d += timedelta(days=1)
    return d


def verify_band_changes(
    payload: bytes, history: list[dict[str, Any]] | None, expected_date: date
) -> dict[str, Any]:
    if not isinstance(history, list):
        raise ValueError("Price-band history is not a list")
    records = list(csv.DictReader(io.StringIO(payload.decode("utf-8-sig"))))
    if not records:
        raise ValueError("Empty band changes")
    matches = []
    for raw in records:
        r = {k.strip().lower(): str(v).strip() for k, v in raw.items()}
        candidates = [
            h
            for h in history
            if h.get("symbol") == r.get("symbol")
            and str(h.get("fromPriceBand")) == r.get("from")
            and str(h.get("toPriceBand")) == r.get("to")
            and datetime.strptime(h["effectiveDate"], "%d-%b-%Y").date() == expected_date
        ]
        if len(candidates) != 1:
            raise ValueError(
                "Missing or ambiguous effective-date evidence: " + str(r.get("symbol"))
            )
        matches.append(dict(csv_record=raw, official_record=candidates[0]))
    return dict(
        status="ROW_MATCH_VERIFIED",
        effective_date=expected_date.isoformat(),
        source=PRICE_HISTORY_SOURCE,
        records=matches,
        scope="Only these change rows; not complete security-master permission",
    )


def session_constraints(row: dict[str, Any], effective_date: date) -> dict[str, Any]:
    """Snapshot-date GSM/ESM rules. A known denial dominates unresolved permissions."""
    gsm, esm, status = (str(row.get(k, "")).strip() for k in ("GSM", "ESM", "Status"))
    rules: list[dict[str, Any]] = []
    blockers: list[str] = []
    unknown: list[str] = []
    session_open = is_session(effective_date)
    if not session_open:
        blockers.append("EXCHANGE_CLOSED")
    if status in ("S", "I"):
        rules.append(dict(rule="STATUS_NOT_ACTIVE", source=REG1_DEFINITION_SOURCE))
        blockers.append("SUSPENDED" if status == "S" else "INACTIVE")
    elif status != "A":
        unknown.append("STATUS_MISSING_OR_UNKNOWN")
    if gsm not in ("100", "0", "1", "2", "3", "4"):
        unknown.append("GSM_STAGE_" + (gsm or "MISSING") + "_RULE_NOT_VERIFIED")
    elif gsm == "0":
        rules.append(
            dict(
                rule="GSM_IDENTIFIED_STAGE_0",
                source=GSM_RULE_SOURCE,
                restriction="No stage I-IV action inferred from identification alone",
            )
        )
    elif gsm in ("1", "2"):
        rule: dict[str, Any] = dict(
            rule="GSM_STAGE_" + gsm,
            price_band_ceiling_percent=5,
            lower_existing_band_preserved=True,
            source=GSM_RULE_SOURCE,
        )
        if gsm == "1":
            rule["margin_percent"] = 100
        else:
            rule.update(trade_for_trade=True, buyer_asd_percent=50)
        rules.append(rule)
    elif gsm in ("3", "4"):
        first = effective_date - timedelta(days=effective_date.weekday())
        while not is_session(first):
            first += timedelta(days=1)
        matches = effective_date == first
        rules.append(
            dict(
                rule="GSM_WEEKLY_SESSION",
                permitted_weekday_date=first.isoformat(),
                matches_weekly_date=matches,
                no_upward_movement=gsm == "4",
                trade_for_trade=True,
                buyer_asd_percent=100,
                price_band_ceiling_percent=5,
                lower_existing_band_preserved=True,
                source=GSM_RULE_SOURCE,
            )
        )
        if not matches:
            blockers.append("OUTSIDE_GSM_WEEKLY_SESSION")
    if esm == "1":
        rules.append(
            dict(
                rule="ESM_STAGE_I",
                trade_for_trade=True,
                price_band_percent_if_not_already_2=5,
                preserve_existing_2_percent_band=True,
                margin_percent=100,
                margin_activation="T+2 from inclusion; inclusion date required",
                source=ESM_RULE_SOURCE,
            )
        )
    elif esm == "2":
        rules.append(
            dict(
                rule="ESM_STAGE_II",
                session="Periodic call auction",
                price_band_percent=2,
                trade_for_trade=True,
                margin_percent=100,
                frequency="All eligible trading days",
                source=ESM_RULE_SOURCE,
            )
        )
    elif esm != "100":
        unknown.append("ESM_STAGE_" + (esm or "MISSING") + "_RULE_NOT_VERIFIED")
    framework_known = gsm in ("100", "0", "1", "2", "3", "4") and esm in ("100", "1", "2")
    if blockers:
        framework_result = "BLOCKED"
    elif not framework_known or status != "A":
        framework_result = "UNKNOWN_INPUT_OR_RULE"
    elif esm == "2":
        framework_result = "PERIODIC_CALL_AUCTION_REQUIRED"
    elif gsm in ("3", "4"):
        framework_result = "WEEKLY_SESSION_DATE_MATCHED"
    else:
        framework_result = "NO_GSM_ESM_SESSION_PROHIBITION"
    return dict(
        rules=rules,
        coverage="GSM_0_I_IV_AND_ESM_I_II",
        effective_date=effective_date.isoformat(),
        gsm_esm_session_result=framework_result,
        framework_rules_verified=framework_known,
        blockers=blockers,
        unknown_inputs=unknown,
        trading_access="Blocked" if blockers else "Unknown",
        permission_scope="Effective-date REG1 status and GSM/ESM session constraints only",
        remaining_checks=[
            "Other applicable surveillance frameworks and dated security notices",
            "Current complete band snapshot and intraday session timetable",
            "ESM I inclusion date for T+2 margin activation where applicable",
        ],
        reason="Known prohibition enforced; absence of a GSM/ESM prohibition is not full trading clearance",
    )


def interpret_reg1(payload: bytes, report_date: date | None = None) -> list[dict[str, Any]]:
    rows = list(csv.DictReader(io.StringIO(payload.decode("utf-8-sig"))))
    effective = next_session(report_date).isoformat() if report_date else None
    output = []
    identifiers = {"ScripCode", "Symbol", "Series"}
    for r in rows:
        indicators: dict[str, dict[str, Any]] = {}
        for k, raw in r.items():
            if k in identifiers:
                continue
            value = (raw or "").strip()
            meaning = REG1_MAPS.get(k, {}).get(value, "Unknown")
            if k.startswith("Filler"):
                meaning = "Reserved field; not interpreted" if value in ("", "100") else "Unknown"
            indicators[k] = dict(raw=raw, meaning=meaning)
        constraints = session_constraints(r, date.fromisoformat(effective)) if effective else None
        output.append(
            dict(
                symbol=r.get("Symbol"),
                series=r.get("Series"),
                indicators=indicators,
                report_date=report_date.isoformat() if report_date else None,
                effective_trading_date=effective,
                effective_date_source=REG1_EFFECTIVE_SOURCE,
                session_constraints=constraints,
                trading_access=constraints["trading_access"] if constraints else "Unknown",
                snapshot_status=REG1_MAPS["Status"].get(r.get("Status") or "", "Unknown"),
                reason="Effective REG1 labels verified; permission additionally requires current session, band and dated restriction notices.",
            )
        )
    return output


def map_reg1_to_access_status(
    interpreted_record: dict[str, Any],
    *,
    price_band: str = "",
) -> AccessStatus:
    """SOP-11: Convert a REG1 interpreted record into an SOP V3.0 AccessStatus object."""
    series = str(interpreted_record.get("series") or "").strip().upper()
    indicators = interpreted_record.get("indicators") or {}
    constraints = interpreted_record.get("session_constraints") or {}
    blockers = set(constraints.get("blockers") or [])
    unknown_inputs = constraints.get("unknown_inputs") or []

    stages: list[str] = []
    for key in (
        "GSM",
        "Long_Term_Additional_Surveillance_Measure (Long Term ASM)",
        "Short_Term_Additional_Surveillance_Measure (Short Term ASM)",
        "ESM",
    ):
        ind = indicators.get(key) or {}
        raw_val = str(ind.get("raw") or "").strip()
        meaning = str(ind.get("meaning") or "").strip()
        if raw_val and raw_val != "100" and meaning and meaning != "Unknown":
            stages.append(meaning)

    # NSE's series legend distinguishes rolling SM from trade-for-trade ST/SZ.
    # A specific surveillance rule can still impose gross settlement.
    tft = series in TFT_SERIES_BY_EXCHANGE["NSE"] or any(
        isinstance(r, dict) and r.get("trade_for_trade") is True
        for r in (constraints.get("rules") or [])
    )

    if "SUSPENDED" in blockers or "INACTIVE" in blockers:
        return AccessStatus(
            label=AccessLabel.UNAVAILABLE,
            asm_gsm_esm_stage="; ".join(stages),
            tft_gross_delivery=tft,
            price_band=price_band,
            notes=f"Blocked by REG1 status ({', '.join(sorted(blockers))}).",
        )

    if stages or "OUTSIDE_GSM_WEEKLY_SESSION" in blockers or tft:
        extra = " | Outside GSM weekly session date" if "OUTSIDE_GSM_WEEKLY_SESSION" in blockers else ""
        return AccessStatus(
            label=AccessLabel.CONSTRAINED,
            asm_gsm_esm_stage="; ".join(stages),
            tft_gross_delivery=tft,
            price_band=price_band,
            notes=f"REG1 surveillance/TFT constraints active ({'; '.join(stages) or series}){extra}.",
        )

    if series == "SM":
        return AccessStatus(
            label=AccessLabel.UNKNOWN,
            price_band=price_band,
            notes="SM alone establishes neither trade-for-trade nor dated access.",
        )

    if unknown_inputs or interpreted_record.get("snapshot_status") == "Unknown":
        return AccessStatus(
            label=AccessLabel.UNKNOWN,
            price_band=price_band,
            notes=f"Unverified REG1 inputs: {', '.join(unknown_inputs) or 'Unknown status'}.",
        )

    return AccessStatus(
        label=AccessLabel.NO_KNOWN_CONSTRAINT,
        price_band=price_band,
        notes="No GSM/ESM/ASM prohibition in REG1 snapshot (subject to dated circulars).",
    )


def validate(payload: bytes, name: str) -> dict[str, Any]:
    if not PATTERN.fullmatch(name):
        raise ValueError("Unexpected filename")
    if not payload or len(payload) > 20_000_000:
        raise ValueError("Empty/oversized file")
    rows = list(csv.reader(io.StringIO(payload.decode("utf-8-sig"))))
    if len(rows) < 2 or len(rows[0]) < 2:
        raise ValueError("Missing CSV header/data")
    if "<html" in payload[:1000].decode("utf-8", errors="ignore").lower():
        raise ValueError("HTML instead of CSV")
    header = [x.strip() for x in rows[0]]
    norm = [re.sub(r"[^a-z0-9]", "", x.lower()) for x in header]
    if not any("symbol" in x for x in norm):
        raise ValueError("Missing symbol column")
    if name.startswith("REG1_") and not any(
        "gsm" in x or "surveillance" in x or "esm" in x for x in norm
    ):
        raise ValueError("Missing surveillance fields")
    if not name.startswith("REG1_") and not (
        any("band" in x or "price" in x for x in norm)
        or (name.startswith("eq_band_changes_") and {"from", "to"}.issubset(norm))
    ):
        raise ValueError("Missing band/price columns")
    records = [r for r in rows[1:] if any(x.strip() for x in r)]
    if not records or any(len(r) != len(header) for r in records):
        raise ValueError("Empty/ragged CSV")
    return dict(
        rows=len(records),
        bytes=len(payload),
        sha256=hashlib.sha256(payload).hexdigest(),
        columns=header,
    )


def dated_sme_snapshot(
    output_dir: Path,
    datasets: list[dict[str, Any]],
    target: date,
    joined: list[dict[str, Any]],
) -> dict[str, Any]:
    """Audit the complete SME file separately from effective change notices and permissions."""
    from collections import Counter

    name = f"sme_bands_complete_{target:%d%m%Y}.csv"
    result: dict[str, Any] = {
        "file": name, "snapshot_date": target.isoformat(), "matched": 0,
        "scope": "Dated SME file only. No trading permission or change notice inferred.",
    }
    receipts = [r for r in datasets if r.get("filename") == name]
    if len(receipts) != 1:
        return dict(result, status="MISSING_OR_AMBIGUOUS_RECEIPT")
    receipt = receipts[0]
    try:
        source = receipt.get("source_url") or ""
        if (receipt.get("status") != "VALIDATED_DOWNLOAD"
                or receipt.get("file_date") != target.isoformat()
                or not official_url(source) or not urlparse(source).path.endswith("/" + name)):
            return dict(result, status="UNVERIFIED_RECEIPT")
        payload = (output_dir / name).read_bytes()
        meta = validate(payload, name)
        if any(receipt.get(k) != v for k, v in meta.items()):
            return dict(result, status="RECEIPT_MISMATCH")
        if meta["columns"] != ["Symbol", "Series", "Name", "Band", "Remarks"]:
            return dict(result, status="UNRECOGNIZED_LAYOUT")
        rows = list(csv.DictReader(io.StringIO(payload.decode("utf-8-sig"))))
    except (ValueError, OSError, csv.Error, TypeError, AttributeError):
        return dict(result, status="UNREADABLE_SNAPSHOT")
    from titan.ingest.nse_access import band_status

    source_counts = Counter((r["Symbol"], r["Series"]) for r in rows)
    reg_counts = Counter((r["symbol"], r["series"]) for r in joined)
    target_rows = {(r["symbol"], r["series"]): r for r in joined}
    counts: Counter[str] = Counter()
    findings = []
    for row in rows:
        key = row["Symbol"], row["Series"]
        rec = target_rows.get(key)
        if not all(key) or source_counts[key] != 1 or reg_counts[key] > 1:
            status = "AMBIGUOUS"
        elif not rec:
            status = "NO_REG1_KEY"
        elif rec.get("target_date") != target.isoformat() or rec.get("reg1_effective_date") != target.isoformat():
            status = "DATE_MISMATCH"
        elif (band_status(row["Band"]) != "FIXED_PERCENT_BAND"
              or row["Band"] != rec.get("band_percent_raw")):
            status = "INVALID_OR_CONFLICTING_BAND"
        else:
            status = "DATED_FILE_MATCH"
        counts[status] += 1
        findings.append(dict(symbol=key[0], series=key[1], band=row["Band"], status=status))
    return dict(result, status="CHECKED", source_url=source, sha256=meta["sha256"],
                counts=dict(counts), matched=counts["DATED_FILE_MATCH"], rows=findings)


def filedate(name: str) -> date:
    match = re.search(r"(\d{6,8})\.csv$", name)
    if not match:
        raise ValueError(f"Cannot extract date from filename: {name}")
    token = match.group(1)
    return datetime.strptime(token, "%d%m%y" if len(token) == 6 else "%d%m%Y").date()


def _card_download(page, card, item):
    # A denied response need not emit a browser download event. Keep the first
    # refusal while the click is pending, even when expect_download times out.
    refusals = []

    def observe(response):
        if response.status in DENIAL_CODES and official_url(response.url):
            refusals.append(response.status)

    listening = callable(getattr(page, "on", None)) and callable(getattr(page, "remove_listener", None))
    if listening:
        page.on("response", observe)
    try:
        with page.expect_download(timeout=60000) as event:
            card.get_by_label("Download File", exact=True).click()
        return event.value
    finally:
        if listening:
            page.remove_listener("response", observe)
        if refusals:
            item["denial_during_click_http"] = refusals[0]
            raise NseAccessDenied(f"NSE report interaction refused (HTTP {refusals[0]})")


def fetch_nse_all_reports(
    *,
    explicit_date: str | None = None,
    now_ist: datetime | None = None,
    output_dir: Path = Path("data_local/staging/nse_reports"),
    watermark_ledger: WatermarkLedger | None = None,
    coverage_builder: NineRouteCoverageBuilder | None = None,
) -> dict[str, Any]:
    """
    Acquire NSE REG1, price bands, eqsurvactions history, and NSE_CM_security master,
    updating SOP-03 WatermarkLedger (fail-closed) and SOP-04 Route 9 coverage.
    """
    now = datetime.now(IST)
    output_dir.mkdir(parents=True, exist_ok=True)
    manifest: dict[str, Any] = dict(
        started_at=now.isoformat(),
        source_page=PAGE,
        datasets=[],
        calendar_sources=CALENDAR_SOURCES,
    )

    try:
        target, publication_status = select_date(now_ist or now, explicit_date)
        manifest.update(
            requested_date=target.isoformat(),
            report_date=target.isoformat(),
            publication_status=publication_status,
        )
        if publication_status == "PENDING_PUBLICATION_WINDOW":
            manifest["status"] = "PENDING_PUBLICATION_WINDOW"
            manifest["finished_at"] = now.isoformat()
            (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
            if coverage_builder:
                coverage_builder.record_route(
                    9,
                    status=RouteStatus.UNAVAILABLE,
                    source="NSE All Reports (Deferred to TITAN collection window)",
                )
            return manifest

        from playwright.sync_api import sync_playwright

        headless_mode = os.getenv("PLAYWRIGHT_HEADLESS", "false").lower() == "true"
        with sync_playwright() as p:
            browser = p.chromium.launch(
                headless=headless_mode,
                args=["--disable-blink-features=AutomationControlled", "--no-sandbox", "--disable-dev-shm-usage"],
            )
            try:
                context = browser.new_context(accept_downloads=True)
                page = context.new_page()
                page.set_default_timeout(45000)
                response = page.goto(PAGE, wait_until="domcontentloaded", timeout=60000)
                manifest["reports_page"] = {
                    "url": page.url,
                    "status": response.status if response else None,
                    "title": page.title(),
                }
                check_nse_access(**manifest["reports_page"])
                body = page.locator("body").inner_text()
                if re.search(r"access denied|verify you are human|captcha|request blocked", body, re.I):
                    raise RuntimeError("Site access restriction on NSE All Reports")
                page.locator(".reportCardSegmentDaily").filter(
                    has_text=re.compile(r"\.csv$")
                ).first.wait_for()

                inventory = page.locator(".card-body").evaluate_all(
                    """els=>els.map(e=>({
                        name:e.querySelector('.reportCardSegmentDaily')?.textContent?.trim(),
                        text:e.innerText,visible:!!(e.offsetWidth||e.offsetHeight||e.getClientRects().length)
                    })).filter(e=>e.name)"""
                )
                (output_dir / "inventory.json").write_text(json.dumps(inventory, indent=2))
                names = sorted(
                    {x["name"] for x in inventory if x["visible"] and PATTERN.fullmatch(x["name"])}
                )
                required = [
                    "REG1_IND" + target.strftime("%d%m%y") + ".csv",
                    "sec_list_" + target.strftime("%d%m%Y") + ".csv",
                ]
                selected = [
                    n
                    for n in names
                    if filedate(n) == target
                    or (n.startswith(("eq_band_changes_", "sme_bands_complete_")) and filedate(n) > target)
                ]

                history = None
                band_dates = [filedate(n) for n in selected if n.startswith("eq_band_changes_")]
                if band_dates:
                    history_url = (
                        "https://www.nseindia.com/api/eqsurvactions?from_date="
                        + min(band_dates).strftime("%d-%m-%Y")
                        + "&to_date="
                        + max(band_dates).strftime("%d-%m-%Y")
                    )
                    manifest["band_history"] = dict(source_url=history_url, status="STARTED")
                    try:
                        response = context.request.get(history_url, timeout=45000)
                        check_nse_access(history_url, response.status)
                        if not response.ok:
                            raise ValueError("History HTTP " + str(response.status))
                        history_bytes = response.body()
                        (output_dir / "price_band_effective_history.json").write_bytes(history_bytes)
                        history = json.loads(history_bytes)
                        manifest["band_history"].update(
                            status="RETRIEVED",
                            sha256=hashlib.sha256(history_bytes).hexdigest(),
                            retrieved_at=datetime.now(IST).isoformat(),
                        )
                    except Exception as exc:
                        manifest["band_history"].update(
                            status="UNAVAILABLE", error=f"{type(exc).__name__}: {exc}"
                        )

                        if denied(manifest["band_history"]):
                            raise

                for name in required:
                    if name not in selected:
                        manifest["datasets"].append(
                            dict(
                                filename=name,
                                status="UNAVAILABLE",
                                error="Exact dated file absent from loaded All Reports inventory",
                            )
                        )

                for name in selected:
                    item: dict[str, Any] = dict(
                        filename=name,
                        file_date=filedate(name).isoformat(),
                        report_date=target.isoformat(),
                        status="STARTED",
                        source_page=PAGE,
                    )
                    manifest["datasets"].append(item)
                    try:
                        card = (
                            page.locator(".card-body")
                            .filter(has=page.get_by_text(name, exact=True))
                            .filter(visible=True)
                        )
                        if card.count() != 1:
                            raise ValueError("Ambiguous visible report card")
                        download = _card_download(page, card, item)
                        source = download.url
                        if not official_url(source):
                            raise ValueError("Download source not verified official NSE HTTPS: " + source)
                        if download.suggested_filename != name:
                            raise ValueError("Downloaded filename differs from selected report")
                        if download.failure():
                            raise RuntimeError(download.failure())
                        tmp = output_dir / (name + ".part")
                        download.save_as(tmp)
                        data = tmp.read_bytes()
                        item.update(
                            validate(data, name),
                            source_url=source,
                            retrieved_at=datetime.now(IST).isoformat(),
                            status="VALIDATED_DOWNLOAD",
                        )
                        tmp.replace(output_dir / name)

                        if name.startswith("eq_band_changes_"):
                            evidence = verify_band_changes(data, history, filedate(name))
                            (output_dir / (name + ".effective.json")).write_text(
                                json.dumps(evidence, indent=2)
                            )
                            item["effective_date"] = evidence["effective_date"]
                            item["effective_date_status"] = "ROW_MATCH_VERIFIED"

                        if name.startswith("REG1_"):
                            interpreted = interpret_reg1(data, filedate(name))
                            item["effective_date"] = next_session(filedate(name)).isoformat()
                            (output_dir / "reg1_interpreted.json").write_text(
                                json.dumps(
                                    dict(source=REG1_DEFINITION_SOURCE, records=interpreted),
                                    indent=2,
                                )
                            )
                    except Exception as exc:
                        item.update(status="FAILED", error=f"{type(exc).__name__}: {exc}")
                        (output_dir / (name + ".part")).unlink(missing_ok=True)
                        if denied(item):
                            raise

                master_name = "NSE_CM_security_" + target.strftime("%d%m%Y") + ".csv.gz"
                master_url = "https://nsearchives.nseindia.com/content/cm/" + master_name
                master_item: dict[str, Any] = dict(
                    filename=master_name,
                    file_date=target.isoformat(),
                    status="STARTED",
                    source_url=master_url,
                )
                manifest["datasets"].append(master_item)
                try:
                    response = context.request.get(master_url, timeout=45000)
                    check_nse_access(master_url, response.status)
                    if not response.ok or not official_url(response.url):
                        raise ValueError("Master HTTP/source validation failed: " + str(response.status))
                    payload = response.body()
                    master_rows, raw_master = decode_master(payload)
                    (output_dir / master_name).write_bytes(payload)
                    master_item.update(
                        status="VALIDATED_DOWNLOAD",
                        rows=len(master_rows),
                        bytes=len(payload),
                        sha256=hashlib.sha256(payload).hexdigest(),
                        csv_bytes=len(raw_master),
                        csv_sha256=hashlib.sha256(raw_master).hexdigest(),
                        retrieved_at=datetime.now(IST).isoformat(),
                    )
                    if (output_dir / "reg1_interpreted.json").exists():
                        reg_records = json.loads((output_dir / "reg1_interpreted.json").read_text())["records"]
                        bands, evidence = [], []
                        target_effective = next_session(target)
                        for f in output_dir.glob("*.csv"):
                            if f.name.startswith("sec_list_") or (
                                f.name.startswith("sme_bands_complete_") and filedate(f.name) == target_effective
                            ):
                                bands.extend(csv.DictReader(io.StringIO(f.read_text(encoding="utf-8-sig"))))
                        for f in output_dir.glob("*.effective.json"):
                            evidence.append(json.loads(f.read_text()))
                        joined = reconcile(reg_records, master_rows, bands, evidence, target_effective.isoformat())
                        (output_dir / "security_access_evidence.json").write_text(
                            json.dumps(
                                dict(
                                    report_date=target.isoformat(),
                                    target_date=target_effective.isoformat(),
                                    master=master_item,
                                    records=joined,
                                    sme_band_snapshot=dated_sme_snapshot(
                                        output_dir, manifest["datasets"], target_effective, joined
                                    ),
                                ),
                                indent=2,
                            )
                        )
                except Exception as exc:
                    master_item.update(status="FAILED", error=f"{type(exc).__name__}: {exc}")

                good = {x["filename"] for x in manifest["datasets"] if x["status"] == "VALIDATED_DOWNLOAD"}
                all_valid = set(required) <= good and all(
                    x["status"] == "VALIDATED_DOWNLOAD" for x in manifest["datasets"]
                )
                manifest["status"] = (
                    "ALL_SELECTED_DOWNLOADS_VALIDATED" if all_valid else "PARTIAL_OR_BLOCKED"
                )
            finally:
                browser.close()
    except Exception as exc:
        manifest.update(status="FAILED", error=f"{type(exc).__name__}: {exc}")

    finished_ist = datetime.now(IST).isoformat()
    manifest["finished_at"] = finished_ist
    (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")

    # Update SOP-03 WatermarkLedger & SOP-04 Route 9 Coverage
    is_complete = manifest.get("status") == "ALL_SELECTED_DOWNLOADS_VALIDATED"
    route_status = RouteStatus.DONE if is_complete else RouteStatus.PARTIAL
    if manifest.get("status") in ("FAILED", "PENDING_PUBLICATION_WINDOW"):
        route_status = RouteStatus.UNAVAILABLE

    if watermark_ledger:
        watermark_ledger.record_attempt(
            "NSE_REG1_RESTRICTIONS",
            status=route_status,
            new_covered_through_ist=finished_ist if is_complete else None,
            overlap_minutes=30,
            attempted_at_ist=finished_ist,
        )
    if coverage_builder:
        coverage_builder.record_route(
            9,
            status=route_status,
            source=f"NSE All Reports ({manifest.get('status')})",
        )

    return manifest
