from __future__ import annotations

import csv
import io
import json
import re
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from titan.common.calendar_gate import next_trading_day, previous_trading_day
from titan.outcomes.failures import FailureLedger, summarize_failures_by_category
from titan.outcomes.recall import MissedMoverRecallReport
from titan.outcomes.reconcile import OutcomeLedger, OutcomeRecord, summarize_cohort_performance
from titan.features.universe import is_ordinary_equity
from titan.pipeline.staged_loader import StagedSessionData
from titan.ingest.listing_runtime import access as listing_access
from titan.pipeline.price_basis import prior
from titan.render.pdf_delivery import is_delivery_link
from titan.schemas.sop_v3_models import FreezeRecord, PdfDeliveryState, RunMode, SOP_VERSION_LOCK, TitanRunReport
from titan.storage.eod_history import session_window
from titan.storage.frozen_history import FrozenHistory

IST = ZoneInfo("Asia/Kolkata")
DIGEST_FILENAME = "sop_v3_latest_session_digest.json"
RECALL_SUMMARY_FILENAME = "sop_v3_recall_summary.json"
DIGEST_SCHEMA_VERSION = "TITAN_SOP_V3_DIGEST_1.0"
RECALL_SCHEMA_VERSION = "TITAN_SOP_V3_RECALL_1.0"


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    tmp.replace(path)


def _access_label_str(access_obj: Any) -> str:
    if access_obj is None:
        return "Unknown"
    lbl = getattr(access_obj, "label", access_obj)
    return str(lbl.value if hasattr(lbl, "value") else lbl)


def _mover_access_label(access_obj: Any) -> str:
    """Keep source-specific access decisions intact outside descriptive mover rows."""
    label = _access_label_str(access_obj)
    if label in {"Unavailable", "Constrained"}:
        return label
    if label == "No known special constraint" and getattr(access_obj, "checks_complete", False):
        return label
    return "Unknown"


def _norm_company_name(name: str) -> str:
    """Normalize issuer names safely (e.g., 'Infosys Ltd.' == 'INFOSYS LIMITED')."""
    s = name.upper().replace("&", " AND ")
    s = re.sub(r"[^A-Z0-9\s]", " ", s)
    tokens = s.split()
    if tokens and tokens[-1] == "LIMITED":
        tokens[-1] = "LTD"
    return " ".join(tokens)


def _build_name_to_nse(staged: StagedSessionData) -> dict[str, str | None]:
    """Retain the existing name fallback for announcements with no official code match."""
    name_to_nse: dict[str, str | None] = {}

    by_isin = getattr(staged.universe, "_by_isin", {})
    for listings in by_isin.values():
        if not isinstance(listings, list):
            listings = [listings]
        secs = [getattr(x, "security", x) for x in listings]
        nse_sec = next((s for s in secs if getattr(s, "exchange", "") == "NSE"), None)
        bse_secs = [s for s in secs if getattr(s, "exchange", "") == "BSE"]

        if nse_sec is not None:
            nse_sym = str(getattr(nse_sec, "ticker", "") or "").strip().upper()
            if nse_sym:
                for sec in [nse_sec, *bse_secs]:
                    norm = _norm_company_name(str(getattr(sec, "issuer_name", "") or ""))
                    if not norm:
                        continue
                    if norm not in name_to_nse:
                        name_to_nse[norm] = nse_sym
                    elif name_to_nse[norm] != nse_sym:
                        name_to_nse[norm] = None  # ambiguous: never guess

    return name_to_nse


def _load_price_band_changes(staging_dir: Path) -> dict[str, Any]:
    reports_dir = staging_dir / "nse_reports"
    if not reports_dir.exists():
        return {"files": [], "total_count": 0, "records": []}

    records: list[dict[str, Any]] = []
    loaded_files: list[str] = []

    eff_files = sorted(reports_dir.glob("eq_band_changes_*.csv.effective.json"), reverse=True)
    if eff_files:
        for ef in eff_files:
            try:
                payload = json.loads(ef.read_text(encoding="utf-8"))
            except Exception:
                continue
            eff_date = str(payload.get("effective_date") or "")
            loaded_files.append(ef.name)
            for rec in payload.get("records") or []:
                if not isinstance(rec, dict):
                    continue
                csv_rec = rec.get("csv_record") if isinstance(rec.get("csv_record"), dict) else {}
                off_rec = rec.get("official_record") if isinstance(rec.get("official_record"), dict) else {}
                records.append(
                    {
                        "effective_date": eff_date or str(off_rec.get("effectiveDate") or ""),
                        "symbol": str(
                            csv_rec.get("Symbol")
                            or off_rec.get("symbol")
                            or rec.get("symbol")
                            or rec.get("Symbol")
                            or ""
                        ).strip().upper(),
                        "series": str(
                            csv_rec.get("Series")
                            or off_rec.get("series")
                            or rec.get("series")
                            or rec.get("Series")
                            or ""
                        ).strip().upper(),
                        "security_name": str(
                            csv_rec.get("Security Name")
                            or off_rec.get("secName")
                            or rec.get("security_name")
                            or rec.get("Security Name")
                            or ""
                        ).strip(),
                        "from_band": str(
                            csv_rec.get("From")
                            or off_rec.get("fromPriceBand")
                            or rec.get("from_band")
                            or rec.get("From")
                            or ""
                        ).strip(),
                        "to_band": str(
                            csv_rec.get("To")
                            or off_rec.get("toPriceBand")
                            or rec.get("to_band")
                            or rec.get("To")
                            or ""
                        ).strip(),
                    }
                )
    else:
        for cf in sorted(reports_dir.glob("eq_band_changes_*.csv"), reverse=True):
            loaded_files.append(cf.name)
            for row in csv.DictReader(io.StringIO(cf.read_text(encoding="utf-8-sig"))):
                records.append(
                    {
                        "effective_date": "",
                        "symbol": str(row.get("Symbol") or "").strip().upper(),
                        "series": str(row.get("Series") or "").strip().upper(),
                        "security_name": str(row.get("Security Name") or "").strip(),
                        "from_band": str(row.get("From") or "").strip(),
                        "to_band": str(row.get("To") or "").strip(),
                    }
                )

    return {
        "files": loaded_files,
        "total_count": len(records),
        "records": records,
    }


def _load_bse_surveillance_counts(staging_dir: Path) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for name in ("asm", "gsm"):
        mf = staging_dir / "bse_data" / name / "manifest.json"
        if mf.exists():
            try:
                payload = json.loads(mf.read_text(encoding="utf-8"))
                out[name] = {
                    "status": payload.get("status"),
                    "requested_report_date": payload.get("requested_report_date"),
                    "coverage": payload.get("coverage"),
                }
            except Exception:
                out[name] = {"status": "PARSE_ERROR"}
    return out


def _extract_nse_delivery_metrics(staged: StagedSessionData) -> dict[tuple[str, str, str], dict[str, Any]]:
    by_sym: dict[tuple[str, str, str], dict[str, Any]] = {}
    ambiguous = set()
    for row in staged.nse_equity_rows:
        if not row.validation.is_valid:
            continue
        sym = row.symbol.strip().upper()
        series = row.series.strip().upper()
        if not sym:
            continue
        close = row.bar.close
        volume = row.bar.volume
        prev_close = prior(staged, "NSE", row)

        turnover_cr: float | None = None
        if row.turnover_lacs is not None:
            turnover_cr = float(row.turnover_lacs) / 100.0
        elif close is not None and volume is not None:
            turnover_cr = (float(close) * float(volume)) / 1e7

        ret_pct = (
            round(((float(close) - float(prev_close)) / float(prev_close)) * 100.0, 2)
            if close is not None and prev_close is not None and float(prev_close) > 0
            else None
        )
        key = (sym, series, row.bar.session_date)
        if key in by_sym or key in ambiguous:
            ambiguous.add(key)
            by_sym.pop(key, None)
            continue
        by_sym[key] = {
            "symbol": sym,
            "series": series,
            "close": round(float(close), 2) if close is not None else None,
            "prev_close": round(float(prev_close), 2) if prev_close is not None else None,
            "return_pct": ret_pct,
            "volume": int(volume) if volume is not None else None,
            "turnover_is_proxy": row.turnover_lacs is None,
            "turnover_cr": round(float(turnover_cr), 2) if turnover_cr is not None else None,
            "delivery_pct": round(float(row.delivery_pct), 2) if row.delivery_pct is not None else None,
        }
    return by_sym


def _build_market_movers(staged: StagedSessionData) -> tuple[dict[str, Any], set[str]]:
    nse_metrics = _extract_nse_delivery_metrics(staged)
    mover_entries = staged.build_market_mover_entries() if hasattr(staged, "build_market_mover_entries") else []

    by_isin: dict[str, dict[str, Any]] = {}
    excluded = []
    for entry in mover_entries:
        close = entry.signal_bar.close
        prev = entry.prev_close
        if close is None or not prev or prev <= 0:
            continue
        isin = entry.isin.strip().upper()
        series = entry.series.strip().upper()
        if entry.ticker.strip().upper().endswith(("-RE", "-RT")):
            excluded.append(dict(symbol=entry.ticker, exchange=entry.exchange, series=series,
                                 isin=isin, reason="Separate entitlement, not an ordinary share."))
            continue
        if isin.startswith("NSE:") and entry.exchange == "NSE":
            symbol = entry.ticker.strip().upper()
            # A unique validated listing observation must match symbol, date and series.
            same = {code for (venue, sym, sr, code, day), obs in
                    (getattr(staged, "momentum_by_listing", None) or {}).items()
                    if (venue, sym, sr, day) == ("NSE", symbol, series, entry.signal_bar.session_date)
                    and getattr(obs, "isin", None) == code and getattr(obs, "close", None) == close}
            if len(same) == 1:
                isin = next(iter(same))
            else:
                excluded.append(dict(symbol=symbol, exchange="NSE", series=series, isin=isin,
                                     reason="Dated identity unresolved. Preserve for review."))
                continue
        if (not is_ordinary_equity(exchange=entry.exchange, series=series, isin=isin)
                or isin[7:9] == "20"):
            excluded.append(dict(symbol=entry.ticker, exchange=entry.exchange, series=series,
                                 isin=isin, reason="Outside ordinary-equity scope. Preserve separately."))
            continue
        # Keep NSE preferred over BSE when cross-listed, never mix prices
        if isin in by_isin and by_isin[isin]["exchange"] == "NSE" and entry.exchange != "NSE":
            continue
        sym = entry.ticker.strip().upper()
        nse_m = nse_metrics.get((sym, series, entry.signal_bar.session_date), {}) if entry.exchange == "NSE" else {}
        if entry.exchange == "NSE" and getattr(staged, "momentum_holds", None) is not None:
            # Never substitute the raw vendor percentage for a checked or unavailable value.
            checked = staged.momentum_by_listing.get((entry.exchange, sym, series, isin, entry.signal_bar.session_date))
            pct = checked.delivery_pct if checked is not None else None
            nse_m = {**nse_m, "delivery_pct": round(pct, 2) if pct is not None else None}
        vol = entry.signal_bar.volume
        turnover_cr = nse_m.get("turnover_cr")
        proxy = turnover_cr is None or nse_m.get("turnover_is_proxy", False)
        if turnover_cr is None and vol is not None:
            turnover_cr = round((float(close) * float(vol)) / 1e7, 2)
        change = (float(close) / float(prev) - 1.0) * 100.0
        by_isin[isin] = {
            "symbol": sym,
            "issuer_name": entry.issuer_name,
            "price_session_date": entry.signal_bar.session_date,
            "exchange": entry.exchange,
            "series": entry.series,
            "isin": isin,
            "prev_close": round(float(prev), 2),
            "close": round(float(close), 2),
            "return_pct": round(change, 2),
            "return_pct_unrounded": change,
            "volume": int(vol) if vol is not None else None,
            "turnover_cr": turnover_cr,
            "turnover_is_proxy": proxy and turnover_cr is not None,
            "delivery_pct": nse_m.get("delivery_pct"),
            "rvol20": round(float(entry.rvol20), 2) if entry.rvol20 is not None else None,
            "sector": staged.symbol_sector_map.get(sym, "Unmapped"),
            "access_label": _mover_access_label(
                listing_access(staged, entry.exchange, sym, series, isin)),
        }

    all_movers = list(by_isin.values())
    top_gainers = sorted([m for m in all_movers if m["return_pct_unrounded"] > 0], key=lambda x: x["return_pct_unrounded"], reverse=True)[:30]
    top_losers = sorted([m for m in all_movers if m["return_pct_unrounded"] < 0], key=lambda x: x["return_pct_unrounded"])[:30]
    high_delivery = sorted(
        [
            m
            for m in all_movers
            if m["delivery_pct"] is not None and m["delivery_pct"] >= 50.0 and abs(m["return_pct_unrounded"]) >= 2.0
        ],
        key=lambda x: abs(x["return_pct_unrounded"]),
        reverse=True,
    )[:30]
    high_turnover = sorted(
        [
            m
            for m in all_movers
            if m["turnover_cr"] is not None and abs(m["return_pct_unrounded"]) >= 2.0
        ],
        key=lambda x: float(x["turnover_cr"] or 0.0),
        reverse=True,
    )[:30]

    mover_symbols = {
        m["symbol"] for m in (top_gainers + top_losers + high_delivery + high_turnover) if m.get("symbol")
    }
    summary = {
        "eligible_unique_equities": len(all_movers),
        "outside_ordinary_equity": excluded,
        "price_reference_holds": getattr(staged, "price_reference_holds", []),
        "nse_equity_rows": len(staged.nse_equity_rows),
        "bse_equity_rows": len(staged.bse_equity_rows),
        "top_gainers": top_gainers,
        "top_losers": top_losers,
        "high_delivery_movers": high_delivery,
        "high_turnover_movers": high_turnover,
    }
    return summary, mover_symbols


def _load_latest_outcome_records(outcome_ledger: OutcomeLedger) -> list[OutcomeRecord]:
    if hasattr(outcome_ledger, "load_latest_records"):
        return list(outcome_ledger.load_latest_records())
    all_recs = outcome_ledger.load_all_records()
    latest: dict[str, OutcomeRecord] = {}
    for rec in all_recs:
        prev = latest.get(rec.decision_id)
        if prev is None or rec.revision >= prev.revision:
            latest[rec.decision_id] = rec
    return list(latest.values())


def _build_cohort_performance(outcome_ledger: OutcomeLedger) -> dict[str, Any]:
    latest = _load_latest_outcome_records(outcome_ledger)
    raw = summarize_cohort_performance(latest)
    formatted: dict[str, Any] = {}
    for cohort_enum, metrics in raw.items():
        scored = int(metrics.get("directional_scored") or 0)
        correct = int(metrics.get("correct") or 0)
        pct = metrics.get("directional_hit_rate_pct")
        rounded_pct = round(float(pct), 1) if pct is not None else None
        display = f"{correct}/{scored} ({rounded_pct:.1f}%)" if scored > 0 and rounded_pct is not None else "N/A (0/0)"
        formatted[cohort_enum.value] = {
            **metrics,
            "directional_hit_rate_pct": rounded_pct,
            "directional_hit_rate_display": display,
        }
    return formatted


def _recall_day(value: str) -> str:
    if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
        raise ValueError("Invalid recall session")
    return value


def _check_recall_row(row: dict) -> str:
    for key in ("eligible_unique_issuers", "missed_movers_count"):
        if type(row[key]) is not int or row[key] < 0:
            raise ValueError("Invalid recall history count")
    for side in ("gainers", "losers"):
        for scope in ("headline", "expanded"):
            value = row[f"top20_{side}_{scope}"]
            if not isinstance(value, str) or not value.strip():
                raise ValueError("Invalid recall history display")
    return _recall_day(row["session_date"])


def _prior_recall(path: Path, *, closed=False) -> tuple[dict, str | None]:
    """Refuse to replace unreadable or ambiguous history with an empty summary."""
    from titan.pipeline.review_contract import parse

    if not path.exists():
        return {}, None
    raw = path.read_bytes()
    try:
        doc = parse(raw)
        rows = doc["rolling_sessions_history"]
        # A legacy calendar pointer has no score. Preserve it only as a date.
        latest = doc.get("latest_postmarket_recall")
        calendar_only = isinstance(latest, dict) and set(latest) == {"session_date"}
        if calendar_only:
            _recall_day(latest["session_date"])
        if calendar_only or doc.get("recall_status") == "NO_TRADING_SESSION":
            dates = [_recall_day(row["session_date"]) for row in rows]
            if len(dates) != len(set(dates)):
                raise ValueError("Repeated recall session")
            pointers = [r for r in rows if set(r) == {"session_date"}]
            rows = [r for r in rows if set(r) != {"session_date"}]
            if not closed:
                existing = doc.get("calendar_dates_only", [])
                if not isinstance(existing, list):
                    raise ValueError("Invalid calendar dates")
                doc["calendar_dates_only"] = sorted(set([_recall_day(s) for s in existing] +
                    [r["session_date"] for r in pointers] + ([latest["session_date"]] if calendar_only else [])))
                doc["rolling_sessions_history"] = rows
                if calendar_only:
                    doc["latest_postmarket_recall"] = None
        if "calendar_dates_only" in doc:
            if not isinstance(doc["calendar_dates_only"], list):
                raise ValueError("Invalid calendar dates")
            for d in doc["calendar_dates_only"]:
                _recall_day(d)
        if not isinstance(rows, list) or len({_check_recall_row(r) for r in rows}) != len(rows):
            raise ValueError("Repeated or invalid historical recall session")
        latest = doc.get("latest_postmarket_recall")
        if latest is not None and not calendar_only:
            _recall_day(latest["session_date"])
            MissedMoverRecallReport.model_validate(latest)
        audit = doc.get("withheld_recall_history")
        if audit is not None:
            if (audit["scope"] != "HISTORICAL_EVIDENCE_ONLY" or audit["forecast_credit"] is not False
                    or audit["trade_clearance"] is not False or not isinstance(audit["records"], list)):
                raise ValueError("Invalid recall evidence")
            for record in audit["records"]:
                if (record["session_date"] != _check_recall_row(record["observation"])
                        or not re.fullmatch("[0-9a-f]{64}", record["source_sha256"])):
                    raise ValueError("Invalid recall evidence reference")
    except (ValueError, KeyError, TypeError) as exc:
        raise ValueError("Prior recall summary held. Preserve and verify the original.") from exc
    return doc, sha256(raw).hexdigest()


def _recall_row(report: MissedMoverRecallReport) -> dict:
    return dict(session_date=report.session_date, eligible_unique_issuers=report.eligible_unique_issuers,
                top20_gainers_headline=report.top20_gainers_recall.headline_recall_display,
                top20_gainers_expanded=report.top20_gainers_recall.expanded_recall_display,
                top20_losers_headline=report.top20_losers_recall.headline_recall_display,
                top20_losers_expanded=report.top20_losers_recall.expanded_recall_display,
                missed_movers_count=len(report.missed_top20_gainers) + len(report.missed_top20_losers))


def _rolling_recall(staging: Path, prior: dict, source_hash: str | None, day: str,
                    current: MissedMoverRecallReport | None, unavailable: bool) -> tuple[list, dict]:
    """Separate excluded observations from the scored window. Never infer issuance from a file."""
    from titan.pipeline.review_contract import parse

    rows = {r["session_date"]: r for r in prior.get("rolling_sessions_history", [])}
    held = list(prior.get("withheld_recall_history", {}).get("records", []))
    unavailable = unavailable or (current is not None and not current.recall_available)

    def retain(session, source, digest, reason, row):
        item = dict(session_date=session, source=source, source_sha256=digest, reason=reason, observation=row)
        if item not in held:
            held.append(item)

    # Read the same bounded window. A standalone disk file is never an issuance receipt.
    for path in sorted((staging / "pipeline-postmarket").glob("*/recall_report.json"), reverse=True)[:20]:
        raw = path.read_bytes()
        checksum = sha256(raw).hexdigest()
        try:
            session = _recall_day(path.parent.name)
            doc = parse(raw)
            if doc["session_date"] != session:
                raise ValueError("Mismatched recall date")
            report = MissedMoverRecallReport.model_validate(doc)
        except (ValueError, KeyError, TypeError) as exc:
            raise ValueError("Staged recall history held. Preserve and verify the original.") from exc
        if session > day or doc.get("recall_available") is False:
            continue
        row = _recall_row(report)
        if doc.get("recall_available") is not True:
            reason = "AVAILABILITY_UNVERIFIED"
        elif session == day and unavailable:
            reason = "CURRENT_RECALL_UNAVAILABLE"
        elif session in rows and rows[session] != row:
            reason = "HISTORY_CONFLICT"
        elif session not in rows and not (current and current.recall_available
                                          and current.session_date == session and _recall_row(current) == row):
            reason = "UNBOUND_STAGED_REPORT"
        else:
            continue
        retain(session, "staged_report", checksum, reason, row)

    if unavailable:
        # The earlier view stays traceable even if the staged report was replaced before export.
        previous = rows.pop(day, None)
        if previous is not None and set(previous) != {"session_date"}:
            retain(day, "prior_rolling_row", source_hash, "CURRENT_RECALL_UNAVAILABLE", previous)
        latest = prior.get("latest_postmarket_recall")
        if latest and latest["session_date"] == day and set(latest) != {"session_date"}:
            row = _recall_row(MissedMoverRecallReport.model_validate(latest))
            if row != previous and latest.get("recall_available") is not False:
                retain(day, "prior_latest_report", source_hash, "CURRENT_RECALL_UNAVAILABLE", row)
    elif current is not None:
        rows[current.session_date] = _recall_row(current)

    eligible = sorted((d for d in rows if d <= day), reverse=True)[:20]
    evidence = dict(scope="HISTORICAL_EVIDENCE_ONLY", forecast_credit=False, trade_clearance=False, records=held)
    return [rows[d] for d in eligible], evidence


def _matching_eod_restore(staging_dir: Path, report: TitanRunReport) -> dict | None:
    modes = {RunMode.MORNING_SCAN: "morning", RunMode.EVENING_DISCOVERY: "evening"}
    mode = modes.get(report.mode)
    if not mode or report.momentum_scan is None:
        return None
    try:
        restore = json.loads((staging_dir.parent / "eod_history" / ".restore.json").read_text(encoding="utf-8"))
        if not isinstance(restore, dict) or not isinstance(restore.get("window"), dict):
            return None
        cutoff = datetime.fromisoformat(restore["cutoff"])
        if (restore.get("job_session_date") == report.calendar_gate.session_date and restore.get("mode") == mode
                and cutoff.tzinfo is not None and cutoff <= report.momentum_scan.cutoff):
            return {k: restore[k] for k in ("job_session_date", "mode", "cutoff", "scope", "window")}
    except (OSError, KeyError, ValueError, TypeError):
        pass
    return None


def _pdf_handoff(record: FreezeRecord) -> dict[str, str | bool]:
    ready = record.pdf_state in (PdfDeliveryState.SAVED, PdfDeliveryState.LINKED) and is_delivery_link(
        record.pdf_link, record.pdf_file_id
    )
    reason = record.pdf_failure_reason
    if not reason and not ready:
        reason = "A verified shareable PDF link is unavailable."
    elif not reason and record.pdf_state == PdfDeliveryState.SAVED:
        reason = "Verified PDF awaits a link in a posted response."
    return {
        "artifact_basename": record.artifact_basename, "frozen_sha256": record.json_sha256,
        "json_state": record.json_state.value, "durably_frozen": record.durably_frozen,
        "pdf_state": record.pdf_state.value, "pdf_file_id": record.pdf_file_id,
        "pdf_link": record.pdf_link if ready else "", "ready_for_response": ready,
        "pdf_recovered_at_ist": record.pdf_recovered_at_ist, "reason": reason,
        "carry_forward_record_id": record.carry_forward_record_id or (
            "" if record.pdf_state == PdfDeliveryState.LINKED else record.artifact_basename),
    }


def export_sop_v3_processed_artifacts(
    *,
    processed_dir: Path,
    report: TitanRunReport,
    staged_data: StagedSessionData | None,
    staging_dir: Path,
    outcome_ledger: OutcomeLedger,
    failure_ledger: FailureLedger,
    recall_report: MissedMoverRecallReport | None = None,
    recall_unavailable_reason: str = "",
    recall_prices_pending: bool = False,
    frozen_history: FrozenHistory | None = None,
    outstanding_pdfs: list[FreezeRecord] | None = None,
    parent_research: dict[str, Any] | None = None,
    review_state: tuple | None = None,
    observations_bse: dict[str, Any] | None = None,
    continuity_ledger: dict[str, Any] | None = None,
    late_research: dict[str, Any] | None = None,
    corrected_notices: dict[str, Any] | None = None,
    observed_cutoff: datetime | None = None,
    weekly_review: dict[str, Any] | None = None,
) -> tuple[Path, Path]:
    """
    Build and atomically write the two compact ChatGPT-ready SOP V3.0 JSONs:
      1. processed/sop_v3_latest_session_digest.json
      2. processed/sop_v3_recall_summary.json
    """
    now_ist = datetime.now(IST).isoformat()
    session_date = report.calendar_gate.session_date
    closed_daily = not report.calendar_gate.is_trading_day and report.mode in (
        RunMode.MORNING_SCAN, RunMode.EVENING_DISCOVERY, RunMode.POST_MARKET_REVIEW,
    )

    # --- 1. Sector map honest coverage (Gate 4) ---
    universe_equities = len(getattr(staged_data.universe, "_by_isin", {})) if staged_data else 0
    if staged_data and staged_data.nse_reference_count:
        universe_equities = staged_data.nse_reference_count
    mapped_symbols = len(staged_data.symbol_sector_map) if staged_data else 0
    if universe_equities > 0 and mapped_symbols > 0:
        cov_pct: float | None = round(100.0 * mapped_symbols / universe_equities, 2)
        cov_status = "COMPLETE" if mapped_symbols == universe_equities and not staged_data.sector_issues else "PARTIAL"
    elif mapped_symbols > 0:
        cov_pct = None
        cov_status = "PARTIAL"
    else:
        cov_pct = 0.0 if universe_equities > 0 else None
        cov_status = "UNAVAILABLE"

    sector_map_coverage = {
        "status": cov_status,
        "mapped_symbols": mapped_symbols,
        "universe_equities": universe_equities,
        "coverage_pct": cov_pct,
        "note": (
            f"NSE sector constituents map covers {mapped_symbols}/{universe_equities} "
            f"({cov_pct:.2f}%)."
            if cov_pct is not None and universe_equities > 0
            else "Sector constituent mapping unavailable or unhydrated in this run."
        ),
    }

    # --- 2. Market context & movers ---
    if closed_daily and staged_data is not None and getattr(staged_data, "price_basis", None) is None:
        # Defensive export for callers which bypassed discovery. Never rank raw closes.
        from copy import copy
        staged_data = copy(staged_data)
        staged_data.price_basis = {}
        staged_data.momentum_by_listing = {}
    if staged_data is not None:
        ctx = staged_data.build_market_context()
        market_context = ctx.model_dump() if hasattr(ctx, "model_dump") else dict(ctx)
        market_context["indices_snapshot"] = {
            idx_name: {
                "price_session_date": row.session_date,
                "close": round(float(row.close_value), 2) if row.close_value is not None else None,
                "change_pct": round(float(row.change_pct), 2) if row.change_pct is not None else None,
            }
            for idx_name, row in sorted(staged_data.indices.items())
        }
        market_movers, mover_symbols = _build_market_movers(staged_data)
    else:
        market_context = {"indices_snapshot": {}, "note": "No staged market data for this run mode."}
        market_movers = {
            "eligible_unique_equities": 0,
            "nse_equity_rows": 0,
            "bse_equity_rows": 0,
            "top_gainers": [],
            "top_losers": [],
            "high_delivery_movers": [],
            "high_turnover_movers": [],
        }
        mover_symbols = set()

    # --- 3. Incoming evidence (zero silent drops) ---
    bulk_rows: list[dict[str, Any]] = []
    block_rows: list[dict[str, Any]] = []
    active_symbols: set[str] = set(mover_symbols)

    if staged_data is not None:
        for d in staged_data.nse_deals:
            val_cr = round((float(d.quantity) * float(d.trade_price)) / 1e7, 2)
            sym = d.symbol.strip().upper()
            active_symbols.add(sym)
            row = {
                "deal_date": d.deal_date,
                "symbol": sym,
                "security_name": d.security_name,
                "client_name": d.client_name,
                "side": d.side,
                "quantity": d.quantity,
                "trade_price": round(float(d.trade_price), 2),
                "value_cr": val_cr,
                "sector": staged_data.symbol_sector_map.get(sym, "Unmapped"),
                "access_label": "Unknown",  # A deal symbol alone cannot identify the series.
                "remarks": d.remarks,
            }
            if d.deal_type == "block_deals":
                block_rows.append(row)
            else:
                bulk_rows.append(row)

    bulk_rows.sort(key=lambda x: x["value_cr"], reverse=True)
    block_rows.sort(key=lambda x: x["value_cr"], reverse=True)

    ca_rows: list[dict[str, Any]] = []
    if staged_data is not None:
        for ca in staged_data.ca_events:
            sym = str(ca.get("symbol") or ca.get("SYMBOL") or "").strip().upper()
            if sym:
                active_symbols.add(sym)
            ca_rows.append(
                {
                    "symbol": sym,
                    "isin": str(ca.get("isin") or ca.get("ISIN") or "").strip(),
                    "ex_date": str(ca.get("ex_date") or "").strip(),
                    "ca_type": str(ca.get("ca_type") or "").strip(),
                    "purpose": str(ca.get("purpose") or "").strip(),
                    "price_factor": str(ca.get("price_factor") or "").strip(),
                }
            )

    band_changes = (
        _load_price_band_changes(staged_data.staging_dir)
        if staged_data is not None
        else {"files": [], "total_count": 0, "records": []}
    )
    for rec in band_changes["records"]:
        if rec.get("symbol"):
            active_symbols.add(rec["symbol"])

    # Deduplicated compact BSE announcements with ISIN + unambiguous company-name NSE symbol resolution
    ann_items: list[dict[str, Any]] = []
    seen_ann_keys: set[tuple[str, str, str]] = set()
    raw_ann_count = len(staged_data.bse_announcements) if staged_data else 0
    if staged_data is not None:
        name_to_nse = _build_name_to_nse(staged_data)
        for ann in staged_data.bse_announcements:
            scrip = str(ann.get("SCRIP_CD") or "").strip()
            comp_name = str(ann.get("SLONGNAME") or "").strip()
            subj = str(ann.get("NEWSSUB") or ann.get("HEADLINE") or "").strip()
            news_dt = str(ann.get("DissemDT") or ann.get("NEWS_DT") or ann.get("DT_TM") or "").strip()
            news_id = str(ann.get("NEWSID") or "").strip()
            dedup_key = (news_id, "", "") if news_id else (scrip, subj.lower(), news_dt)
            if dedup_key in seen_ann_keys:
                continue
            seen_ann_keys.add(dedup_key)

            sec = staged_data.bse_announcement_listings.get(scrip)
            sym = sec.ticker if sec and sec.exchange == "NSE" else ""
            if scrip not in staged_data.bse_announcement_listings:
                sym = name_to_nse.get(_norm_company_name(comp_name)) or ""
            access = None
            if sym:
                active_symbols.add(sym)
                if sec:
                    access = listing_access(staged_data, sec.exchange, sym, sec.series, sec.isin, scrip)
            ann_items.append(
                {
                    "news_id": news_id,
                    "scrip_code": scrip,
                    "symbol": sym,
                    "symbol_match": "ISIN" if sec else ("company_name" if sym else ""),
                    "exchange": sec.exchange if sec else "",
                    "ticker": sec.ticker if sec else "",
                    "series": sec.series if sec else "",
                    "isin": sec.isin if sec else "",
                    "company_name": comp_name or (sec.issuer_name if sec else ""),
                    "news_dt": news_dt,
                    "category": str(ann.get("CATEGORYNAME") or "").strip(),
                    "subject": subj,
                    "exchange_summary": str(ann.get("MORE") or ann.get("HEADLINE") or "").strip(),
                    "attachment": str(ann.get("ATTACHMENTNAME") or "").strip(),
                    "sector": staged_data.symbol_sector_map.get(sym, "Unmapped") if sym else "Unmapped",
                    "access_label": _access_label_str(access),
                }
            )
    ann_items.sort(key=lambda x: x["news_dt"], reverse=True)

    # Surveillance & restriction summary (counts across all securities + full records for active/overlapping symbols)
    counts_by_label: dict[str, int] = {}
    active_restrictions: list[dict[str, Any]] = []
    non_full_total = 0
    if staged_data is not None:
        for (sym, ser), acc in sorted(staged_data.access_by_symbol_series.items()):
            lbl = _access_label_str(acc)
            counts_by_label[lbl] = counts_by_label.get(lbl, 0) + 1
            if lbl not in ("No known special constraint", "Full"):
                non_full_total += 1
                if sym in active_symbols:
                    active_restrictions.append(
                        {
                            "symbol": sym,
                            "series": ser,
                            "label": lbl,
                            "price_band": acc.price_band,
                            "asm_gsm_esm_stage": acc.asm_gsm_esm_stage,
                            "tft_gross_delivery": acc.tft_gross_delivery,
                            "fno_ban_only": acc.fno_ban_only,
                            "circuit_locked": acc.circuit_locked,
                            "effective_date": acc.effective_date,
                            "notes": acc.notes,
                        }
                    )

    surveillance_summary = {
        "total_securities_scanned": len(staged_data.access_by_symbol_series) if staged_data else 0,
        "counts_by_label": counts_by_label,
        "non_full_total": non_full_total,
        "active_evidence_restrictions_count": len(active_restrictions),
        "active_evidence_restrictions": active_restrictions,
        "bse_surveillance_manifests": (
            _load_bse_surveillance_counts(staged_data.staging_dir) if staged_data is not None else {}
        ),
    }

    # --- 4. Failure investigation templates & ledger summary ---
    all_failures = failure_ledger.load_all_records()
    failure_counts = summarize_failures_by_category(all_failures)
    failure_templates = {
        "canonical_categories": list(failure_counts.keys()),
        "cumulative_counts_by_category": failure_counts,
        "total_recorded_failures": len(all_failures),
        "recent_failures": [rec.model_dump() for rec in all_failures[-25:]],
        "investigation_template": {
            "subject_type": "MissedTop20Mover | DirectionalMiss | DataOrReportingDefect",
            "ticker": "",
            "exchange": "NSE | BSE",
            "isin": "",
            "category": "One of canonical_categories",
            "pre_cutoff_evidence": "",
            "sources_checked": [],
            "next_check": "",
        },
    }

    # --- 5. Assemble & write sop_v3_latest_session_digest.json ---
    digest_payload: dict[str, Any] = {
        "schema_version": DIGEST_SCHEMA_VERSION,
        "sop_version": SOP_VERSION_LOCK,
        "generated_at_ist": now_ist,
        "run_metadata": {
            "run_id": report.run_id,
            "mode": report.mode.value,
            "session_date": session_date,
            "completeness": report.completeness.value,
            "artifact_basename": report.freeze_record.artifact_basename,
            "is_trading_day": report.calendar_gate.is_trading_day,
            "cutoff_time_ist": report.calendar_gate.cutoff_time_ist,
            "completion_time_ist": report.calendar_gate.completion_time_ist,
            "calendar_notes": report.calendar_gate.notes,
            "loaded_sources": list(staged_data.loaded_sources) if staged_data else [],
            "watermarks": [
                {
                    "source_name": w.source_name,
                    "status": w.status.value,
                    "last_successful_coverage": w.last_successful_coverage,
                    "attempted_at": w.attempted_at,
                }
                for w in report.watermarks
            ],
        },
        "routes_coverage": [r.model_dump() for r in report.routes_coverage],
        "sector_map_coverage": sector_map_coverage,
        "index_memberships": staged_data.sector_memberships if staged_data else {},
        "index_membership_holds": staged_data.sector_issues if staged_data else [],
        "historical_industry": (staged_data.industry_context if staged_data else {}) or {"status": "UNAVAILABLE"},
        "market_context": market_context,
        "market_movers": market_movers,
        "incoming_evidence": {
            "bulk_deals": {"total_count": len(bulk_rows), "rows": bulk_rows},
            "block_deals": {"total_count": len(block_rows), "rows": block_rows},
            "corporate_actions": (
                staged_data.closed_bse_corporate_actions
                if staged_data is not None and staged_data.closed_bse_corporate_actions is not None
                else {"total_count": len(ca_rows), "rows": ca_rows}
            ),
            "price_band_changes": band_changes,
            "surveillance_restrictions": surveillance_summary,
            "bse_announcements": {
                "total_raw": raw_ann_count,
                "total_unique": len(ann_items),
                "rows": ann_items,
            },
        },
        "triage_summary": {
            "accounting": report.accounting.model_dump(),
            "headline_decisions": [d.model_dump() for d in report.headline_decisions],
            "flagged_decisions": [d.model_dump() for d in report.flagged_decisions],
            "developing_restriction_items": [d.model_dump() for d in report.developing_restriction_items],
            "rejected_thesis_items": [d.model_dump() for d in report.rejected_thesis_items],
            "routine_items_count": len(report.routine_items),
            "pending_items_count": len(report.pending_items),
            "routine_items": [r.model_dump() for r in report.routine_items],
            "pending_items": [p.model_dump() for p in report.pending_items],
        },
        "failure_investigation_templates": failure_templates,
    }

    if report.mode in (RunMode.MORNING_SCAN, RunMode.EVENING_DISCOVERY):
        if report.mode == RunMode.MORNING_SCAN and parent_research is not None:
            triage = digest_payload["triage_summary"]
            triage["parent_research"] = parent_research
            if parent_research["status"] == "INTEGRATED":
                required = parent_research["current_worklist"]["review_required"]
                triage["review_queue_ids"] = list(dict.fromkeys(
                    [p["pending_id"] for p in parent_research["carried_open"]] + list(required)
                ))
                triage["review_queue_count"] = len(triage["review_queue_ids"])
                work = parent_research["current_worklist"]
                aliases = work.get("deal_review_aliases", {})
                triage["review_case_ids"] = list(dict.fromkeys(
                    aliases.get(pid, pid) for pid in triage["review_queue_ids"]
                ))
                triage["review_case_count"] = len(triage["review_case_ids"])
                triage["unresolved_filing_count"] = len(work.get("unmatched_filings", []))
        announcements = digest_payload["incoming_evidence"]["bse_announcements"]
        announcements["count_scope"] = "Staged rows admitted to this scan before deduplication."
        announcements["acquisition"] = (staged_data.bse_announcement_evidence if staged_data else None) or {
            "status": "UNAVAILABLE", "source_rows": None, "reason": "No staged BSE announcement evidence for this scan.",
        }

    if report.mode in (RunMode.MORNING_SCAN, RunMode.EVENING_DISCOVERY, RunMode.POST_MARKET_REVIEW) and not closed_daily:
        digest_payload["run_metadata"]["price_session"] = {
            "expected": previous_trading_day(session_date) if report.mode == RunMode.MORNING_SCAN else session_date,
            "nse_equity": sorted({r.session_date for r in staged_data.nse_equity_rows}) if staged_data else [],
            "bse_equity": sorted({r.session_date for r in staged_data.bse_equity_rows}) if staged_data else [],
            "nse_indices": sorted({r.session_date for r in staged_data.indices.values()}) if staged_data else [],
            "gaps": list(staged_data.price_load_errors) if staged_data else ["No staged price data"],
        }

    if staged_data and (staged_data.staging_dir / "ingest_summary.json").is_file():
        from titan.pipeline.scan_checklist import ordinary_inputs
        digest_payload["scan_inputs"] = ordinary_inputs(
            staged_data.staging_dir / "ingest_summary.json", digest_payload["run_metadata"], observed_cutoff)
        try:
            summary = json.loads((staged_data.staging_dir / "ingest_summary.json").read_bytes())
            if summary.get("date_tag") == session_date and summary.get("job") == staged_data.staging_dir.parent.name:
                if summary.get("deferred_feeds"):
                    digest_payload["run_metadata"]["deferred_feeds"] = summary["deferred_feeds"]
        except (OSError, ValueError, AttributeError):
            digest_payload["run_metadata"]["collection_plan_status"] = "unverified"

    if closed_daily:
        prior = session_window(date.fromisoformat(session_date) - timedelta(days=1), 1)
        closure = {
            "issue_date": session_date,
            "last_completed_normal_session": prior[0].isoformat() if prior else None,
            "last_completed_trading_session": previous_trading_day(session_date) if prior else None,
            "outcome_status": "NO_TRADING_SESSION",
            "observed_price_session_dates": {
                "nse_equity": sorted({r.bar.session_date for r in staged_data.nse_equity_rows}) if staged_data else [],
                "bse_equity": sorted({r.bar.session_date for r in staged_data.bse_equity_rows}) if staged_data else [],
                "nse_indices": sorted({r.session_date for r in staged_data.indices.values()}) if staged_data else [],
            },
            "price_load_errors": list(staged_data.price_load_errors) if staged_data else [],
        }
        if report.mode == RunMode.EVENING_DISCOVERY:
            closure["target_trading_session"] = next_trading_day(session_date)
        if report.mode in (RunMode.MORNING_SCAN, RunMode.EVENING_DISCOVERY):
            closure["comparison"] = getattr(staged_data, "closed_comparison", None) or {
                "status": "Withheld", "reason": "No checked two-session price basis"}
        digest_payload["run_metadata"]["market_closure"] = closure

    current_pdf = _pdf_handoff(report.freeze_record)
    previous_pdfs = [_pdf_handoff(record) for record in (outstanding_pdfs or [])]
    footer = []
    for item in [current_pdf, *previous_pdfs]:
        name = item["artifact_basename"]
        original_id = item["carry_forward_record_id"]
        if original_id and original_id != name:
            footer.append(f"{name} — Original record ID {original_id}")
        if item["ready_for_response"]:
            footer.append(f'[{name}.pdf]({item["pdf_link"]})')
        elif item["pdf_state"] == PdfDeliveryState.PENDING.value:
            footer.append(f'{name} — PDF DELIVERY UNCONFIRMED. {item["reason"]}')
        else:
            footer.append(f'{name} — PDF NOT DELIVERED. {item["reason"]}')
    digest_payload["pdf_delivery"] = {**current_pdf, "carry_forward": previous_pdfs,
                                      "candidate_response_footer": "\n\n".join(footer)}
    if report.momentum_scan is not None:
        # Includes verified RVOL even below a past volume peak; full per-listing bars stay in staging.
        digest_payload["momentum_scan"] = report.momentum_scan.model_dump(mode="json")
    if frozen_history is not None:
        digest_payload["frozen_history_coverage"] = frozen_history.model_dump(
            include={"target_date", "unindexed", "unknown_json", "unknown_pdf", "unverified_link_claims", "missing_target", "pdf_recovery"}
        )
        digest_payload["frozen_history_coverage"]["publications_on_session_date"] = {
            name: {"response_id": receipt.response_id, "published_at": receipt.published_at.isoformat(),
                   "pdf_link": receipt.pdf_link}
            for name, receipt in frozen_history.publications.items()
            if receipt.published_at.astimezone(IST).date().isoformat() == session_date
        }
        restored = _matching_eod_restore(staging_dir, report)
        if restored is not None:
            digest_payload["eod_history_restore"] = restored
    digest_path = processed_dir / DIGEST_FILENAME
    if not closed_daily and report.mode in (RunMode.MORNING_SCAN, RunMode.EVENING_DISCOVERY):
        from titan.pipeline.session_evidence import audit
        evening = report.mode == RunMode.EVENING_DISCOVERY
        if staged_data:
            from titan.pipeline.sector_evidence import sectoral_coverage
            digest_payload["sectoral_indices"] = sectoral_coverage(
                staged_data, session_date if evening else previous_trading_day(session_date))
        digest_payload["nse_session_evidence"] = audit(
            staged_data, report, session_date if evening else previous_trading_day(session_date),
            next_trading_day(session_date) if evening else session_date, digest_path,
            frozen_history.parent_freeze if frozen_history else None, observed_cutoff,
            evening, parent_research,
        )
        from titan.pipeline.review_register import register
        digest_payload["review_register"] = register(
            report, parent_research if not evening else None, digest_payload["nse_session_evidence"])
        from titan.pipeline.evidence_tasks import evidence_tasks
        digest_payload["evidence_tasks"] = evidence_tasks(
            report, staged_data, digest_payload["review_register"], digest_payload["nse_session_evidence"],
            digest_payload["incoming_evidence"]["bse_announcements"]["rows"], observed_cutoff)
        if not evening:
            from titan.ingest.late_bse import reference_index
            digest_payload["late_bse_reference"] = reference_index(
                staging_dir, digest_payload["nse_session_evidence"], digest_payload["review_register"],
                report, observed_cutoff)
        from titan.pipeline.upstox import evidence
        digest_payload["upstox_evidence"] = evidence(
            report, digest_payload["review_register"], digest_payload["evidence_tasks"],
            processed_dir, evening, staged_data)
        from titan.pipeline.review_followup import follow_up
        digest_payload["research_follow_up"] = follow_up(
            digest_payload, staged_data, getattr(staged_data, "open_questions", None), observed_cutoff)
        from titan.pipeline.filing_continuity import compare
        digest_payload["filing_continuity"] = compare(digest_payload["triage_summary"])
        if getattr(staged_data, "bse_delivery_history", None):
            from titan.pipeline.bse_delivery import export as export_delivery
            digest_payload["bse_delivery_history"] = export_delivery(staged_data.bse_delivery_history)
        # Keep existing readers compatible. This historical field stores the lowest level.
        if digest_payload["historical_industry"].get("status") == "HISTORICAL_ONLY":
            digest_payload["historical_industry"] = dict(
                digest_payload["historical_industry"], industry_field_level="Basic Industry")
    if report.mode in (RunMode.MORNING_SCAN, RunMode.EVENING_DISCOVERY):
        from titan.pipeline.four_levels import context
        digest_payload["four_levels"] = context(staged_data, digest_payload)
        reference = getattr(staged_data, "reference_refresh", None)
        if reference:
            digest_payload["disclosure_identity"] = {
                k: v for k, v in reference.items() if k != "classification"}
            digest_payload["four_levels"]["refresh"] = reference.get("classification", {"status": "HELD"})
            for ann in digest_payload["incoming_evidence"]["bse_announcements"]["rows"]:
                binding = reference.get("bindings", {}).get(ann["scrip_code"])
                if binding and binding["holds"]:
                    ann["identity_reference"] = binding["code"]
                    ann["identity_status"] = "RESEARCH_ONLY"
                    ann["access_label"] = "Unknown"
        from titan.pipeline.sector_context import build
        digest_payload["sector_evidence"] = build(digest_payload, staged_data)
    if weekly_review is not None:
        if (report.mode != RunMode.WEEKLY_REVIEW or weekly_review["review_run_id"] != report.run_id
                or weekly_review["review_date_saturday"] != session_date):
            raise ValueError("Unrelated weekly report")
        digest_payload["weekly_review"] = weekly_review
    if report.mode == RunMode.POST_MARKET_REVIEW and not closed_daily:
        from titan.pipeline.postmarket_snapshot import snapshot
        from titan.pipeline.review_contract import digest
        if observations_bse is None:
            observations_bse = snapshot(staging_dir, session_date, observed_cutoff)
        elif (observations_bse["session"] != session_date
                or "Observation SHA256 " + digest(observations_bse) not in report.calendar_gate.notes):
            raise ValueError("Post-market observation differs from its frozen record")
        digest_payload["postmarket_bse_observations"] = observations_bse
    if review_state is not None:
        from titan.pipeline.postmarket_continuity import attach
        attach(digest_payload, review_state, getattr(staged_data, "bse_announcement_evidence", None))
    if review_state is None and digest_payload.get("triage_summary", {}).get("pending_items"):
        from titan.pipeline.assessment_workflow import technical_queue
        from titan.pipeline.consolidation import join, review_seed, summary as research_summary
        try:
            supplemental = (technical_queue(digest_payload) if digest_payload.get("momentum_scan")
                            else {"rows": []})
            digest_payload["technical_assessments"] = supplemental
            seed = review_seed(processed_dir, now_ist)
            joined = join(digest_payload, supplemental["rows"], now_ist, seeds=[seed])
            digest_payload["supplemental_research"] = dict(
                research_summary(joined), rows=joined["rows"], filings=joined["filings"],
                ownership=joined["ownership"], scope="Evidence available at export. Later reviews have a separate receipt.")
        except (OSError, ArithmeticError, ValueError, KeyError, TypeError, AttributeError, IndexError) as exc:
            digest_payload["supplemental_research"] = {
                "status": "HELD", "reason": type(exc).__name__, "trade_clearance": False,
                "forecast_credit": False
            }

    # --- 6. Assemble & write sop_v3_recall_summary.json (preserving prior post-market recall) ---
    recall_path = processed_dir / RECALL_SUMMARY_FILENAME
    prior_recall_doc, prior_recall_hash = _prior_recall(recall_path, closed=closed_daily)

    if closed_daily:
        recall_report = None
    pending_postmarket = report.mode == RunMode.POST_MARKET_REVIEW and not closed_daily and recall_report is None
    if recall_report is not None:
        latest_recall_block: dict[str, Any] | None = recall_report.model_dump()
        recall_status = "AVAILABLE" if recall_report.recall_available else "AWAITING_VERIFIED_ISSUANCE"
        if not recall_report.recall_available and not recall_unavailable_reason:
            recall_unavailable_reason = "No verified pre-open issuance. Market observations only."
    elif closed_daily or pending_postmarket or recall_unavailable_reason:
        previous = prior_recall_doc.get("latest_postmarket_recall")
        prior_date = str(previous.get("session_date") or "") if isinstance(previous, dict) else ""
        valid_date = prior_date < session_date
        latest_recall_block = previous if prior_date and valid_date else None
        recall_status = "NO_TRADING_SESSION" if closed_daily else "WITHHELD_INCOMPLETE_FROZEN_COHORT"
        if pending_postmarket and (recall_prices_pending or not recall_unavailable_reason):
            recall_status = "AWAITING_VERIFIED_POSTMARKET_CLOSES"
    elif prior_recall_doc.get("latest_postmarket_recall"):
        latest_recall_block = prior_recall_doc["latest_postmarket_recall"]
        recall_status = "CARRIED_FORWARD_FROM_PRIOR_POSTMARKET"
    else:
        latest_recall_block = None
        recall_status = "AWAITING_POSTMARKET_EOD_BHAVCOPY"

    rolling_history, excluded_history = _rolling_recall(
        staging_dir, prior_recall_doc, prior_recall_hash, session_date, recall_report,
        closed_daily or pending_postmarket or (recall_report is None and bool(recall_unavailable_reason)),
    )

    recall_payload: dict[str, Any] = {
        "schema_version": RECALL_SCHEMA_VERSION,
        "sop_version": SOP_VERSION_LOCK,
        "generated_at_ist": now_ist,
        "latest_session_date": session_date,
        "latest_run_mode": report.mode.value,
        "recall_status": recall_status,
        "latest_postmarket_recall": latest_recall_block,
        "cohort_performance": _build_cohort_performance(outcome_ledger),
        "failure_category_counts": failure_counts,
        "rolling_sessions_history": rolling_history,
    }
    if prior_recall_doc.get("calendar_dates_only"):
        recall_payload["calendar_dates_only"] = [d for d in prior_recall_doc["calendar_dates_only"] if d <= session_date]
    if excluded_history["records"]:
        recall_payload["withheld_recall_history"] = excluded_history
    if recall_unavailable_reason:
        recall_payload["current_session_recall_unavailable_reason"] = recall_unavailable_reason
    context = getattr(staged_data, "listing_context", None)
    if context:
        summary = context.summary()
        observations = {}
        for item in digest_payload.get("incoming_evidence", {}).get("bse_announcements", {}).get("rows", []):
            code = item.get("scrip_code")
            if code and code not in observations:
                seen = context.observe(code, item.get("isin"))
                if seen["identity_hold"] or seen["bse"] != "active_flag_only" or seen["nse"] != "isin_present":
                    observations[code] = seen
        summary["announcement_exceptions"] = observations
        digest_payload["listing_scope"] = summary
    if corrected_notices is not None:
        from titan.pipeline.notice_handoff import bind
        bind(digest_payload, corrected_notices)
    if late_research is not None:
        digest_payload["late_research"] = late_research
    carry = getattr(staged_data, "open_questions", None)
    if continuity_ledger is not None:
        carry = continuity_ledger
    if carry is not None and observed_cutoff is not None:
        from titan.pipeline.review_contract import question_inventory
        digest_payload["question_continuity"] = question_inventory(carry, observed_cutoff)
    if carry and "report_scope" in carry:
        digest_payload["carried_question_scope"] = carry["report_scope"]
        if "research_follow_up" not in digest_payload:
            digest_payload["carry_inventory"] = {
                "status": carry["status"], "sha256": carry.get("sha256"),
                "items": [q for q in carry.get("questions", [])
                          if q["id"] not in carry.get("primary", {}).get("resolved", {})]}
    if report.mode in (RunMode.MORNING_SCAN, RunMode.EVENING_DISCOVERY):
        from titan.pipeline.reference_refresh import route_controls
        digest_payload["route_evidence_checks"] = route_controls(digest_payload)
    # The scan time is a target. Record what was actually observed independently.
    if observed_cutoff is not None:
        run = digest_payload["run_metadata"]
        run["source_coverage"] = dict(
            observed_at=observed_cutoff.isoformat(), scheduled_cutoff=run["cutoff_time_ist"],
            through_cutoff_verified=False,
            per_source={w["source_name"]: w["last_successful_coverage"] for w in run["watermarks"]})
    from titan.pipeline.partial_review import attach as attach_partial
    from titan.pipeline.late_research import attach_history_summary
    attach_partial(digest_payload, staged_data)
    attach_history_summary(digest_payload)
    from titan.pipeline.handoff import publish
    publish(digest_path, recall_path, digest_payload, recall_payload,
            staged_data, observed_cutoff, _atomic_write_json)

    return digest_path, recall_path
