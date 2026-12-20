from __future__ import annotations

import csv
import io
import json
import re
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from titan.common.calendar_gate import next_trading_day, previous_trading_day
from titan.outcomes.failures import FailureLedger, summarize_failures_by_category
from titan.outcomes.recall import MissedMoverRecallReport
from titan.outcomes.reconcile import OutcomeLedger, OutcomeRecord, summarize_cohort_performance
from titan.pipeline.staged_loader import StagedSessionData
from titan.pipeline.listings import cash_access, deal_security
from titan.pipeline.research_digest import publish_research
from titan.schemas.sop_v3_models import AccessLabel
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
    tmp.write_text(json.dumps(payload, separators=(",", ":"), ensure_ascii=False, allow_nan=False) + "\n", encoding="utf-8")
    tmp.replace(path)


def _access_label_str(access_obj: Any) -> str:
    if access_obj is None:
        return "Unknown"
    lbl = getattr(access_obj, "label", access_obj)
    label = str(getattr(lbl, "value", lbl))
    if label not in {value.value for value in AccessLabel}:
        return "Unknown"
    if label == AccessLabel.NO_KNOWN_CONSTRAINT and not getattr(access_obj, "checks_complete", False):
        return "Unknown"
    return label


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


def _extract_nse_delivery_metrics(staged: StagedSessionData) -> dict[str, dict[str, Any]]:
    by_sym: dict[str, dict[str, Any]] = {}
    for row in staged.nse_equity_rows:
        if not row.validation.is_valid:
            continue
        sym = row.symbol.strip().upper()
        series = row.series.strip().upper()
        if not sym:
            continue
        by_sym[sym, series] = {
            "turnover_cr": row.turnover_lacs / 100 if row.turnover_lacs is not None else None,
            "delivery_pct": row.delivery_pct,
        }
    return by_sym


def _build_market_movers(staged: StagedSessionData) -> tuple[dict[str, Any], set[str]]:
    nse_metrics = _extract_nse_delivery_metrics(staged)
    mover_entries = staged.build_market_mover_entries() if hasattr(staged, "build_market_mover_entries") else []

    by_isin: dict[str, dict[str, Any]] = {}
    for entry in mover_entries:
        close = entry.signal_bar.close
        prev = entry.prev_close
        if close is None or not prev or prev <= 0:
            continue
        isin = entry.isin.strip().upper()
        # Keep NSE preferred over BSE when cross-listed, never mix prices
        if isin in by_isin and by_isin[isin]["exchange"] == "NSE" and entry.exchange != "NSE":
            continue
        sym = entry.ticker.strip().upper()
        nse_m = nse_metrics.get((sym, entry.series), {}) if entry.exchange == "NSE" else {}
        vol = entry.signal_bar.volume
        turnover_cr = nse_m.get("turnover_cr")
        proxy_turnover_cr = float(close) * vol / 1e7 if turnover_cr is None and vol is not None else None
        evidence = getattr(staged, "momentum_by_listing", {}).get(
            (entry.exchange, sym, entry.series, isin, entry.signal_bar.session_date)
        )
        confirmed = evidence if evidence and evidence.adjustment_verified else None
        access = staged.access_by_symbol_series.get((sym, entry.series)) if entry.exchange == "NSE" else None
        by_isin[isin] = {
            "symbol": sym,
            "issuer_name": entry.issuer_name,
            "price_session_date": entry.signal_bar.session_date,
            "exchange": entry.exchange,
            "series": entry.series,
            "isin": isin,
            "prev_close": round(float(prev), 2),
            "close": round(float(close), 2),
            "return_pct": round(((float(close) - float(prev)) / float(prev)) * 100.0, 2),
            "volume": int(vol) if vol is not None else None,
            "turnover_cr": turnover_cr, "proxy_turnover_cr": proxy_turnover_cr,
            "ma20": confirmed.ma20 if confirmed else None,
            "delivery_pct": (evidence.delivery_pct if evidence and evidence.delivery_pct is not None
                             else nse_m.get("delivery_pct")),
            "ma50": confirmed.ma50 if confirmed else None,
            "prior_sessions": evidence.prior_sessions if evidence else None,
            "breakout_20d": confirmed.breakout_20d if confirmed else None,
            "breakout_50d": confirmed.breakout_50d if confirmed else None,
            "delivery_vs_20d_mean_ratio": confirmed.delivery_vs_20d_mean_ratio if confirmed else None,
            "rvol20": round(float(entry.rvol20), 2) if entry.rvol20 is not None else None,
            "sector": staged.classifications.get(isin, {}).get("sector", "Unmapped"),
            "index_membership": staged.symbol_sector_map.get(sym) if entry.exchange == "NSE" else None,
            "access_label": _access_label_str(access),
        }

    all_movers = list(by_isin.values())
    top_gainers = sorted([m for m in all_movers if m["return_pct"] > 0], key=lambda x: x["return_pct"], reverse=True)
    top_losers = sorted([m for m in all_movers if m["return_pct"] < 0], key=lambda x: x["return_pct"])
    high_delivery = sorted(
        [
            m
            for m in all_movers
            if m["delivery_pct"] is not None and m["delivery_pct"] >= 50.0 and abs(m["return_pct"]) >= 2.0
        ],
        key=lambda x: abs(x["return_pct"]),
        reverse=True,
    )
    high_turnover = sorted(
        [
            m
            for m in all_movers
            if m["turnover_cr"] is not None and abs(m["return_pct"]) >= 2.0
        ],
        key=lambda x: float(x["turnover_cr"] or 0.0),
        reverse=True,
    )

    mover_symbols = {
        m["symbol"] for m in (top_gainers + top_losers + high_delivery + high_turnover) if m.get("symbol")
    }
    summary = {
        "eligible_unique_equities": len(all_movers),
        "return_basis_review": getattr(staged, "mover_review", []),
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


def _verified_recall(raw, day):
    from titan.pipeline.weekly import recall_scoreable
    try:
        report = MissedMoverRecallReport.model_validate(raw)
        return (report.session_date == day and raw.get("publication_verified") is True
                and raw.get("mover_reference_verified") is True and recall_scoreable(report))
    except (ValueError, KeyError, TypeError, AttributeError):
        return False


def _review_history(rows, verified_days):
    """Preserve raw displays separately. Prior compact summaries alone cannot prove publication."""
    result = []
    for source in rows:
        row = dict(source)
        valid = row.get("session_date") in verified_days
        row["verified_for_weekly_scoring"] = valid
        if not valid:
            raw = dict(row.get("archived_displays") or {})
            for key in list(row):
                if key.startswith("top20_") or key == "missed_movers_count":
                    if key not in raw:
                        raw[key] = row[key]
                    row[key] = None if key == "missed_movers_count" else "N/A"
            row["archived_displays"] = raw
        result.append(row)
    return result


def _collect_rolling_recall_history(staging_dir: Path, limit: int = 20) -> list[dict[str, Any]]:
    pm_dir = staging_dir / "pipeline-postmarket"
    if not pm_dir.exists():
        return []
    history: list[dict[str, Any]] = []
    for rf in sorted(pm_dir.glob("*/recall_report.json"), reverse=True)[:limit]:
        try:
            doc = json.loads(rf.read_text(encoding="utf-8"))
        except Exception:
            continue
        history.append(
            {
                "session_date": doc.get("session_date"),
                "eligible_unique_issuers": doc.get("eligible_unique_issuers"),
                "top20_gainers_headline": (doc.get("top20_gainers_recall") or {}).get("headline_recall_display"),
                "top20_gainers_expanded": (doc.get("top20_gainers_recall") or {}).get("expanded_recall_display"),
                "top20_losers_headline": (doc.get("top20_losers_recall") or {}).get("headline_recall_display"),
                "top20_losers_expanded": (doc.get("top20_losers_recall") or {}).get("expanded_recall_display"),
                "missed_movers_count": len(doc.get("missed_top20_gainers") or [])
                + len(doc.get("missed_top20_losers") or []),
            }
        )
    return history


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
    weekend_evidence: dict | None = None,
) -> tuple[Path, Path]:
    """
    Export the full decision evidence, recall and compatibility records:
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
    eligible = {r.security.ticker for group in staged_data.universe._by_isin.values()
                for r in group if r.security.exchange == "NSE"} if staged_data else set()
    verified_symbols = len(eligible.intersection(staged_data.symbol_sector_map)) if staged_data else 0
    legacy_symbols = len(eligible.intersection(staged_data.unverified_sector_symbols)) if staged_data else 0
    mapped_symbols = verified_symbols + legacy_symbols
    if universe_equities > 0 and mapped_symbols > 0:
        cov_pct: float | None = round(100.0 * mapped_symbols / universe_equities, 2)
        cov_status = "PARTIAL"
    elif mapped_symbols > 0:
        cov_pct = None
        cov_status = "PARTIAL"
    else:
        cov_pct = 0.0 if universe_equities > 0 else None
        cov_status = "UNAVAILABLE"

    classified = set(staged_data.universe._by_isin).intersection(staged_data.classifications) if staged_data else set()
    sector_map_coverage = {
        "classified_isins": len(classified), "membership_scope": "NSE constituent inventory only",
        "status": cov_status,
        "sector_status": "Partial" if classified else "Missing", "peer_status": "Missing",
        "verified_symbols": verified_symbols, "unverified_symbols": legacy_symbols,
        "mapped_symbols": mapped_symbols,
        "universe_equities": universe_equities,
        "coverage_pct": cov_pct,
        "note": (
            f"NSE sector constituents map covers {mapped_symbols}/{universe_equities} "
            f"({cov_pct:.2f}%). {legacy_symbols} lack receipts and are excluded from comparisons."
            if cov_pct is not None and universe_equities > 0
            else "Sector constituent mapping unavailable or unhydrated in this run."
        ),
    }

    # --- 2. Market context & movers ---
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
            security = deal_security(staged_data, sym, d.security_name)
            row = {
                "security": security.model_dump(),
                "deal_date": d.deal_date,
                "symbol": sym,
                "security_name": d.security_name,
                "client_name": d.client_name,
                "side": d.side,
                "quantity": d.quantity,
                "trade_price": format(d.trade_price, "f"),
                "value_cr": val_cr,
                "sector": staged_data.classifications.get(security.isin, {}).get("sector", "Unmapped"),
                "access_label": _access_label_str(cash_access(staged_data, security)),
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

    # BSE announcements resolved by scrip and verified ISIN only.
    ann_items: list[dict[str, Any]] = []
    seen_ann_keys: set[tuple[str, str, str]] = set()
    raw_ann_count = len(staged_data.bse_announcements) if staged_data else 0
    if staged_data is not None:
        for ann in staged_data.bse_announcements:
            scrip = str(ann.get("SCRIP_CD") or "").strip()
            comp_name = str(ann.get("SLONGNAME") or "").strip()
            subj = str(ann.get("NEWSSUB") or ann.get("HEADLINE") or "").strip()
            news_dt = str(ann.get("DissemDT") or ann.get("NEWS_DT") or ann.get("DT_TM") or "").strip()
            news_id = str(ann.get("NEWSID") or "").strip()
            dedup_key = (news_id, scrip, "") if news_id else (scrip, subj.lower(), news_dt)
            if dedup_key in seen_ann_keys:
                continue
            seen_ann_keys.add(dedup_key)

            sec = staged_data.bse_announcement_listings.get(scrip)
            sym = sec.ticker if sec and sec.exchange == "NSE" else ""
            if sym:
                active_symbols.add(sym)
            access = cash_access(staged_data, sec) if sec else None
            ann_items.append(
                {
                    "news_id": news_id,
                    "scrip_code": scrip,
                    "symbol": sym,
                    "symbol_match": "ISIN" if sym else "",
                    "exchange": sec.exchange if sec else "",
                    "ticker": sec.ticker if sec else "",
                    "series": sec.series if sec else None,
                    "identity_state": sec.identity_state if sec else "Unresolved",
                    "identity_gap": None if sec else "No unambiguous eligible BSE listing",
                    "isin": sec.isin if sec else None,
                    "company_name": comp_name or (sec.issuer_name if sec else ""),
                    "news_dt": news_dt,
                    "category": str(ann.get("CATEGORYNAME") or "").strip(),
                    "subject": subj,
                    "exchange_summary": str(ann.get("MORE") or ann.get("HEADLINE") or "").strip(),
                    "attachment": str(ann.get("ATTACHMENTNAME") or "").strip(),
                    "sector": staged_data.classifications.get(sec.isin, {}).get("sector", "Unmapped") if sec else "Unmapped",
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
            if lbl != "No known special constraint":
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
        "recent_failures": [rec.model_dump() for rec in all_failures],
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
            "cutoff_time_ist": report.scan_window.evidence_cutoff.isoformat() if report.scan_window else report.calendar_gate.cutoff_time_ist,
            "scheduled_cutoff": report.calendar_gate.cutoff_time_ist,
            "observed_coverage_end": (report.scan_window.observed_coverage_end.isoformat()
                                      if report.scan_window and report.scan_window.observed_coverage_end else None),
            "coverage_gap": report.scan_window.gap if report.scan_window else None,
            "issued_at_ist": report.freeze_record.issued_at_ist or None,
            "scan_window": report.scan_window.model_dump(mode="json") if report.scan_window else None,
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
        "evening_parent_statuses": [r.model_dump(mode="json") for r in report.evening_parent_statuses],
        "coverage_gaps": [r.source for r in report.routes_coverage if r.status.value != "Done"],
        "triage_summary": {
            "prior_rejected_theses": [x.model_dump(mode="json") for x in report.prior_rejected_theses],
            "candidates": [c.model_dump(mode="json") for c in report.candidates],
            "accounting": report.accounting.model_dump(),
            "headline_decisions": [d.model_dump() for d in report.headline_decisions],
            "flagged_decisions": [d.model_dump() for d in report.flagged_decisions],
            "developing_restriction_items": [d.model_dump() for d in report.developing_restriction_items],
            "rejected_thesis_items": [d.model_dump() for d in report.rejected_thesis_items],
            "routine_items_count": len(report.routine_items),
            "pending_items_count": len(report.pending_items),
            "routine_items": [r.model_dump(mode="json") for r in report.routine_items],
            "pending_items": [p.model_dump(mode="json") for p in report.pending_items],
        },
        "failure_investigation_templates": failure_templates,
    }

    if report.mode in (RunMode.MORNING_SCAN, RunMode.EVENING_DISCOVERY):
        announcements = digest_payload["incoming_evidence"]["bse_announcements"]
        announcements["count_scope"] = "Staged rows admitted to this scan before deduplication."
        announcements["acquisition"] = (staged_data.bse_announcement_evidence if staged_data else None) or {
            "status": "UNAVAILABLE", "source_rows": None, "reason": "No staged BSE announcement evidence for this scan.",
        }

    if report.mode in (RunMode.MORNING_SCAN, RunMode.EVENING_DISCOVERY) and not closed_daily:
        digest_payload["run_metadata"]["price_session"] = {
            "expected": previous_trading_day(session_date) if report.mode == RunMode.MORNING_SCAN else session_date,
            "nse_equity": sorted({r.session_date for r in staged_data.nse_equity_rows}) if staged_data else [],
            "bse_equity": sorted({r.session_date for r in staged_data.bse_equity_rows}) if staged_data else [],
            "nse_indices": sorted({r.session_date for r in staged_data.indices.values()}) if staged_data else [],
            "gaps": list(staged_data.price_load_errors) if staged_data else ["No staged price data"],
        }

    if staged_data and (staged_data.staging_dir / "ingest_summary.json").is_file():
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
    if getattr(staged_data, "route8_summary", None):
        digest_payload["route8"] = staged_data.route8_summary
    if report.mode == RunMode.WEEKLY_REVIEW and weekend_evidence is not None:
        digest_payload["weekend_reconciliation"] = weekend_evidence
        update = weekend_evidence.get("report", {})
        loaded = digest_payload["run_metadata"]["loaded_sources"]
        loaded.extend(v["weekly"]["file"] for v in update.get("reference", {}).values())
        loaded.extend(update.get("nse", {}).get("weekly", {}).get("files", {}))
        loaded.extend("BSE " + k for k, v in update.get("bse", {}).items() if v["accepted"])
        digest_payload["coverage_gaps"].extend(update.get("gaps", []))
        if not update:
            digest_payload["coverage_gaps"].append(weekend_evidence["reason"])
    digest_path = processed_dir / DIGEST_FILENAME

    # --- 6. Assemble & write sop_v3_recall_summary.json (preserving prior post-market recall) ---
    recall_path = processed_dir / RECALL_SUMMARY_FILENAME
    prior_recall_doc: dict[str, Any] = {}
    if recall_path.exists():
        try:
            prior_recall_doc = json.loads(recall_path.read_text(encoding="utf-8"))
        except Exception:
            prior_recall_doc = {}

    # A standalone export of a frozen report can be regenerated later. Enforce the
    # acquisition cutoff on the staged research run which can introduce new evidence.
    if (staged_data is not None and report.mode == RunMode.MORNING_SCAN and report.scan_window
            and recall_report is None and not closed_daily):
        from titan.pipeline.learning_inputs import prior_recall
        prior_recall_doc["latest_postmarket_recall"] = prior_recall(
            staging_dir, session_date, report.scan_window.evidence_cutoff, prior_recall_doc)
    if closed_daily:
        recall_report = None
    pending_postmarket = report.mode == RunMode.POST_MARKET_REVIEW and not closed_daily and recall_report is None
    if recall_report is not None:
        latest_recall_block: dict[str, Any] | None = recall_report.model_dump()
        recall_status = ("MOVERS_ONLY_NO_VERIFIED_PUBLICATION" if recall_report.publication_verified is not True
                         else "AVAILABLE" if _verified_recall(latest_recall_block, session_date)
                         else "MOVERS_ONLY_NO_VERIFIED_REFERENCE")
    elif closed_daily or pending_postmarket or recall_unavailable_reason:
        previous = prior_recall_doc.get("latest_postmarket_recall")
        prior_date = str(previous.get("session_date") or "") if isinstance(previous, dict) else ""
        valid_date = prior_date < session_date if closed_daily or pending_postmarket else prior_date <= session_date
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

    history_from_disk = _collect_rolling_recall_history(staging_dir, limit=20)
    merged_history_by_date: dict[str, dict[str, Any]] = {}
    for entry in prior_recall_doc.get("rolling_sessions_history") or []:
        sd = str(entry.get("session_date") or "")
        if sd:
            merged_history_by_date[sd] = entry
    for entry in history_from_disk:
        sd = str(entry.get("session_date") or "")
        if sd:
            merged_history_by_date[sd] = entry
    if recall_report is not None:
        merged_history_by_date[recall_report.session_date] = {
            "session_date": recall_report.session_date,
            "eligible_unique_issuers": recall_report.eligible_unique_issuers,
            "top20_gainers_headline": recall_report.top20_gainers_recall.headline_recall_display,
            "top20_gainers_expanded": recall_report.top20_gainers_recall.expanded_recall_display,
            "top20_losers_headline": recall_report.top20_losers_recall.headline_recall_display,
            "top20_losers_expanded": recall_report.top20_losers_recall.expanded_recall_display,
            "missed_movers_count": len(recall_report.missed_top20_gainers)
            + len(recall_report.missed_top20_losers),
        }
    eligible_dates = [d for d in merged_history_by_date if d < session_date or (d == session_date and not (closed_daily or pending_postmarket))]
    rolling_history = [merged_history_by_date[d] for d in sorted(eligible_dates, reverse=True)[:20]]

    if report.mode == RunMode.WEEKLY_REVIEW:
        from titan.pipeline.learning_inputs import verified_input
        verified_days = set()
        # Weekly reports have no discovery scan_window. Use observed coverage, never
        # a later processing time or next-session cutoff, to admit learning inputs.
        info = (weekend_evidence or {}).get("report") or {}
        try:
            proof_cutoff = min(datetime.fromisoformat(info["cutoff"]),
                               datetime.fromisoformat(report.calendar_gate.cutoff_time_ist))
            if proof_cutoff.tzinfo is None or info["weekly"]["day"] != session_date:
                proof_cutoff = None
        except (KeyError, TypeError, ValueError):
            proof_cutoff = None
        for item in history_from_disk:
            day = item.get("session_date")
            if not isinstance(day, str) or not proof_cutoff or day >= session_date:
                continue
            try:
                if datetime.fromisoformat(day).date().isoformat() != day:
                    continue
                path = staging_dir / "pipeline-postmarket" / day / "recall_report.json"
                raw = json.loads(verified_input(staging_dir, path, proof_cutoff))
                if _verified_recall(raw, day):
                    verified_days.add(day)
            except (ValueError, OSError, KeyError, TypeError):
                continue
        rolling_history = _review_history(rolling_history, verified_days)
        if rolling_history and not all(row["verified_for_weekly_scoring"] for row in rolling_history):
            recall_status = "MOVERS_ONLY_UNVERIFIED_RECALL"
        if latest_recall_block and (not isinstance(latest_recall_block, dict)
                or latest_recall_block.get("session_date") not in verified_days
                or not _verified_recall(latest_recall_block, latest_recall_block.get("session_date"))):
            recall_status = "MOVERS_ONLY_UNVERIFIED_RECALL"
            prior_recall_doc["weekly_unverified_source"] = latest_recall_block
            latest_recall_block = None
    recall_payload: dict[str, Any] = {
        "schema_version": RECALL_SCHEMA_VERSION,
        "sop_version": SOP_VERSION_LOCK,
        "generated_at_ist": now_ist,
        "latest_session_date": session_date,
        "latest_run_mode": report.mode.value,
        "recall_status": recall_status,
        "latest_postmarket_recall": latest_recall_block,
        "cohort_performance": _build_cohort_performance(outcome_ledger),
        "run_id": report.run_id, "investigations": [rec.model_dump(mode="json") for rec in all_failures],
        "failure_category_counts": failure_counts,
        "rolling_sessions_history": rolling_history,
    }
    if prior_recall_doc.get("weekly_unverified_source"):
        recall_payload["weekly_unverified_source"] = prior_recall_doc["weekly_unverified_source"]
    if recall_unavailable_reason:
        recall_payload["current_session_recall_unavailable_reason"] = recall_unavailable_reason
    _atomic_write_json(recall_path, recall_payload)

    if report.scan_window and staged_data:
        publish_research(processed_dir, report, staged_data, digest_payload, recall_path, _atomic_write_json)
    _atomic_write_json(digest_path, digest_payload)
    return digest_path, recall_path
