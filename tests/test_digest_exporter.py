from __future__ import annotations

import json
from pathlib import Path

from titan.cli import _run_formal_pipeline_job
from titan.freeze.freezer import LocalFilesystemStorage
from titan.ledger.watermarks import WatermarkLedger
from titan.outcomes.failures import FailureLedger
from titan.outcomes.recall import MissedMoverRecallReport, RecallMetricSummary
from titan.outcomes.reconcile import OutcomeLedger
from titan.pipeline.digest_exporter import (
    DIGEST_FILENAME,
    RECALL_SUMMARY_FILENAME,
    export_sop_v3_processed_artifacts,
)
from titan.pipeline.weekly import WeeklyReviewLedger
from titan.render.pdf_delivery import LocalPdfStorage
from titan.schemas.sop_v3_models import TitanRunReport


def _seed_morning_staging(staging_root: Path, session_date: str = "2026-12-07") -> None:
    run_dir = staging_root / "ingest-morning" / session_date
    (run_dir / "reference_data").mkdir(parents=True)
    (run_dir / "nse_deals").mkdir(parents=True)
    (run_dir / "nse_reports").mkdir(parents=True)
    (run_dir / "bse_data" / "announcements").mkdir(parents=True)

    (run_dir / "reference_data" / "EQUITY_L.csv").write_text(
        "SYMBOL,NAME OF COMPANY, SERIES, DATE OF LISTING, PAID UP VALUE, MARKET LOT, ISIN NUMBER, FACE VALUE\n"
        "CORONA,CORONA Remedies Limited,EQ,01-JAN-2020,10,1,INE000A01011,10\n"
        "INFY,Infosys Limited,EQ,01-JAN-2000,5,1,INE009A01021,5\n"
        "TCS,Tata Consultancy Services Limited,EQ,01-JAN-2004,1,1,INE467B01029,1\n"
        "RELIANCE,Reliance Industries Limited,EQ,01-JAN-1995,10,1,INE002A01018,10\n",
        encoding="utf-8",
    )
    (run_dir / "reference_data" / "symbol_sector_map.csv").write_text(
        "symbol,isin,sector_index_name,sector_effective_date,source_url\n"
        "INFY,INE009A01021,NIFTY IT,2026-12-07,https://nseindia.com\n",
        encoding="utf-8",
    )
    (run_dir / "reference_data" / "ca_feed_07122026.csv").write_text(
        "symbol,isin,ex_date,purpose,price_factor,ca_type\n"
        "INFY,INE009A01021,2026-12-10,Interim Dividend,1.0,DIVIDEND\n",
        encoding="utf-8",
    )
    (run_dir / "nse_deals" / "block_deals_04122026.csv").write_text(
        '"Date ","Symbol ","Security Name ","Client Name ","Buy / Sell ",'
        '"Quantity Traded ","Trade Price / Wght. Avg. Price ","Remarks "\n'
        '"04-DEC-2026","CORONA","CORONA Remedies Limited","HDFC MUTUAL FUND","BUY","11,55,926","2,216.50",\n',
        encoding="utf-8",
    )
    (run_dir / "nse_deals" / "manifest.json").write_text(
        json.dumps({"datasets": [{"dataset": "block_deals", "requested_date": "2026-12-04"}]}),
        encoding="utf-8",
    )
    (run_dir / "nse_reports" / "security_access_evidence.json").write_text(
        json.dumps(
            {
                "report_date": "2026-12-04",
                "target_date": "2026-12-07",
                "records": [
                    {
                        "symbol": "INFY",
                        "series": "EQ",
                        "master_snapshot": {"blockers": []},
                        "gsm_esm_constraints": {"rules": [], "blockers": []},
                        "band_percent_raw": "No Band",
                        "band_snapshot_status": "OK",
                    },
                    {
                        "symbol": "CORONA",
                        "series": "EQ",
                        "master_snapshot": {"blockers": []},
                        "gsm_esm_constraints": {
                            "rules": [{"rule": "LT-ASM Stage 1"}],
                            "blockers": [],
                        },
                        "band_percent_raw": "10",
                        "band_snapshot_status": "OK",
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    (run_dir / "nse_reports" / "eq_band_changes_07122026.csv.effective.json").write_text(
        json.dumps(
            {
                "effective_date": "2026-12-07",
                "records": [
                    {
                        "symbol": "CORONA",
                        "series": "EQ",
                        "security_name": "CORONA Remedies Limited",
                        "from_band": "20",
                        "to_band": "10",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    (run_dir / "bse_data" / "announcements" / "announcements.json").write_text(
        json.dumps(
            [
                {
                    "NEWSID": "N1",
                    "SCRIP_CD": "500209",
                    "SLONGNAME": "Infosys Limited",
                    "NEWSSUB": "Infosys wins USD 500M multi-year cloud contract",
                    "NEWS_DT": "2026-12-07T07:10:00+05:30",
                    "CATEGORYNAME": "Company Update",
                    "ATTACHMENTNAME": "infy_deal.pdf",
                },
                {
                    "NEWSID": "N1",
                    "SCRIP_CD": "500209",
                    "SLONGNAME": "Infosys Limited",
                    "NEWSSUB": "Infosys wins USD 500M multi-year cloud contract",
                    "NEWS_DT": "2026-12-07T07:10:00+05:30",
                    "CATEGORYNAME": "Company Update",
                    "ATTACHMENTNAME": "infy_deal.pdf",
                },
            ]
        ),
        encoding="utf-8",
    )


def test_morning_pipeline_exports_complete_compact_digest_and_preserves_recall(tmp_path: Path) -> None:
    staging_dir = tmp_path / "staging"
    frozen_dir = tmp_path / "frozen"
    pdf_dir = tmp_path / "pdf"
    ledger_dir = tmp_path / "ledger"
    _seed_morning_staging(staging_dir, "2026-12-07")

    rc = _run_formal_pipeline_job(
        "pipeline-morning",
        "2026-12-07",
        watermark_ledger=WatermarkLedger(ledger_dir / "watermarks.jsonl"),
        frozen_storage=LocalFilesystemStorage(frozen_dir),
        pdf_storage=LocalPdfStorage(pdf_dir),
        outcome_ledger=OutcomeLedger(ledger_dir / "outcomes.jsonl"),
        failure_ledger=FailureLedger(ledger_dir / "failures.jsonl"),
        weekly_ledger=WeeklyReviewLedger(ledger_dir / "weekly.jsonl"),
        staging_dir=staging_dir,
    )
    assert rc == 0

    processed_dir = tmp_path / "processed"
    digest_file = processed_dir / DIGEST_FILENAME
    recall_file = processed_dir / RECALL_SUMMARY_FILENAME
    assert digest_file.exists()
    assert recall_file.exists()

    digest = json.loads(digest_file.read_text(encoding="utf-8"))
    assert digest["run_metadata"]["mode"] == "MORNING_SCAN"
    assert digest["run_metadata"]["session_date"] == "2026-12-07"
    assert len(digest["routes_coverage"]) == 9

    # Honest Gate 4 sector coverage (1 / 4 = 25.0%)
    sec_cov = digest["sector_map_coverage"]
    assert sec_cov["status"] == "PARTIAL"
    assert sec_cov["mapped_symbols"] == 1
    assert sec_cov["universe_equities"] == 4
    assert sec_cov["coverage_pct"] == 25.0

    # Zero silent drops on Friday block deal, corporate action, band change, deduplicated announcements
    ev = digest["incoming_evidence"]
    assert ev["block_deals"]["total_count"] == 1
    assert ev["block_deals"]["rows"][0]["symbol"] == "CORONA"
    assert ev["block_deals"]["rows"][0]["value_cr"] == 256.21
    assert ev["corporate_actions"]["total_count"] == 1
    assert ev["price_band_changes"]["total_count"] == 1
    assert ev["bse_announcements"]["total_raw"] == 2
    assert ev["bse_announcements"]["total_unique"] == 1
    surv = ev["surveillance_restrictions"]
    assert surv["non_full_total"] == 1
    assert surv["active_evidence_restrictions_count"] == 1
    assert surv["active_evidence_restrictions"][0]["symbol"] == "CORONA"
    assert surv["active_evidence_restrictions"][0]["label"] != "No known special constraint"
    assert len(digest["failure_investigation_templates"]["canonical_categories"]) == 9

    recall = json.loads(recall_file.read_text(encoding="utf-8"))
    assert recall["recall_status"] == "AWAITING_POSTMARKET_EOD_BHAVCOPY"
    assert recall["latest_postmarket_recall"] is None

    # Verify prior post-market recall is preserved across subsequent ephemeral morning runs
    frozen_json = next(p for p in frozen_dir.glob("TITAN_V3.0_*.json") if not p.name.endswith(".freeze_receipt.json"))
    rep = TitanRunReport.model_validate_json(frozen_json.read_text(encoding="utf-8"))
    zero_metric = RecallMetricSummary(
        label="test",
        denominator=20,
        headline_hits=4,
        headline_recall_pct=20.0,
        headline_recall_display="4/20 (20.0%)",
        expanded_hits=7,
        expanded_recall_pct=35.0,
        expanded_recall_display="7/20 (35.0%)",
    )
    sample_recall = MissedMoverRecallReport(
        session_date="2026-12-04",
        eligible_unique_issuers=2500,
        top20_gainers_recall=zero_metric,
        top20_losers_recall=zero_metric,
        secondary_abs_move_ge_5pct_positive=zero_metric,
        secondary_abs_move_ge_5pct_negative=zero_metric,
        secondary_rvol20_ge_3_positive=zero_metric,
        secondary_rvol20_ge_3_negative=zero_metric,
        top20_gainers=[],
        top20_losers=[],
        missed_top20_gainers=[],
        missed_top20_losers=[],
    )
    export_sop_v3_processed_artifacts(
        processed_dir=processed_dir,
        report=rep,
        staged_data=None,
        staging_dir=staging_dir,
        outcome_ledger=OutcomeLedger(ledger_dir / "outcomes.jsonl"),
        failure_ledger=FailureLedger(ledger_dir / "failures.jsonl"),
        recall_report=sample_recall,
    )
    # Run again with recall_report=None (morning run) -> must preserve 2026-12-04 recall
    export_sop_v3_processed_artifacts(
        processed_dir=processed_dir,
        report=rep,
        staged_data=None,
        staging_dir=staging_dir,
        outcome_ledger=OutcomeLedger(ledger_dir / "outcomes.jsonl"),
        failure_ledger=FailureLedger(ledger_dir / "failures.jsonl"),
        recall_report=None,
    )
    carried = json.loads(recall_file.read_text(encoding="utf-8"))
    assert carried["recall_status"] == "CARRIED_FORWARD_FROM_PRIOR_POSTMARKET"
    assert carried["latest_postmarket_recall"]["session_date"] == "2026-12-04"
    assert carried["rolling_sessions_history"][0]["top20_gainers_headline"] == "4/20 (20.0%)"
