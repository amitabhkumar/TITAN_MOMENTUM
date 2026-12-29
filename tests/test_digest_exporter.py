from __future__ import annotations

import json
from pathlib import Path

from tests.test_cli_pipeline_e2e import _seed_staged_eod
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
from tests.pdf_storage import DriveLinkPdfStorage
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
        "INFY,INE009A01021,NIFTY IT,2026-12-07,https://nsearchives.nseindia.com/content/indices/ind_niftyitlist.csv\n",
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
                        "band_snapshot_status": "NO_FIXED_BAND_REPORTED",
                        "target_date": "2026-12-07",
                        "reg1_effective_date": "2026-12-07",
                        "band_effective_date": "2026-12-07",
                        "band_effective_status": "ROW_MATCH_VERIFIED",
                        "trading_access": "No known special constraint",
                        "pending_checks": [],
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
    # Exact production nested schema of eq_band_changes_*.csv.effective.json
    (run_dir / "nse_reports" / "eq_band_changes_07122026.csv.effective.json").write_text(
        json.dumps(
            {
                "status": "OK",
                "effective_date": "2026-12-07",
                "records": [
                    {
                        "csv_record": {
                            "Sr. No": "1",
                            "Symbol": "CORONA",
                            "Series": "EQ",
                            "Security Name": "CORONA Remedies Limited",
                            "From": "20",
                            "To": "10",
                        },
                        "official_record": {
                            "effectiveDate": "07-DEC-2026",
                            "fromPriceBand": "20",
                            "secName": "CORONA Remedies Limited",
                            "symbol": "CORONA",
                            "toPriceBand": "10",
                        },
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
                    "SLONGNAME": "Infosys Ltd",
                    "NEWSSUB": "Infosys wins USD 500M multi-year cloud contract",
                    "NEWS_DT": "2026-12-07T07:10:00+05:30",
                    "CATEGORYNAME": "Company Update",
                    "ATTACHMENTNAME": "infy_deal.pdf",
                },
                {
                    "NEWSID": "N1",
                    "SCRIP_CD": "500209",
                    "SLONGNAME": "Infosys Ltd",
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
    announcements = staging_dir / "ingest-morning/2026-12-07/bse_data/announcements/announcements.json"
    on_time = json.loads(announcements.read_bytes())
    announcements.write_text(json.dumps(on_time + [dict(on_time[0], NEWSID="LATE", DissemDT="2026-12-07T08:30:01")]))
    (announcements.parents[2] / "routes_coverage.json").write_text(json.dumps([{
        "route_id": 5, "status": "Done", "source": "BSE announcements", "window": "07:10 IST", "scope": "BSE filings",
    }]))

    rc = _run_formal_pipeline_job(
        "pipeline-morning",
        "2026-12-07",
        watermark_ledger=WatermarkLedger(ledger_dir / "watermarks.jsonl"),
        frozen_storage=LocalFilesystemStorage(frozen_dir),
        pdf_storage=DriveLinkPdfStorage(pdf_dir),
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

    sec_cov = digest["sector_map_coverage"]
    assert sec_cov["status"] == "PARTIAL"
    assert sec_cov["mapped_symbols"] == 1
    assert sec_cov["universe_equities"] == 4
    assert sec_cov["coverage_pct"] == 25.0

    ev = digest["incoming_evidence"]
    assert ev["block_deals"]["total_count"] == 1
    assert ev["block_deals"]["rows"][0]["symbol"] == "CORONA"
    assert ev["block_deals"]["rows"][0]["value_cr"] == 256.21
    assert ev["corporate_actions"]["total_count"] == 1

    # Nested eq_band_changes parsed cleanly with zero blank fields
    assert ev["price_band_changes"]["total_count"] == 1
    band_row = ev["price_band_changes"]["records"][0]
    assert band_row["symbol"] == "CORONA"
    assert band_row["series"] == "EQ"
    assert band_row["from_band"] == "20"
    assert band_row["to_band"] == "10"

    # A display name and sector alone cannot establish cash eligibility.
    assert ev["bse_announcements"]["total_raw"] == 2
    assert ev["bse_announcements"]["total_unique"] == 1
    evidence = ev["bse_announcements"]["acquisition"]
    assert evidence["status"] == "UNVERIFIED_SOURCE" and evidence["excluded_after_cutoff"] == 1
    event_route = next(r for r in digest["routes_coverage"] if r["route_id"] == 5)
    assert event_route["status"] == "Partial" and "no acquisition receipt" in event_route["source"]
    ann_row = ev["bse_announcements"]["rows"][0]
    assert ann_row["symbol"] == "INFY"
    assert ann_row["sector"] == "NIFTY IT"
    assert ann_row["access_label"] == "Unknown"
    assert digest["listing_scope"]["grants_access"] is False

    # Neither synthetic access record binds to a dated master.
    surv = ev["surveillance_restrictions"]
    assert surv["non_full_total"] == 2
    assert surv["active_evidence_restrictions_count"] == 2
    assert {r["symbol"] for r in surv["active_evidence_restrictions"]} == {"CORONA", "INFY"}
    assert all(r["label"] == "Unknown" for r in surv["active_evidence_restrictions"])
    assert len(digest["failure_investigation_templates"]["canonical_categories"]) == 9

    recall = json.loads(recall_file.read_text(encoding="utf-8"))
    assert recall["recall_status"] == "AWAITING_POSTMARKET_EOD_BHAVCOPY"
    assert recall["latest_postmarket_recall"] is None
    assert "Pre-Open Issued" in recall["cohort_performance"] or len(recall["cohort_performance"]) == 3

    # Verify prior post-market recall is preserved across subsequent ephemeral morning runs
    frozen_json = next(p for p in frozen_dir.glob("TITAN_V3.0_*.json") if not p.name.endswith(".freeze_receipt.json"))
    rep = TitanRunReport.model_validate_json(frozen_json.read_text(encoding="utf-8"))
    from datetime import datetime
    from hashlib import sha256
    from titan.schemas.sop_v3_models import FreezeRecord
    verified = FreezeRecord.model_validate_json(next(frozen_dir.glob("*.freeze_receipt.json")).read_bytes())
    assert verified.durably_frozen and verified.json_sha256 == sha256(frozen_json.read_bytes()).hexdigest()
    rep = rep.model_copy(update={"freeze_record": verified})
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
    # A prior independently verified report remains in history.
    sample_recall = MissedMoverRecallReport(
        recall_available=True,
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
        observed_cutoff=datetime.fromisoformat(rep.calendar_gate.cutoff_time_ist),
        staged_data=None,
        staging_dir=staging_dir,
        outcome_ledger=OutcomeLedger(ledger_dir / "outcomes.jsonl"),
        failure_ledger=FailureLedger(ledger_dir / "failures.jsonl"),
        recall_report=sample_recall,
    )
    export_sop_v3_processed_artifacts(
        processed_dir=processed_dir,
        report=rep,
        observed_cutoff=datetime.fromisoformat(rep.calendar_gate.cutoff_time_ist),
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


def test_evening_pipeline_runs_sop17_recall_and_populates_market_movers(tmp_path: Path) -> None:
    staging_dir = tmp_path / "staging"
    _seed_staged_eod(staging_dir, "2026-12-04")

    # Real comparison needs two dated bars and their receipts. Keep the
    # existing one-day BSE sample in the fixture as an unverified control.
    import hashlib
    market = staging_dir / "ingest-eod"
    latest = market / "2026-12-04"
    prior = market / "2026-12-03"
    (prior / "nse_market_data").mkdir(parents=True)
    (prior / "reference_data").mkdir()
    previous = prior / "nse_market_data" / "sec_bhavdata_full_03122026.csv"
    current = latest / "nse_market_data" / "sec_bhavdata_full_04122026.csv"
    previous.write_text(
        current.read_text().splitlines()[0] + "\n"
        "RELIANCE,EQ,03-Dec-2026,1290,1295,1310,1280,1300,10000,130,200,4000,40\n",
        encoding="utf-8",
    )
    (prior / "reference_data" / "EQUITY_L.csv").write_bytes(
        (latest / "reference_data" / "EQUITY_L.csv").read_bytes()
    )

    def receipt(p, status="ok"):
        return dict(file=p.name, sha256=hashlib.sha256(p.read_bytes()).hexdigest(), status=status)

    for day, path in [(prior, previous), (latest, current)]:
        stamp = day.name + "T16:00:00+05:30"
        (day / "ingest_summary.json").write_text(json.dumps(
            dict(job="ingest-eod", date_tag=day.name, finished_at_ist=stamp, steps={})
        ))
        (path.parent / "manifest.json").write_text(json.dumps(dict(
            finished_at=stamp, report_date=day.name, datasets=[receipt(path, "VALIDATED_DATED_CSV")]
        )))
        ref = day / "reference_data"
        fetches = dict(equity_l=receipt(ref / "EQUITY_L.csv"))
        if day == latest:
            feed = ref / "ca_feed_04122026.csv"
            feed.write_text("symbol,isin,ca_type,ex_date,price_factor,needs_manual_review,purpose\n")
            fetches["ca_feed"] = dict(receipt(feed), source_url=(
                "https://www.nseindia.com/api/corporates-corporateActions"
                "?index=equities&from_date=01-09-2026&to_date=10-12-2026"))
        (ref / "fetch_reference_data_summary.json").write_text(json.dumps(
            dict(generated_at_ist=stamp, fetches=fetches)
        ))

    rc = _run_formal_pipeline_job(
        "pipeline-evening",
        "2026-12-04",
        watermark_ledger=WatermarkLedger(tmp_path / "watermarks.jsonl"),
        frozen_storage=LocalFilesystemStorage(tmp_path / "frozen"),
        pdf_storage=DriveLinkPdfStorage(tmp_path / "pdf"),
        outcome_ledger=OutcomeLedger(tmp_path / "outcomes.jsonl"),
        failure_ledger=FailureLedger(tmp_path / "failures.jsonl"),
        weekly_ledger=WeeklyReviewLedger(tmp_path / "weekly.jsonl"),
        staging_dir=staging_dir,
    )
    assert rc == 0

    recall_json = staging_dir / "pipeline-postmarket" / "2026-12-04" / "recall_report.json"
    assert recall_json.exists()

    digest = json.loads((tmp_path / "processed" / DIGEST_FILENAME).read_text(encoding="utf-8"))
    assert digest["market_movers"]["eligible_unique_equities"] > 0
    assert len(digest["market_movers"]["top_gainers"]) > 0
    assert [m["symbol"] for m in digest["market_movers"]["top_gainers"]] == ["RELIANCE"]
    assert digest["market_movers"]["top_gainers"][0]["return_pct"] == 5.0

    recall = json.loads((tmp_path / "processed" / RECALL_SUMMARY_FILENAME).read_text(encoding="utf-8"))
    # This fixture contains prices but no issued forecast list. Section 4
    # keeps the independent universe while withholding performance.
    assert recall["recall_status"] == "AWAITING_VERIFIED_ISSUANCE"
    current = recall["latest_postmarket_recall"]
    assert current["recall_available"] is False
    assert current["eligible_unique_issuers"] > 0
    assert current["top20_gainers_recall"]["denominator"] > 0
    assert current["top20_gainers_recall"]["headline_hits"] is None
    assert current["top20_gainers_recall"]["expanded_recall_pct"] is None
    assert current["missed_top20_gainers"] == []
    assert json.loads(recall_json.read_bytes()) == current
    assert recall["latest_postmarket_recall"]["session_date"] == "2026-12-04"
    assert recall["rolling_sessions_history"] == []
    assert "issuance" in recall["current_session_recall_unavailable_reason"]
