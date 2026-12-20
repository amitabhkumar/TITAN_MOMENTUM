"""End-to-end tests for Phase 4 staged exchange data -> formal pipelines & manual audit."""
from __future__ import annotations

import hashlib
import json

import pytest
from pathlib import Path

from titan.cli import _run_formal_pipeline_job, _run_manual_command
from titan.freeze.freezer import LocalFilesystemStorage
from titan.ledger.watermarks import WatermarkLedger
from titan.outcomes.failures import FailureLedger
from titan.outcomes.reconcile import OutcomeLedger
from titan.pipeline.weekly import WeeklyReviewLedger
from tests.pdf_storage import DriveLinkPdfStorage


def _seed_staged_eod(staging_root: Path, session_date: str) -> None:
    run_dir = staging_root / "ingest-eod" / session_date
    (run_dir / "reference_data").mkdir(parents=True)
    (run_dir / "nse_market_data").mkdir(parents=True)
    (run_dir / "bse_bhavcopy").mkdir(parents=True)

    (run_dir / "reference_data" / "EQUITY_L.csv").write_text(
        "SYMBOL,NAME OF COMPANY,SERIES,DATE OF LISTING,PAID UP VALUE,MARKET LOT,ISIN NUMBER,FACE VALUE\n"
        "RELIANCE,Reliance Industries Ltd,EQ,29-NOV-1995,10,1,INE002A01018,10\n",
        encoding="utf-8",
    )
    (run_dir / "nse_market_data" / "sec_bhavdata_full_04122026.csv").write_text(
        "SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,TURNOVER_LACS,NO_OF_TRADES,DELIV_QTY,DELIV_PER\n"
        "RELIANCE,EQ,04-Dec-2026,1300.00,1310.00,1375.00,1305.00,1365.00,5000000,67000,120000,3000000,60.0\n",
        encoding="utf-8",
    )
    (run_dir / "bse_bhavcopy" / "BhavCopy_BSE_CM_0_0_0_20261204_F_0000.csv").write_text(
        "TradDt,Src,Sgmt,FinInstrmId,TckrSymb,FinInstrmNm,SctySrs,ISIN,OpnPric,HghPric,LwPric,ClsPric,PrvsClsgPric,TtlTradgVol,TtlTrfVal,TtlNbOfTxsExctd\n"
        "2026-12-04,BSE,CM,543210,BSEONLY,BSE Only Corp,B,INE888A01018,100,112,99,110,100,50000,5400000,400\n",
        encoding="utf-8",
    )


def _add_dated_mover_proof(root: Path) -> None:
    """Supply comparable closes and action receipts in the synthetic two-exchange case."""
    now = root / "ingest-eod" / "2026-12-04"
    for day in ("03", "04"):
        folder = now.parent / f"2026-12-{day}"
        stamp = f"{folder.name}T16:00:00+05:30"
        ref = folder / "reference_data"
        ref.mkdir(parents=True, exist_ok=True)
        master = ref / "EQUITY_L.csv"
        if day == "03":
            master.write_bytes((now / "reference_data" / master.name).read_bytes())
        ca = ref / f"ca_feed_{day}122026.csv"
        ca.write_text("symbol,isin,ex_date,price_factor,ca_type,needs_manual_review,purpose\n")
        url = "https://www.nseindia.com/api/corporates-corporateActions?index=equities&from_date=01-09-2026&to_date=22-12-2026"
        def receipt(p):
            return dict(file=p.name, sha256=hashlib.sha256(p.read_bytes()).hexdigest())
        refs = {k: dict(receipt(f), status="ok", source_url=url) for k,f in [("equity_l",master),("ca_feed",ca)]}
        (ref/"fetch_reference_data_summary.json").write_text(json.dumps(dict(generated_at_ist=stamp,fetches=refs)))
        dest = folder / "bse_data" / "corporate_actions"
        dest.mkdir(parents=True)
        bse = dest / "corporate_actions.csv"
        bse.write_text("scrip_code,exdate,Purpose\n500000,20261105,Dividend\n")
        api = "https://api.bseindia.com/BseIndiaAPI/api/DefaultData/w?Fdate=20260901&TDate=20261222&ddlcategorys=E"
        event = dict(dataset="corporate_actions", finished_at=stamp, requested_report_date=folder.name,
                     window_dates_match=True, status="VALIDATED_DATED_RECORDS",
                     requests=[dict(http_status=200,url=api)], exports=[dict(rows=1,source_url=api,files=[receipt(bse)])])
        summary = dict(finished_at_ist=stamp,date_tag=folder.name,steps=dict(bse_data=dict(manifest=dict(datasets=[event]))))
        (folder/"ingest_summary.json").write_text(json.dumps(summary))
        for venue in ("nse_market_data", "bse_bhavcopy"):
            path, = (now/venue).glob("*.csv")
            raw = path.read_text().replace("Sgmt,FinInstrmId", "Sgmt,FinInstrmTp,FinInstrmId").replace(",CM,543210,",",CM,STK,543210,")
            if day == "04":
                path.write_text(raw)
                continue
            raw = raw.replace("04-Dec-", "03-Dec-").replace("2026-12-04","2026-12-03")
            raw = raw.replace("1310.00,1375.00,1305.00,1365.00","1300.00,1315.00,1285.00,1300.00")
            raw = raw.replace("100,112,99,110,100","100,112,99,100,100")
            dest = folder/venue
            dest.mkdir()
            prior = dest/path.name.replace("04122026","03122026").replace("20261204","20261203")
            prior.write_text(raw)
            item = dict(finished_at=stamp,report_date=folder.name)
            if venue == "nse_market_data":
                item["datasets"] = [dict(receipt(prior),status="VALIDATED_DATED_CSV",dataset="equity_delivery")]
            else:
                item.update(receipt(prior),status="VALIDATED_DOWNLOAD")
            (dest/"manifest.json").write_text(json.dumps(item))


@pytest.mark.parametrize("received, due_at_cutoff", [("16:20:00", True), ("20:45:00", False)])
def test_pipeline_postmarket_and_manual_audit_use_staged_eod_files(tmp_path: Path, received, due_at_cutoff) -> None:
    staging = tmp_path / "staging"
    _seed_staged_eod(staging, "2026-12-04")
    _add_dated_mover_proof(staging)
    for source in ("bse_bhavcopy", "nse_market_data"):
        directory = staging / "ingest-eod" / "2026-12-04" / source
        [csv] = list(directory.glob("*.csv"))
        row = {"sha256": hashlib.sha256(csv.read_bytes()).hexdigest(), "file": csv.name}
        receipt = {"finished_at": f"2026-12-04T{received}+05:30", "report_date": "2026-12-04"}
        if source == "bse_bhavcopy":
            receipt.update(row, status="VALIDATED_DOWNLOAD")
        else:
            receipt["datasets"] = [dict(row, status="VALIDATED_DATED_CSV", dataset="equity_delivery")]
        (directory / "manifest.json").write_text(json.dumps(receipt))

    wl = WatermarkLedger(tmp_path / "watermarks.jsonl")
    frozen = LocalFilesystemStorage(tmp_path / "frozen")
    pdfs = DriveLinkPdfStorage(tmp_path / "pdf")
    outcomes = OutcomeLedger(tmp_path / "outcomes.jsonl")
    failures = FailureLedger(tmp_path / "failures.jsonl")
    weekly = WeeklyReviewLedger(tmp_path / "weekly.jsonl")

    rc_pm = _run_formal_pipeline_job(
        "pipeline-postmarket",
        "2026-12-04",
        watermark_ledger=wl,
        frozen_storage=frozen,
        pdf_storage=pdfs,
        outcome_ledger=outcomes,
        failure_ledger=failures,
        weekly_ledger=weekly,
        staging_dir=staging,
    )
    assert rc_pm == 0

    recall_file = staging / "pipeline-postmarket" / "2026-12-04" / "recall_report.json"
    assert recall_file.exists() == due_at_cutoff
    if due_at_cutoff:
        recall_data = json.loads(recall_file.read_text(encoding="utf-8"))
        assert recall_data["eligible_unique_issuers"] == 2
        assert recall_data["top20_gainers"][0]["ticker"] == "543210"
    else:
        summary = json.loads((tmp_path / "processed" / "sop_v3_recall_summary.json").read_bytes())
        assert summary["recall_status"] == "AWAITING_VERIFIED_POSTMARKET_CLOSES"

    rc_audit = _run_manual_command(
        "audit-missed-mover",
        "2026-12-04",
        None,
        watermark_ledger=wl,
        outcome_ledger=outcomes,
        failure_ledger=failures,
        frozen_dir=tmp_path / "frozen",
        staging_dir=staging,
    )
    assert rc_audit == 0
