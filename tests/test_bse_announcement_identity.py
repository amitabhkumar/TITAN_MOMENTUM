import json

import pytest

from titan.common.calendar_gate import evaluate_calendar_gate
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.outcomes.failures import FailureLedger
from titan.outcomes.reconcile import OutcomeLedger
from titan.pipeline.digest_exporter import export_sop_v3_processed_artifacts
from titan.pipeline.discovery import _resolve_security_and_return, run_discovery_triage
from titan.pipeline.staged_loader import load_staged_session_data
from titan.schemas.sop_v3_models import FreezeRecord, RunMode, TitanRunReport


DAY = "2026-12-08"


@pytest.fixture
def staged(tmp_path):
    # Only DHRUV has a bar for its exact listing. There are no BSE bars.
    codes = (541302, 503681, 550001, 550002, 599999)
    # Deliberate name collisions must not override a known BSE-only or conflicting scrip.
    names = {550001: "Dhruv Consultancy Services Ltd", 550002: "EL CID Investments Ltd",
             599999: "Unmapped Issuer Ltd"}
    files = {
        "bse_data/announcements/announcements.json": json.dumps([
            {"SCRIP_CD": code, "NEWSID": str(code), "SLONGNAME": names.get(code, ""),
             "HEADLINE": f"Order win {code}", "ATTACHMENTNAME": f"{code}.pdf",
             "NEWS_DT": f"{DAY}T18:30:00"}
            for code in codes
        ]),
        "bse_data/security_master/security_master.csv": (
            "SCRIP_CD,Scrip_Name,Status,GROUP,ISIN_NUMBER,Segment,Issuer_Name\n"
            "541302,Dhruv Consultancy,Active,B,INE506Z01015,Equity,Dhruv Consultancy Services Ltd\n"
            "503681,EL CID,Active,T,INE927X01018,Equity,EL CID Investments Ltd\n"
            "550001,Example BSE,Active,XT,INE111A01018,Equity,Example BSE Ltd\n"
            "550002,First,Active,B,INE222A01018,Equity,First Ltd\n"
            "550002,Second,Active,B,INE333A01018,Equity,Second Ltd\n"
        ),
        "reference_data/EQUITY_L.csv": (
            "SYMBOL,NAME OF COMPANY,SERIES,ISIN NUMBER\n"
            "DHRUV,Dhruv Consultancy Services Limited,EQ,INE506Z01015\n"
            "ELCIDIN,EL CID Investments Limited,BE,INE927X01018\n"
        ),
        "nse_market_data/sec_bhavdata_full_08122026.csv": (
            "SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY\n"
            "DHRUV,EQ,08-Dec-2026,100,100,110,99,106,1000\n"
            "ELCIDIN,EQ,08-Dec-2026,100,100,160,99,150,1000\n"  # Unrelated series.
        ),
    }
    for name, content in files.items():
        path = tmp_path / "ingest-eod" / DAY / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8-sig" if name.endswith(".csv") else "utf-8")
    return load_staged_session_data(staging_root=tmp_path, ingest_job="ingest-eod", session_date=DAY)


def test_discovery_uses_exact_listing_price_and_keeps_known_unpriced_names_pending(staged):
    result = run_discovery_triage(staged, session_date=DAY, run_id="RUN1")
    assert result.accounting.unique_items == 5
    assert result.accounting.pending_items == 5
    assert result.accounting.assessed_items == 0
    dhruv, prior_return, _ = _resolve_security_and_return(staged, scrip_code="541302")
    assert (dhruv.exchange, dhruv.ticker, dhruv.isin) == ("NSE", "DHRUV", "INE506Z01015")
    assert prior_return == 6
    assert _resolve_security_and_return(staged, scrip_code="503681")[1] is None
    pending = {p.security.ticker: p.security for p in result.pending_items}
    assert (pending["ELCIDIN"].isin, pending["ELCIDIN"].series) == ("INE927X01018", "BE")
    bse = pending["550001"]
    assert (bse.exchange, bse.isin, bse.series, bse.segment) == ("BSE", "INE111A01018", "XT", "Restricted")
    for code in ("550002", "599999"):
        assert pending[code].isin == f"UNRESOLVED:{code}"


def test_compact_digest_exports_the_same_exact_identities(staged, tmp_path):
    staged.bse_announcements.append({
        "NEWSID": "ROUTINE", "SCRIP_CD": 503681, "NEWS_DT": f"{DAY}T18:35:00",
        "HEADLINE": "Intimation of Closure of Trading Window",
    })
    triage = run_discovery_triage(staged, session_date=DAY, run_id="RUN1")
    mode = RunMode.EVENING_DISCOVERY
    report = TitanRunReport(
        run_id="RUN1", mode=mode, calendar_gate=evaluate_calendar_gate(mode, DAY),
        watermarks=[], routes_coverage=NineRouteCoverageBuilder(DAY).build_matrix(),
        completeness="PRELIMINARY", **vars(triage),
        freeze_record=FreezeRecord(artifact_basename=f"TITAN_V3.0_{DAY}_EVENING_RUN1",
                                   json_state="Unverified", durably_frozen=False),
    )
    from datetime import datetime
    from titan.freeze.freezer import LocalFilesystemStorage, freeze_and_verify_report
    report, _ = freeze_and_verify_report(report, storage=LocalFilesystemStorage(tmp_path / "fixture_frozen"))
    assert report.freeze_record.durably_frozen
    # No independent price history for this single-day identity fixture.
    staged.price_basis = {}
    path, _ = export_sop_v3_processed_artifacts(
        observed_cutoff=datetime.fromisoformat(report.calendar_gate.cutoff_time_ist),
        processed_dir=tmp_path / "processed", report=report, staged_data=staged, staging_dir=tmp_path,
        outcome_ledger=OutcomeLedger(tmp_path / "outcomes.jsonl"), failure_ledger=FailureLedger(tmp_path / "failures.jsonl"),
    )
    digest = json.loads(path.read_text())
    summary = digest["triage_summary"]
    assert summary["pending_items_count"] == len(summary["pending_items"]) == 5
    assert summary["routine_items_count"] == len(summary["routine_items"]) == 1
    routine = summary["routine_items"][0]
    assert routine["source_record_id"] == "ROUTINE"
    assert routine["security"]["ticker"] == "ELCIDIN"
    assert routine["specific_routine_reason"]
    pending = {item["source_record_id"]: item for item in summary["pending_items"]}
    assert pending["599999"]["security"]["issuer_name"] == "Unmapped Issuer Ltd"
    for record_id, item in pending.items():
        assert item["attachment"] == f"{record_id}.pdf"
        assert item["public_time"] == f"{DAY}T18:30:00"
        assert item["source"] == "BSE_ANNOUNCEMENTS"
        assert item["is_consequential"]
        assert item["exact_unanswered_question"] and item["why_it_matters"] and item["next_checkpoint"]

    announcements = digest["incoming_evidence"]["bse_announcements"]
    rows = {r["scrip_code"]: r for r in announcements["rows"]}
    for code, expected in {
        "541302": ("DHRUV", "NSE", "DHRUV", "EQ", "INE506Z01015"),
        "503681": ("ELCIDIN", "NSE", "ELCIDIN", "BE", "INE927X01018"),
        "550001": ("", "BSE", "550001", "XT", "INE111A01018"),
    }.items():
        assert tuple(rows[code][k] for k in ("symbol", "exchange", "ticker", "series", "isin")) == expected
    for code in ("550002", "599999"):
        assert not rows[code]["symbol"]


def test_morning_uses_only_an_earlier_eod_security_master(staged, tmp_path):
    previous = tmp_path / "ingest-eod" / "2026-12-07" / "bse_data/security_master"
    previous.mkdir(parents=True)
    master = staged.staging_dir / "bse_data/security_master/security_master.csv"
    (previous / master.name).write_bytes(master.read_bytes())
    master.write_text("SCRIP_CD,ISIN_NUMBER\n", encoding="utf-8")
    morning = tmp_path / "ingest-morning" / DAY
    morning.mkdir(parents=True)
    (staged.staging_dir / "reference_data").rename(morning / "reference_data")
    (morning / "bse_data").mkdir()
    (staged.staging_dir / "bse_data/announcements").rename(morning / "bse_data/announcements")

    loaded = load_staged_session_data(staging_root=tmp_path, ingest_job="ingest-morning", session_date=DAY)
    assert loaded.bse_announcement_listings["541302"].ticker == "DHRUV"
    assert "ingest-eod/2026-12-07/bse_data/security_master/security_master.csv" in loaded.loaded_sources


def test_results_and_orders_keep_their_own_filing_identity_despite_routine_wording(staged):
    # A public attachment and summary are locators and leads; neither proves the filing was assessed.
    base = {
        "SCRIP_CD": 541302, "NEWS_DT": f"{DAY}T18:30:00",
        "HEADLINE": "Please find attached the newspaper publication.",
        "CATEGORYNAME": "Company Update",
    }
    results = dict(base, NEWSID="R1", ATTACHMENTNAME="results.pdf",
                   NEWSSUB="Unaudited Financial Results", SUBCATNAME="Financial Results")
    order = dict(base, NEWSID="O1", ATTACHMENTNAME="order.pdf",
                 NEWSSUB="Award of order", MORE="The order is for supply of equipment.")
    staged.bse_announcements = [results, order, dict(order, NEWSID="O1_COPY")]
    triage = run_discovery_triage(staged, session_date=DAY, run_id="RUN1")
    assert triage.accounting.raw_items == 3
    assert triage.accounting.unique_items == triage.accounting.pending_items == 2
    assert triage.accounting.assessed_items == triage.accounting.routine_items == 0
    pending = {item.attachment: item for item in triage.pending_items}
    assert set(pending) == {"results.pdf", "order.pdf"}
    assert pending["results.pdf"].source_record_id == "R1"
    assert pending["order.pdf"].source_record_id in {"O1", "O1_COPY"}
    assert all(item.is_consequential and item.security.ticker == "DHRUV" for item in pending.values())
    assert pending["results.pdf"].exact_unanswered_question != pending["order.pdf"].exact_unanswered_question
