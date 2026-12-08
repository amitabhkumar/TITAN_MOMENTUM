import json

import pytest

from titan.common.calendar_gate import evaluate_calendar_gate
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.outcomes.failures import FailureLedger
from titan.outcomes.reconcile import OutcomeLedger
from titan.pipeline.digest_exporter import export_sop_v3_processed_artifacts
from titan.pipeline.discovery import run_discovery_triage
from titan.pipeline.staged_loader import load_staged_session_data
from titan.schemas.sop_v3_models import FreezeRecord, RunMode, TitanRunReport


DAY = "2026-12-08"


@pytest.fixture
def staged(tmp_path):
    # Only DHRUV has a bar for its exact listing. There are no BSE bars.
    codes = (541302, 503681, 550001, 550002, 599999)
    # Deliberate name collisions must not override a known BSE-only or conflicting scrip.
    names = {550001: "Dhruv Consultancy Services Ltd", 550002: "EL CID Investments Ltd"}
    files = {
        "bse_data/announcements/announcements.json": json.dumps([
            {"SCRIP_CD": code, "NEWSID": str(code), "SLONGNAME": names.get(code, ""),
             "HEADLINE": f"Order win {code}"}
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
    assert [d.security.ticker for d in result.headline_decisions] == ["DHRUV"]
    dhruv = result.headline_decisions[0]
    assert (dhruv.security.exchange, dhruv.security.isin) == ("NSE", "INE506Z01015")
    assert dhruv.extension_review.prior_rise_pct == 6
    pending = {p.security.ticker: p.security for p in result.pending_items}
    assert (pending["ELCIDIN"].isin, pending["ELCIDIN"].series) == ("INE927X01018", "BE")
    bse = pending["550001"]
    assert (bse.exchange, bse.isin, bse.series, bse.segment) == ("BSE", "INE111A01018", "XT", "Restricted")
    for code in ("550002", "599999"):
        assert pending[code].isin == f"UNRESOLVED:{code}"


def test_compact_digest_exports_the_same_exact_identities(staged, tmp_path):
    triage = run_discovery_triage(staged, session_date=DAY, run_id="RUN1")
    mode = RunMode.EVENING_DISCOVERY
    report = TitanRunReport(
        run_id="RUN1", mode=mode, calendar_gate=evaluate_calendar_gate(mode, DAY),
        watermarks=[], routes_coverage=NineRouteCoverageBuilder(DAY).build_matrix(),
        completeness="PRELIMINARY", **vars(triage),
        freeze_record=FreezeRecord(artifact_basename=f"TITAN_V3.0_{DAY}_EVENING_RUN1",
                                   json_state="Unverified", durably_frozen=False),
    )
    path, _ = export_sop_v3_processed_artifacts(
        processed_dir=tmp_path / "processed", report=report, staged_data=staged, staging_dir=tmp_path,
        outcome_ledger=OutcomeLedger(tmp_path / "outcomes.jsonl"), failure_ledger=FailureLedger(tmp_path / "failures.jsonl"),
    )
    announcements = json.loads(path.read_text())["incoming_evidence"]["bse_announcements"]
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
