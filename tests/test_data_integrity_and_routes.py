from __future__ import annotations

import json
from pathlib import Path
import pytest

from titan.ingest.bse_data import BSE_DATASET_TO_ROUTE
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.pipeline.discovery import run_discovery_triage
from titan.pipeline.staged_loader import load_staged_session_data
from titan.schemas.sop_v3_models import RouteStatus


SAMPLE_BLOCK_CSV = (
    '"Date ","Symbol ","Security Name ","Client Name ","Buy / Sell ",'
    '"Quantity Traded ","Trade Price / Wght. Avg. Price ","Remarks "\n'
    '"04-DEC-2026","CORONA","CORONA Remedies Limited","HDFC MUTUAL FUND","BUY","11,55,926","2,216.50",\n'
    '"04-DEC-2026","CORONA","CORONA Remedies Limited","SEPIA INVESTMENTS LIMITED","SELL","11,55,926","2,216.50",\n'
)

SAMPLE_BULK_CSV = (
    '"Date ","Symbol ","Security Name ","Client Name ","Buy / Sell ",'
    '"Quantity Traded ","Trade Price / Wght. Avg. Price ","Remarks "\n'
    '"04-DEC-2026","AEROPLANE","Amir Chand Jag Kum (E) L","L7 HITECH PRIVATE LIMITED","BUY","2,38,000","252.18","-"\n'
)

HEADER_ONLY_CSV = (
    '"Date ","Symbol ","Security Name ","Client Name ","Buy / Sell ",'
    '"Quantity Traded ","Trade Price / Wght. Avg. Price ","Remarks "\n'
)


def test_monday_morning_loads_friday_nse_deals_into_discovery(tmp_path: Path) -> None:
    run_dir = tmp_path / "ingest-morning" / "2026-12-07"
    deals_dir = run_dir / "nse_deals"
    deals_dir.mkdir(parents=True)
    (deals_dir / "block_deals_04122026.csv").write_text(SAMPLE_BLOCK_CSV, encoding="utf-8")
    (deals_dir / "bulk_deals_04122026.csv").write_text(SAMPLE_BULK_CSV, encoding="utf-8")
    (deals_dir / "manifest.json").write_text(
        json.dumps(
            {
                "datasets": [
                    {"dataset": "bulk_deals", "requested_date": "2026-12-04"},
                    {"dataset": "block_deals", "requested_date": "2026-12-04"},
                ]
            }
        ),
        encoding="utf-8",
    )

    staged = load_staged_session_data(
        staging_root=tmp_path,
        ingest_job="ingest-morning",
        session_date="2026-12-07",
    )
    assert len(staged.nse_deals) == 3
    assert {d.deal_date for d in staged.nse_deals} == {"2026-12-04"}
    assert {d.symbol for d in staged.nse_deals} == {"CORONA", "AEROPLANE"}

    triage = run_discovery_triage(
        staged,
        session_date="2026-12-07",
        run_id="TEST01",
    )
    rendered = repr(triage)
    assert "HDFC MUTUAL FUND" in rendered
    assert "L7 HITECH PRIVATE LIMITED" in rendered


def test_header_only_deal_csv_loads_zero_without_error(tmp_path: Path) -> None:
    deals_dir = tmp_path / "ingest-morning" / "2026-12-07" / "nse_deals"
    deals_dir.mkdir(parents=True)
    (deals_dir / "block_deals_04122026.csv").write_text(HEADER_ONLY_CSV, encoding="utf-8")

    staged = load_staged_session_data(
        staging_root=tmp_path,
        ingest_job="ingest-morning",
        session_date="2026-12-07",
    )
    assert staged.nse_deals == []
    assert "block_deals_04122026.csv" in staged.loaded_sources


def test_corrupt_non_empty_deal_csv_fails_loudly(tmp_path: Path) -> None:
    deals_dir = tmp_path / "ingest-morning" / "2026-12-07" / "nse_deals"
    deals_dir.mkdir(parents=True)
    bad_csv = SAMPLE_BULK_CSV.replace("04-DEC-2026", "01-DEC-2026")
    (deals_dir / "bulk_deals_04122026.csv").write_text(bad_csv, encoding="utf-8")

    with pytest.raises(ValueError):
        load_staged_session_data(
            staging_root=tmp_path,
            ingest_job="ingest-morning",
            session_date="2026-12-07",
        )


def test_canonical_bse_route_alignment() -> None:
    expected = {
        "announcements": 5,
        "delivery": 3,
        "bulk_block": 6,
        "shareholding": 6,
        "pledges": 6,
        "corporate_actions": 9,
        "high_low": 4,
        "breadth": 8,
        "market_quotes": 1,
        "asm": 9,
        "gsm": 9,
        "var_margin": 9,
        "regulatory_files": 9,
        "price_bands": 9,
        "security_master": 9,
    }
    assert BSE_DATASET_TO_ROUTE == expected


def test_coverage_builder_merges_multiple_sources_without_overwriting() -> None:
    cb = NineRouteCoverageBuilder(default_window="2026-12-07T08:30:00+05:30")
    cb.record_route(9, status=RouteStatus.DONE, source="NSE All Reports (OK)")
    cb.record_route(9, status=RouteStatus.DONE, source="BSE (asm=OK, gsm=OK)")
    cb.record_route(9, status=RouteStatus.DONE, source="NSE Corporate Actions (ok)")
    cb.record_route(1, status=RouteStatus.PARTIAL, source="Post-market snapshots")
    cb.record_route(1, status=RouteStatus.DONE, source="BSE (market_quotes=OK)")
    cb.record_route(8, status=RouteStatus.PARTIAL, source="NSE Sector Constituents (ok, 196/2651 (7.39%))")

    matrix = {r.route_id: r for r in cb.build_matrix()}
    assert matrix[9].status == RouteStatus.DONE
    assert "NSE All Reports (OK)" in matrix[9].source
    assert "BSE (asm=OK, gsm=OK)" in matrix[9].source
    assert "NSE Corporate Actions (ok)" in matrix[9].source
    assert matrix[1].status == RouteStatus.PARTIAL
    assert matrix[8].status == RouteStatus.PARTIAL
