"""Source coverage for a morning with reused prices and no new exchange collection."""
from datetime import date, datetime
from unittest.mock import Mock

from titan.ingest import nse_market_data, bse_bhavcopy
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.ingest.prior_close import record_close_sources
from titan.ingest.orchestrator import run_ingest_job
from titan.schemas.sop_v3_models import RouteStatus
from tests.test_collection_windows import complete, seed_close


def test_prior_session_reuse_reports_sources_only(tmp_path, monkeypatch):
    seed_close(tmp_path, date(2026, 12, 11))
    deny = Mock(side_effect=AssertionError("Do not refetch validated files"))
    monkeypatch.setattr(nse_market_data, "collect", deny)
    monkeypatch.setattr(bse_bhavcopy, "run_bse_bhavcopy_ingest", deny)
    builder = NineRouteCoverageBuilder(default_window="Unverified")
    run_ingest_job("ingest-morning", now_ist=datetime.fromisoformat("2026-12-14T07:20+05:30"),
                   staging_root=tmp_path, coverage_builder=builder,
                   connectors_override={k: complete for k in ("nse_deals", "nse_reports", "bse_data", "reference_data")})
    rows = {v.route_id: v for v in builder.build_matrix()}
    assert set(rows) == set(range(1, 10))
    assert all(rows[j].status == RouteStatus.PARTIAL for j in (1, 2, 3, 4, 8))
    assert "REUSED" in rows[1].source and "2026-12-11" in rows[1].window
    assert "BSE" in rows[1].source and "NSE" in rows[1].source
    assert "BSE" not in rows[3].source and "indices" not in rows[3].source
    assert rows[7].status == RouteStatus.UNAVAILABLE
    deny.assert_not_called()


def test_absent_or_unverified_file_has_no_credit():
    builder = NineRouteCoverageBuilder(default_window="Unknown")
    record_close_sources(builder, date(2026, 12, 11), {
        "bse": {"status": "UNAVAILABLE"},
        "equity_delivery": {"status": "REUSED", "file": "missing.csv"},
    })
    assert all(r.status == RouteStatus.UNAVAILABLE for r in builder.build_matrix())
