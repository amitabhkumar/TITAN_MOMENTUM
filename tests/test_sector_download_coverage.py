from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from titan.ingest import reference_data
from titan.ingest.coverage import NineRouteCoverageBuilder
from titan.ledger.watermarks import WatermarkLedger
from titan.schemas.sop_v3_models import RouteStatus


def test_two_sector_files_use_published_index_constituent_links(tmp_path, monkeypatch):
    expected = {
        "Nifty Financial Services": "https://www.niftyindices.com/IndexConstituent/ind_niftyfinancelist.csv",
        "Nifty Private Bank": "https://www.niftyindices.com/IndexConstituent/ind_nifty_privatebanklist.csv",
    }
    indices = [pair for pair in reference_data.SECTOR_INDICES if pair[1] in expected]
    monkeypatch.setattr(reference_data, "SECTOR_INDICES", indices)
    session = Mock()
    session.get.return_value = SimpleNamespace(status_code=200, content=b"Symbol,ISIN Code\nTEST,INEXAMPLE001\n")
    result = reference_data.fetch_symbol_sector_map(session, tmp_path, "2026-12-09")
    assert {name: call.args[0] for (_, name), call in zip(indices, session.get.call_args_list, strict=True)} == expected
    assert result["status"] == "ok" and result["indices_loaded"] == 2


@pytest.mark.parametrize("status,body,complete", [
    (404, b"", False),
    (200, b"Symbol,ISIN Code\n", False),
    (200, b"Symbol,ISIN Code\nALPHA,INEXAMPLE001\n", True),
])
def test_sector_downloads_count_actual_constituents(tmp_path, monkeypatch, status, body, complete):
    monkeypatch.setattr(reference_data, "SECTOR_INDICES", [("one", "One"), ("two", "Two")])
    for name in ["fetch_equity_l", "fetch_ca_feed", "fetch_etf_list"]:
        monkeypatch.setattr(reference_data, name, Mock(return_value={"status": "ok", "rows": 3}))
    sess = Mock()
    sess.get.side_effect = [
        SimpleNamespace(status_code=200, content=b"Symbol,ISIN Code\nALPHA,INEXAMPLE001\n"),
        SimpleNamespace(status_code=status, content=body),
    ]
    ledger = WatermarkLedger(tmp_path / "watermarks.jsonl")
    routes = NineRouteCoverageBuilder("test session")
    summary = reference_data.run_reference_data_ingest(
        output_dir=tmp_path, session=sess, watermark_ledger=ledger, coverage_builder=routes,
    )
    result = summary["fetches"]["symbol_sector_map"]
    assert result["indices_expected"] == 2
    assert result["indices_loaded"] == (2 if complete else 1)
    assert result["unique_symbols"] == 1
    assert summary["status"] == ("COMPLETE" if complete else "PARTIAL")
    watermark = ledger.load_latest_by_source()["NSE_SECTOR_MAP"]
    assert watermark.status == (RouteStatus.DONE if complete else RouteStatus.PARTIAL)
    assert (watermark.last_successful_coverage != "NONE") == complete
    assert "1/3" in next(route.source for route in routes.build_matrix() if route.route_id == 8)
