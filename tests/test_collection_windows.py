import json
from datetime import date, datetime
from unittest.mock import Mock

import pytest

from tests.test_closed_session_prices import seed_close
from titan.common.calendar_gate import IST
from titan.ingest import bse_bhavcopy, nse_market_data
from titan.ingest.orchestrator import run_ingest_job
from titan.ledger.watermarks import WatermarkLedger
from titan.pipeline.staged_loader import load_staged_session_data


def complete(_):
    return {"status": "COMPLETE"}


def evening(tmp_path, hour, minute):
    return run_ingest_job(
        "ingest-eod", now_ist=datetime(2026, 12, 8, hour, minute, tzinfo=IST),
        staging_root=tmp_path, watermark_ledger=WatermarkLedger(tmp_path/"watermarks"),
        connectors_override={s: complete for s in (
            "nse_market_data", "nse_reports", "nse_deals", "bse_bhavcopy", "bse_data", "reference_data")},
    )


@pytest.mark.parametrize("hour,minute,nse,bse", [(7, 20, False, False), (18, 59, False, False),
                         (19, 0, False, True), (20, 34, False, True), (20, 35, True, True)])
def test_current_day_eod_collection_boundaries(tmp_path, hour, minute, nse, bse):
    result = evening(tmp_path, hour, minute)
    assert ("nse_market_data" in result["steps"]) == nse
    assert ("bse_bhavcopy" in result["steps"]) == bse
    assert "bse_data" in result["steps"]
    assert result["status"] == ("COMPLETE" if nse else "PRELIMINARY")
    for timing in result.get("deferred_feeds", {}).values():
        assert timing["attempted"] is False and timing["exchange_published_at"] is None


@pytest.mark.parametrize("day,prior", [("2026-12-14", "2026-12-11"), ("2026-12-28", "2026-12-24")])
def test_morning_reuses_all_validated_files_without_exchange_call(tmp_path, monkeypatch, day, prior):
    seed_close(tmp_path, date.fromisoformat(prior))
    nse = Mock(side_effect=AssertionError("unneeded acquisition"))
    bse = Mock(side_effect=AssertionError("unneeded acquisition"))
    monkeypatch.setattr(nse_market_data, "collect", nse)
    monkeypatch.setattr(bse_bhavcopy, "run_bse_bhavcopy_ingest", bse)
    result = run_ingest_job("ingest-morning", now_ist=datetime.fromisoformat(day+"T07:20+05:30"),
                            staging_root=tmp_path, watermark_ledger=WatermarkLedger(tmp_path/"marks"),
                            connectors_override={k: complete for k in ("nse_deals", "nse_reports", "bse_data", "reference_data")})
    assert result["status"] == "COMPLETE"
    for key in ("nse_market_data", "bse_bhavcopy"):
        assert {r["status"] for r in result["steps"][key]["manifest"]["files"].values()} == {"REUSED"}
    data = load_staged_session_data(staging_root=tmp_path, ingest_job="ingest-morning", session_date=day)
    assert data.nse_equity_rows and data.bse_equity_rows and data.indices
    nse.assert_not_called()
    bse.assert_not_called()


def test_morning_repairs_only_missing_file_once_and_preserves_valid_siblings(tmp_path, monkeypatch):
    day, prior = "2026-12-14", date(2026, 12, 11)
    cached = seed_close(tmp_path, prior)
    idx = cached / "nse_market_data" / "ind_close_all_11122026.csv"
    body = idx.read_bytes()
    idx.write_bytes(b"incorrect")
    manifest = json.loads((idx.parent / "manifest.json").read_bytes())
    def fetch(clock, out, *, explicit, selected_kinds):
        assert selected_kinds == ["indices"] and explicit == str(prior)
        (out / idx.name).write_bytes(body)
        (out / "manifest.json").write_text(json.dumps(dict(manifest, finished_at=clock.isoformat())))
        return {"status": "VALIDATED_DOWNLOADS"}
    get = Mock(side_effect=fetch)
    monkeypatch.setattr(nse_market_data, "collect", get)
    result = run_ingest_job("ingest-morning", now_ist=datetime.fromisoformat(day+"T07:20+05:30"),
                            staging_root=tmp_path, watermark_ledger=WatermarkLedger(tmp_path/"marks"),
                            connectors_override={k: complete for k in ("nse_deals", "nse_reports", "bse_data", "reference_data")})
    get.assert_called_once()
    rows = result["steps"]["nse_market_data"]["manifest"]["files"]
    assert rows["indices"]["status"] == "DOWNLOADED" and rows["equity_delivery"]["status"] == "REUSED"
    current = load_staged_session_data(staging_root=tmp_path, ingest_job="ingest-morning", session_date=day)
    assert current.indices and current.bse_equity_rows and not current.price_load_errors
    (current.staging_dir / "nse_market_data" / idx.name).write_bytes(b"tampered")
    checked = load_staged_session_data(staging_root=tmp_path, ingest_job="ingest-morning", session_date=day)
    assert not checked.indices and checked.nse_equity_rows


def test_early_eod_replay_does_not_load_evening_bytes_left_in_staging(tmp_path):
    day = date(2026, 12, 8)
    seed_close(tmp_path, day)
    evening(tmp_path, 16, 2)
    data = load_staged_session_data(staging_root=tmp_path, ingest_job="ingest-eod", session_date=str(day))
    assert not data.nse_equity_rows and not data.bse_equity_rows and not data.indices
    assert len(data.price_load_errors) == 3
    assert all("deferred" in gap for gap in data.price_load_errors)


def test_access_denial_is_a_real_gap_and_keeps_other_sources_usable(tmp_path, monkeypatch):
    prior = date(2026, 12, 11)
    folder = seed_close(tmp_path, prior)
    file = next((folder/"bse_bhavcopy").glob("*.csv"))
    file.unlink()
    fetch = Mock(return_value={"status": "ACCESS_BLOCKED", "error": "HTTP 403"})
    monkeypatch.setattr(bse_bhavcopy, "run_bse_bhavcopy_ingest", fetch)
    result = run_ingest_job("ingest-morning", now_ist=datetime(2026, 12, 14, 7, 20, tzinfo=IST),
                            staging_root=tmp_path, watermark_ledger=WatermarkLedger(tmp_path/"marks"),
                            connectors_override={k: complete for k in ("nse_deals", "nse_reports", "bse_data", "reference_data")})
    fetch.assert_called_once()
    assert fetch.call_args.kwargs["explicit_date"] == str(prior)
    assert result["status"] == "PARTIAL"
    data = load_staged_session_data(staging_root=tmp_path, ingest_job="ingest-morning", session_date="2026-12-14")
    assert not data.bse_equity_rows and data.nse_equity_rows and data.indices
    assert any("HTTP 403" in gap for gap in data.price_load_errors)
