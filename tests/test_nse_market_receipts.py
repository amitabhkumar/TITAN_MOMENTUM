import json
from datetime import datetime

import pytest

from test_eod_sync import DAY, Drive, _restore, _shadow, _source
from titan.common.calendar_gate import IST
from titan.ingest import nse_market_data
from titan.storage.eod_history import build_eod_bundle


def _denied(request, *, timeout):
    raise OSError("HTTP 403")


def _late_attempt(folder):
    return nse_market_data.collect(datetime(2026, 12, 7, 23, tzinfo=IST), folder,
                                   explicit=DAY.isoformat(), opener=_denied)


def test_fresh_worker_recovers_validated_csv_after_separate_denied_attempt(tmp_path):
    drive = Drive(tmp_path / "drive")
    remote = _source(tmp_path / "drive" / "staging")
    market = remote / "nse_market_data"
    success = (market / "manifest.json").read_bytes()
    # Cloud Run's later worker uploads only files it produced; it has no prior local CSV.
    late = tmp_path / "new-worker" / "nse_market_data"
    denied = _late_attempt(late)
    for path in late.iterdir():
        (market / path.name).write_bytes(path.read_bytes())
    assert "403" in denied["datasets"][0]["error"]
    assert json.loads((market / "manifest.json").read_bytes())["status"] == "PARTIAL_OR_BLOCKED"
    assert len(list(market.glob("attempt-*.json"))) == 2
    assert {r["dataset"] for r in json.loads(success)["datasets"]
            if r["status"] == "VALIDATED_DATED_CSV"} == {"equity_delivery", "indices"}

    staging = tmp_path / "consumer" / "staging"
    assert _restore(drive, staging, 19)["restored_by_exchange"]["NSE"] == 0
    assert _restore(drive, staging, 22)["restored_by_exchange"]["NSE"] == 1
    restored = _shadow(staging, "NSE") / "nse_market_data"
    assert (restored / "manifest.json").read_bytes() == success
    assert (restored / "sec_bhavdata_full_07122026.csv").read_bytes() == (market / "sec_bhavdata_full_07122026.csv").read_bytes()
    assert json.loads((market / "manifest.json").read_bytes())["status"] == "PARTIAL_OR_BLOCKED"


@pytest.mark.parametrize("change", ["price", "receipt", "missing_evidence"])
def test_denial_cannot_certify_unmatched_or_unproven_csv(tmp_path, change):
    session = _source(tmp_path / "staging")
    market = session / "nse_market_data"
    original = next(market.glob("attempt-*.json"))
    _late_attempt(market)
    if change == "price":
        with (market / "sec_bhavdata_full_07122026.csv").open("ab") as stream:
            stream.write(b"\n")
    elif change == "receipt":
        with original.open("ab") as stream:
            stream.write(b"\n")
    else:
        original.unlink()
    assert build_eod_bundle(session, "NSE") is None
