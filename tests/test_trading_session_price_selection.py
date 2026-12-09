from datetime import date

import pytest

from tests.test_closed_session_prices import seed_close
from tests.test_momentum_pipeline import local_cli
from titan.pipeline.staged_loader import load_staged_session_data
from titan.storage.eod_history import bundle_paths


@pytest.mark.parametrize("monday, thursday, expected, accept", [
    ("2026-12-14", "2026-12-10", "2026-12-11", False),
    ("2026-12-28", "2026-12-24", "2026-12-24", True),  # Christmas was Friday.
])
def test_monday_digest_uses_calendar_even_when_only_thursday_is_staged(local_cli, monday, thursday, expected, accept):
    staging, run = local_cli
    seed_close(staging, date.fromisoformat(thursday))
    report, digest = run("morning", date.fromisoformat(monday))
    price = digest["run_metadata"]["price_session"]
    assert price["expected"] == expected
    for field in ("nse_equity", "bse_equity", "nse_indices"):
        assert price[field] == ([expected] if accept else [])
    if accept:
        assert not price["gaps"]
    else:
        assert len(price["gaps"]) == 3
        assert all(expected in gap for gap in price["gaps"])
        assert report["completeness"] == "PRELIMINARY"


@pytest.mark.parametrize("job, scan", [("ingest-morning", "2026-12-14"), ("ingest-eod", "2026-12-11")])
@pytest.mark.parametrize("dataset", ["NSE", "BSE", "indices"])
def test_matching_filename_with_mixed_source_dates_isolated_by_dataset(tmp_path, job, scan, dataset):
    friday = date(2026, 12, 11)
    directory = seed_close(tmp_path, friday)
    if dataset == "indices":
        file = directory / "nse_market_data/ind_close_all_11122026.csv"
        good, bad = "11-12-2026", "10-12-2026"
    else:
        file = directory / bundle_paths(friday, dataset)[0]
        good, bad = ("11-Dec-2026", "10-Dec-2026") if dataset == "NSE" else ("2026-12-11", "2026-12-10")
    raw = file.read_text().splitlines()
    assert good in raw[-1]
    file.write_text("\n".join([*raw, raw[-1].replace(good, bad)]) + "\n")
    data = load_staged_session_data(staging_root=tmp_path, ingest_job=job, session_date=scan)
    inputs = {"NSE": data.nse_equity_rows, "BSE": data.bse_equity_rows, "indices": data.indices}
    assert {k for k, rows in inputs.items() if not rows} == {dataset}
    assert len(data.price_load_errors) == 1
    assert str(friday) in data.price_load_errors[0]
