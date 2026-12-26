import hashlib
import json
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from tests.test_eod_sync import Drive, _bse_revision
from tests.test_momentum_pipeline import seed_session
from titan.pipeline.staged_loader import load_staged_session_data
from titan.storage.eod_history import bundle_paths
from titan.storage.eod_sync import publish_eod_session
from titan.storage.gdrive import GoogleDriveStateSync


def seed_close(staging, day):
    seed_session(staging, day)
    directory = staging / "ingest-eod" / str(day)
    _bse_revision(directory, 20, (
        "TradDt,Src,Sgmt,FinInstrmId,FinInstrmTp,ISIN,SctySrs,OpnPric,HghPric,LwPric,ClsPric,TtlTradgVol\n"
        f"{day},BSE,CM,500012,STK,INE000A01018,A,100,105,98,102,1500\n"
    ).encode())
    return directory


def disclosure(staging, job, day):
    folder = staging / job / str(day) / "bse_data" / "announcements"
    folder.mkdir(parents=True)
    rows = [
        {"SCRIP_CD": "500012", "NEWS_DT": str(day) + "T06:20:22"},
        {"SCRIP_CD": "500013", "DissemDT": str(day) + "T22:00:01", "NEWS_DT": str(day) + "T06:10:00"},
        {"SCRIP_CD": "500014", "NEWS_DT": str(day)},
    ]
    body = json.dumps(rows).encode()
    (folder / "announcements.json").write_bytes(body)
    (folder / "manifest.json").write_text(json.dumps({
        "status": "VALIDATED_DATED_RECORDS", "requested_report_date": str(day),
        "expected_rows": 3, "captured_unique_rows": 3,
        "exports": [{"files": [{"file": "announcements.json", "sha256": hashlib.sha256(body).hexdigest()}]}],
    }))


@pytest.mark.parametrize("job,ingest,closed,prior", [
    ("run-evening", "ingest-eod", "2026-12-06", "2026-12-04"),       # Sunday
    ("pipeline-morning", "ingest-morning", "2026-12-25", "2026-12-24"),  # exchange holiday
])
def test_cold_closed_scan_restores_adjacent_sessions_and_current_disclosures(tmp_path, monkeypatch, job, ingest, closed, prior):
    day, previous = map(date.fromisoformat, (closed, prior))
    cutoff = datetime.fromisoformat(closed + ("T08:30" if "morning" in job else "T22:00") + ":00+05:30")
    drive = Drive(tmp_path / "drive")
    remote = Path(drive.root_folder_id) / "staging"
    source = seed_close(remote, previous)
    ref = source / "reference_data"
    ca = next(ref.glob("ca_feed_*.csv"))
    with ca.open("a") as f:
        f.write(f"RANGE,INE000A01018,{prior},Bonus 2:1,0.33333333,bonus,False,\n")
    receipt = ref / "fetch_reference_data_summary.json"
    result = json.loads(receipt.read_bytes())
    result["fetches"]["ca_feed"]["sha256"] = hashlib.sha256(ca.read_bytes()).hexdigest()
    receipt.write_text(json.dumps(result))
    publish_eod_session(drive, source)
    older = seed_close(remote, previous - timedelta(days=1))
    publish_eod_session(drive, older)
    staging = tmp_path / "worker" / "staging"
    disclosure(staging, ingest, day)
    monkeypatch.setattr("titan.storage.gdrive.sync_frozen_history", lambda *args, **kwargs: 0)
    sync = GoogleDriveStateSync(drive, staging_dir=staging, ledger_dir=tmp_path/"ledger", frozen_dir=tmp_path/"frozen")
    sync.sync_down(job=job, session_date=closed, cutoff=cutoff, is_trading_day=False)
    receipt = json.loads((staging.parent / "eod_history/.restore.json").read_bytes())
    assert receipt["window"]["requested_sessions"] == 2
    assert receipt["window"]["verified_dates"] == [prior, older.name]
    assert len([p for p in drive.downloads if p.suffix == ".zip"]) == 4
    assert len(set(p for p in drive.downloads if p.suffix == ".zip")) == 4

    data = load_staged_session_data(staging_root=staging, ingest_job=ingest, session_date=closed, closed_session_cutoff=cutoff)
    assert not data.price_load_errors
    assert {r.session_date for r in data.nse_equity_rows + data.bse_equity_rows} == {prior}
    assert data.indices["NIFTY 50"].session_date == prior
    assert [a["SCRIP_CD"] for a in data.bse_announcements] == ["500012"]
    assert data.bse_announcement_listings["500012"].ticker == "RANGE"
    assert not data.momentum_by_listing
    from titan.pipeline.discovery import run_discovery_triage
    from titan.pipeline.digest_exporter import _build_market_movers
    assert not data.build_market_mover_entries()
    report = run_discovery_triage(data, session_date=closed, run_id="CLOSED", cutoff=cutoff,
                                  observed_at=cutoff, include_momentum=False)
    assert report.momentum_scan is None
    movers, _ = _build_market_movers(data)
    found = [m for m in movers["top_gainers"] if m["symbol"] == "RANGE"]
    assert len(found) == 1, data.closed_comparison
    assert found[0]["prev_close"] == 33.33 and found[0]["return_pct"] == 200.0
    assert data.closed_comparison["prior_session"] == older.name
    from titan.pipeline.momentum_history import read_momentum_history
    from titan.pipeline.route_audit import measure
    hist = read_momentum_history(data, cutoff=cutoff, closed_context=True)
    checks = measure(hist, list(data.price_basis.values()))
    price = checks["measurements"]["NSE/RANGE/EQ/INE000A01018"]["1"]
    assert price["change_pct"] == pytest.approx(200) and price["prior_session"] == older.name
    # Never fall back to the unadjusted price if action integrity fails on a warm disk.
    from titan.pipeline.closed_prices import bind_closed
    saved = staging.parent / "eod_history" / "NSE" / prior / "reference_data" / ca.name
    saved.write_bytes(saved.read_bytes() + b"corrupt")
    bind_closed(data, cutoff)
    assert not data.build_market_mover_entries()
    assert data.closed_comparison["status"] == "Withheld"


def test_closed_scan_withholds_future_or_corrupt_inputs_and_never_substitutes_older_prices(tmp_path):
    closed, previous = date(2026, 12, 6), date(2026, 12, 4)
    cutoff = datetime.fromisoformat("2026-12-06T22:00:00+05:30")
    staging = tmp_path / "staging"
    source = seed_close(staging, previous)
    seed_close(staging, previous - timedelta(days=1))
    source.joinpath(bundle_paths(previous, "BSE")[0]).write_bytes(b"wrong")
    manifest = source / "nse_market_data/manifest.json"
    original = json.loads(manifest.read_text())
    manifest.write_text(json.dumps(original | {"finished_at": "2026-12-07T12:00:00+05:30"}))
    run = staging / "ingest-eod" / str(closed)
    (run / "nse_deals").mkdir(parents=True)
    (run / "nse_deals/bulk_deals_2026-12-07.csv").write_text("malformed fixture\nignore\n")
    disclosure(staging, "ingest-eod", closed)
    (run / "bse_data/announcements/manifest.json").unlink()
    data = load_staged_session_data(staging_root=staging, ingest_job="ingest-eod",
                                    session_date=str(closed), closed_session_cutoff=cutoff)
    assert not (data.nse_equity_rows or data.bse_equity_rows or data.indices or data.nse_deals or data.bse_announcements)
    assert len(data.price_load_errors) == 3
    assert all(str(previous) in gap for gap in data.price_load_errors)


def test_index_download_failure_keeps_other_verified_prices_and_rejects_warm_index(tmp_path, monkeypatch):
    prior = date(2026, 12, 4)
    closed = "2026-12-06"
    cutoff = datetime.fromisoformat(closed + "T22:00:00+05:30")
    drive = Drive(tmp_path / "drive")
    directory = seed_close(Path(drive.root_folder_id) / "staging", prior)
    publish_eod_session(drive, directory)
    staging = tmp_path / "worker" / "staging"
    seed_close(staging, prior)
    monkeypatch.setattr("titan.storage.gdrive.sync_frozen_history", lambda *args, **kwargs: 0)
    sync = GoogleDriveStateSync(drive, staging_dir=staging, ledger_dir=tmp_path / "ledger", frozen_dir=tmp_path / "frozen")
    monkeypatch.setattr(sync, "RETRY_BASE_DELAY_SECONDS", 0)
    drive.media_errors[directory / "nse_market_data" / f"ind_close_all_{prior:%d%m%Y}.csv"] = OSError("index read failed")
    sync.sync_down(job="run-evening", session_date=closed, cutoff=cutoff, is_trading_day=False)
    data = load_staged_session_data(staging_root=staging, ingest_job="ingest-eod",
                                    session_date=closed, closed_session_cutoff=cutoff)
    assert data.bse_equity_rows and data.nse_equity_rows
    assert not data.indices
    assert len(data.price_load_errors) == 1 and "index read failed" in data.price_load_errors[0]


def test_special_session_close_never_uses_older_normal_bars(tmp_path, monkeypatch):
    from titan.storage import eod_history

    closed = "2026-12-06"
    cutoff = datetime.fromisoformat(closed + "T22:00:00+05:30")
    special = "2026-12-04"
    holidays, specials, sources = eod_history.load_exchange_calendar()
    monkeypatch.setattr(eod_history, "load_exchange_calendar", lambda: (holidays, specials | {special}, sources))
    drive = Drive(tmp_path / "drive")
    older = seed_close(Path(drive.root_folder_id) / "staging", date(2026, 12, 3))
    publish_eod_session(drive, older)
    staging = tmp_path / "staging"
    seed_close(staging, date(2026, 12, 3))
    monkeypatch.setattr("titan.storage.gdrive.sync_frozen_history", lambda *args, **kwargs: 0)
    sync = GoogleDriveStateSync(drive, staging_dir=staging, ledger_dir=tmp_path / "ledger", frozen_dir=tmp_path / "frozen")
    sync.sync_down(job="run-evening", session_date=closed, cutoff=cutoff, is_trading_day=False)
    window = json.loads((tmp_path / "eod_history/.restore.json").read_bytes())["window"]
    assert window["signal_session"] == special and set(window["missing"][special]) == {"NSE", "BSE"}
    assert not drive.downloads and not window["verified_dates"]
    data = load_staged_session_data(staging_root=staging, ingest_job="ingest-eod",
                                    session_date=closed, closed_session_cutoff=cutoff)
    assert not (data.bse_equity_rows or data.nse_equity_rows or data.indices)
    assert any(special in gap and "special session" in gap for gap in data.price_load_errors)
