"""The momentum scan must use coherent, point-in-time exchange evidence after a cold start."""

import hashlib
import json
from datetime import datetime

import pytest

from tests.test_momentum_pipeline import NEXT_MORNING, SIGNAL, SYMBOLS, local_cli, seed_session
from tests.test_sync_down_pulls_prior_eod import _NestedMockDriveService
from titan.pipeline.momentum_history import read_momentum_history
from titan.pipeline.staged_loader import StagedSessionData
from titan.storage.eod_history import build_eod_bundle, restore_eod_bundle, session_window
from titan.storage.gdrive import GoogleDriveClient, GoogleDriveStateSync


def test_cold_drive_archive_reaches_frozen_report_and_next_morning_digest(tmp_path, local_cli):
    staging, run = local_cli
    drive = _NestedMockDriveService()
    client = GoogleDriveClient(drive, "root_id")
    remote = drive.add_folder("root_id", "eod_history")
    seed = tmp_path / "producer" / "staging"
    for day in session_window(SIGNAL, 52):
        seed_session(seed, day)
        name, data = build_eod_bundle(seed / "ingest-eod" / str(day), "NSE")
        drive.add_file(remote, name, data)
    sync = GoogleDriveStateSync(client, staging_dir=staging, ledger_dir=tmp_path / "ledger",
                               frozen_dir=tmp_path / "frozen")
    cutoff = datetime.fromisoformat(f"{SIGNAL}T21:30:00+05:30")
    sync.sync_down(job="pipeline-evening", session_date=str(SIGNAL), cutoff=cutoff, is_trading_day=True)
    assert len(list((staging.parent / "eod_history/NSE").glob("*/nse_market_data/manifest.json"))) == 52
    assert not (staging / "ingest-eod").exists()
    assert sync.sync_up(retention_days=0)["staging_files_pushed"] == 0

    broken_dir = staging / "ingest-eod" / str(SIGNAL) / "nse_market_data"
    broken_dir.mkdir(parents=True)
    (broken_dir / f"sec_bhavdata_full_{SIGNAL:%d%m%Y}.csv").write_text("DATE1,SYMBOL\ninvalid,VOL1\n")
    report, digest = run("evening", SIGNAL)
    scan = report["momentum_scan"]
    assert any("Could not read staged equity data" in gap for gap in scan["gaps"])
    assert scan["metric_counts"]["rvol20"] == scan["metric_counts"]["range50"] == len(SYMBOLS)
    assert scan["max_history"] == 50
    assert any("eod_history/NSE" in source for source in scan["sources"])
    leads = scan["observations"]
    assert leads == digest["momentum_scan"]["observations"]
    assert {p["event_id"] for p in report["pending_items"]} == {o["signal_id"] for o in leads}
    ordered = {o["evidence"]["ticker"]: o for o in leads}
    assert ordered["VOL1"]["evidence"]["rvol20"] == 4
    assert set(ordered["RANGE"]["triggers"]) >= {"ma50_cross_up", "breakout_20d", "breakout_50d"}

    # A morning scan needs that morning's own corporate-action evidence.
    morning_report, _ = run("morning", NEXT_MORNING)
    assert not morning_report["momentum_scan"]["observations"]
    seed_session(staging, NEXT_MORNING, morning=True)
    morning_report, _ = run("morning", NEXT_MORNING)
    assert {o["signal_id"] for o in morning_report["momentum_scan"]["observations"]} == {
        o["signal_id"] for o in leads
    }


@pytest.mark.parametrize(("case", "volume"), [
    ("newer", 9000), ("older", 4000), ("late", 4000), ("corrupt", 4000),
    ("conflict at same time", None), ("split receipts", None),
])
def test_live_and_archived_versions_are_indivisible(tmp_path, case, volume):
    staging = tmp_path / "staging"
    seed_session(staging, SIGNAL)
    raw_dir = staging / "ingest-eod" / str(SIGNAL)
    archive_dir = staging.parent / "eod_history/NSE" / str(SIGNAL)
    name, data = build_eod_bundle(raw_dir, "NSE")
    restore_eod_bundle(name, data, archive_dir)

    raw_file = next((raw_dir / "nse_market_data").glob("sec_bhavdata_full_*.csv"))
    raw_file.write_bytes(raw_file.read_bytes().replace(b",4000,500", b",9000,500"))
    receipt_path = raw_file.parent / "manifest.json"
    receipt = json.loads(receipt_path.read_text())
    if case == "older":
        # Both price and master receipts must predate the archive's 20:45 bundle.
        earlier = f"{SIGNAL}T20:40:00+05:30"
        for filename, field in [(raw_dir / "ingest_summary.json", "finished_at_ist"),
                                (raw_dir / "reference_data/fetch_reference_data_summary.json", "generated_at_ist")]:
            doc = json.loads(filename.read_text())
            doc[field] = earlier
            filename.write_text(json.dumps(doc))
    clocks = {"older": "20:40", "conflict at same time": "20:45", "late": "22:01"}
    receipt["finished_at"] = f"{SIGNAL}T{clocks.get(case, '21:00')}:00+05:30"
    if case != "corrupt":
        price = next(entry for entry in receipt["datasets"] if entry["dataset"] == "equity_delivery")
        price["sha256"] = hashlib.sha256(raw_file.read_bytes()).hexdigest()
    receipt_path.write_text(json.dumps(receipt))
    if case == "split receipts":
        (raw_dir / "reference_data/EQUITY_L.csv").unlink()
        (archive_dir / "nse_market_data/manifest.json").unlink()

    staged = StagedSessionData(session_date=str(SIGNAL), staging_dir=raw_dir)
    history = read_momentum_history(staged, cutoff=datetime.fromisoformat(f"{SIGNAL}T22:00:00+05:30"))
    volumes = {row.security.ticker: row.signal.volume for row in history.listings}
    assert volumes.get("VOL1") == volume
    if volume is None:
        assert history.gaps


def test_bse_archive_with_live_nse_uses_independent_exchange_receipts(tmp_path):
    staging = tmp_path / "staging"
    seed_session(staging, SIGNAL)
    raw_dir = staging / "ingest-eod" / str(SIGNAL)
    bse = raw_dir / "bse_bhavcopy"
    bse.mkdir()
    prices = bse / f"BhavCopy_BSE_CM_0_0_0_{SIGNAL:%Y%m%d}_F_0000.csv"
    prices.write_text(
        "TradDt,Src,Sgmt,FinInstrmId,FinInstrmTp,TckrSymb,SctySrs,ISIN,"
        "OpnPric,HghPric,LwPric,ClsPric,PrvsClsgPric,TtlTradgVol\n"
        f"{SIGNAL},BSE,CM,558888,STK,BSEONLY,A,INE888A01018,100,103,99,102,100,25000\n"
    )
    (bse / "manifest.json").write_text(json.dumps({
        "finished_at": f"{SIGNAL}T20:30:00+05:30", "status": "VALIDATED_DOWNLOAD",
        "filename": prices.name, "sha256": hashlib.sha256(prices.read_bytes()).hexdigest(),
    }))
    name, payload = build_eod_bundle(raw_dir, "BSE")
    restore_eod_bundle(name, payload, staging.parent / "eod_history/BSE" / str(SIGNAL))
    prices.unlink()
    staged = StagedSessionData(session_date=str(SIGNAL), staging_dir=raw_dir)
    history = read_momentum_history(staged, cutoff=datetime.fromisoformat(f"{SIGNAL}T22:00:00+05:30"))
    exchanges = {(row.security.exchange, row.security.ticker) for row in history.listings}
    assert exchanges == {("NSE", symbol) for symbol in SYMBOLS} | {("BSE", "558888")}
    assert any("ingest-eod/" in path and "nse_market_data" in path for path in history.sources)
    assert any("eod_history/BSE" in path and prices.name in path for path in history.sources)


def test_remote_equal_time_conflict_cannot_be_hidden_by_a_valid_local_copy(local_cli, tmp_path):
    staging, run = local_cli
    seed_session(staging, SIGNAL)
    raw_dir = staging / "ingest-eod" / str(SIGNAL)
    drive = _NestedMockDriveService()
    archive = drive.add_folder("root_id", "eod_history")
    drive.add_file(archive, *build_eod_bundle(raw_dir, "NSE"))
    market = raw_dir / "nse_market_data"
    prices = next(market.glob("sec_bhavdata_full_*.csv"))
    prices.write_bytes(prices.read_bytes().replace(b",4000,500", b",5000,500"))
    manifest = market / "manifest.json"
    receipt = json.loads(manifest.read_text())
    rec = next(r for r in receipt["datasets"] if r["dataset"] == "equity_delivery")
    rec["sha256"] = hashlib.sha256(prices.read_bytes()).hexdigest()
    manifest.write_text(json.dumps(receipt))
    drive.add_file(archive, *build_eod_bundle(raw_dir, "NSE"))

    sync = GoogleDriveStateSync(GoogleDriveClient(drive, "root_id"), staging_dir=staging,
                               frozen_dir=tmp_path / "frozen", ledger_dir=tmp_path / "ledger")
    cutoff = datetime.fromisoformat(f"{SIGNAL}T21:30:00+05:30")
    sync.sync_down(job="pipeline-evening", session_date=str(SIGNAL), cutoff=cutoff, is_trading_day=True)
    report, _ = run("evening", SIGNAL)
    assert report["momentum_scan"]["listing_count"] == 0
    assert any("conflicting archive revisions" in gap for gap in report["momentum_scan"]["gaps"])

    # New market evidence after the disputed pair, but before the same run cutoff.
    receipt["finished_at"] = f"{SIGNAL}T21:10:00+05:30"
    manifest.write_text(json.dumps(receipt))
    report, _ = run("evening", SIGNAL)
    assert report["momentum_scan"]["listing_count"] == len(SYMBOLS)
