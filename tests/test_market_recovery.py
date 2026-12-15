from datetime import date, datetime, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil

import pytest

from test_eod_sync import Drive, _source, DAY
from titan.ingest import nse_market_data
from titan.ingest.market_recovery import recover, sources, verify_extra
from titan.ingest.prior_close import morning_close, checked_price_file
from titan.pipeline.discovery import run_discovery_triage
from titan.pipeline.history_health import inventory
from titan.pipeline.staged_loader import StagedSessionData, load_staged_session_data
from titan.storage.eod_history import bundle_paths
from titan.storage.nse_historical_identity import udiff_name
from titan.storage.recovery_store import restore_extras, publish_packages

CUTOFF = datetime.fromisoformat("2026-12-15T08:30:00+05:30")
NOW = CUTOFF - timedelta(minutes=17)


def test_mixed_morning_receipts_survive_manifest_replacement(tmp_path, monkeypatch):
    staging = tmp_path / "staging"
    folder = _source(staging) / "nse_market_data"
    morning = datetime.fromisoformat("2026-12-08T08:00:00+05:30")
    out = staging / "ingest-morning/2026-12-08/nse_market_data"
    out.mkdir(parents=True)
    index = next(folder.glob("ind_close*.csv"))
    backup = index.read_bytes()
    index.unlink()
    def only_index(*args, **kw):
        assert kw["selected_kinds"] == ["indices"]
        (out / index.name).write_bytes(backup)
        doc = dict(report_date=str(DAY), finished_at=morning.isoformat(), datasets=[
            dict(status="VALIDATED_DATED_CSV", file=index.name, dataset="indices", sha256=sha256(backup).hexdigest())])
        (out/"manifest.json").write_text(json.dumps(doc))
        return doc
    monkeypatch.setattr(nse_market_data, "collect", only_index)
    outcome = morning_close(out, "NSE", morning)
    assert outcome["status"] == "COMPLETE"
    name = Path(bundle_paths(DAY,"NSE")[0]).name
    assert checked_price_file(out, name, "equity_delivery", DAY, morning)[1].startswith(str(DAY))
    assert checked_price_file(out, index.name, "indices", DAY, morning)[0] == backup
    (out/name).write_bytes(b"bad")
    with pytest.raises(ValueError):
        checked_price_file(out, name, "equity_delivery", DAY, morning)


def test_network_off_for_late_replays_and_closed_days(tmp_path):
    for job, day, at in [("run-morning", NOW.date(), CUTOFF), ("pipeline-morning", NOW.date(), NOW),
                         ("run-evening", date(2026,12,13), NOW-timedelta(days=2))]:
        assert recover(tmp_path, job, day, CUTOFF, clock=lambda:at, fetch=lambda *_:pytest.fail()) == {}
    assert not list(tmp_path.iterdir())


def test_single_attempt_budget_and_date_specific_gaps(tmp_path):
    staging = tmp_path / "staging"
    calls = []
    def reject(url, limit):
        calls.append(url)
        raise ValueError("Denied")
    assert not recover(staging,"run-morning",NOW.date(),CUTOFF,clock=lambda:NOW,fetch=reject,max_requests=2)
    audit = json.loads((staging/"ingest-morning/2026-12-15/market_recovery.json").read_bytes())
    assert 0 < len(calls) <= 2 and len(calls) == len(set(calls))
    assert any("Denied" in reason for reason in audit["outcomes"].values())
    assert all("2026-12-10" in gaps for gaps in audit["before"].values())


def test_recovered_index_can_be_read_on_new_worker(tmp_path, monkeypatch):
    from titan.pipeline import history_health
    day = date(2026,12,10)
    def one_gap(data, *args):
        data.history_health = dict(gaps=dict(NSE=[],BSE=[],indices=[str(day)],delivery=[]),
            receipts={str(day):{"indices":{"gap":"Missing"}}})
    monkeypatch.setattr(history_health, "inventory", one_gap)
    raw = b"Index Name,Index Date,Closing Index Value\nNifty 50,10-12-2026,25000\n"
    packages = recover(tmp_path/"staging","run-morning",NOW.date(),CUTOFF,clock=lambda:NOW,fetch=lambda *_:raw)
    assert len(packages) == 1
    drive = Drive(tmp_path/"drive")
    publish_packages(drive, packages)
    items = [dict(id=str(p),name=p.name,modifiedTime=NOW.isoformat()) for p in drive.uploads]
    fresh = tmp_path/"fresh"
    restore_extras(drive,items,fresh,[day],CUTOFF)
    path = fresh/"indices"/str(day)
    assert verify_extra(path.read_bytes(),day,"indices",CUTOFF)[1] == raw
    restore_extras(drive,items,fresh,[day],NOW-timedelta(seconds=1))
    assert not path.exists()


@pytest.mark.skipif(not os.getenv("TITAN_REPLAY_ROOT"), reason="Needs private Dec 14/15 fixture")
def test_synthetic_pre_cutoff_recovery_no_lookahead(tmp_path):
    # Supply isolated copies of actual prices through a simulated earlier exchange response.
    # No original receipt is changed. Exclude the late support package.
    root = Path(os.environ["TITAN_REPLAY_ROOT"]).resolve()
    staging = tmp_path/"staging"
    day = date(2026,12,10)
    shutil.copytree(root/"staging/ingest-morning", staging/"ingest-morning")
    # The 8 November bridge also arrived late in reality. Simulate independent,
    # timely receipt of that single special-session bridge (never a normal observation).
    special = "2026-11-08"
    support = tmp_path/"eod_history/support"
    shutil.copytree(root/"eod_history/support"/special, support/special)
    (support/"available_at").write_text(NOW.isoformat())
    for path in (support/special).glob("*/manifest.json"):
        simulated = json.loads(path.read_bytes())
        simulated.update(finished_at=NOW.isoformat(), role="SIMULATED timely bridge")
        if "historical_identity" in simulated:
            simulated["historical_identity"]["received_at"] = NOW.isoformat()
        path.write_text(json.dumps(simulated))
    source = {}
    for venue in ("NSE", "BSE"):
        base = root/"eod_history"/venue
        dst = tmp_path/"eod_history"/venue
        dst.mkdir(parents=True)
        for directory in base.iterdir():
            if directory.name != str(day):
                (dst/directory.name).symlink_to(directory, target_is_directory=True)
        source[sources(day)[venue]] = base/str(day)/bundle_paths(day,venue)[0]
    source[sources(day)["identity"]] = root/"eod_history/NSE"/str(day)/"nse_market_data"/udiff_name(day)
    calls = []
    def fetch(url, limit):
        calls.append(url)
        return source[url].read_bytes()
    packages = recover(staging,"run-morning",NOW.date(),CUTOFF,clock=lambda:NOW,fetch=fetch,max_requests=3)
    assert set(calls) == set(source) and len(packages) == 2
    data = load_staged_session_data(staging_root=staging, ingest_job="ingest-morning",
            session_date=str(NOW.date()), disclosure_cutoff=CUTOFF, price_cutoff=CUTOFF)
    t = run_discovery_triage(data, session_date=str(NOW.date()),run_id="simulation",cutoff=CUTOFF)
    assert data.history_health["counts"]["NSE"] == data.history_health["counts"]["BSE"] == 60
    assert t.momentum_scan.metric_counts["ma50"] >= 3000 and t.momentum_scan.metric_counts["rvol20"] >= 3500
    assert t.accounting.assessed_items == 0 and not t.rejected_thesis_items
    earlier = StagedSessionData("2026-12-15",staging/"ingest-morning/2026-12-15")
    inventory(earlier, "2026-12-14", NOW-timedelta(seconds=1))
    assert all(str(day) in earlier.history_health["gaps"][venue] for venue in ("NSE","BSE"))
