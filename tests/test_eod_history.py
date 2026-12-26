import hashlib
import io
import json
import zipfile
from datetime import date, timezone

import pytest

from tests.test_momentum_history import DAY, _session
from titan.storage.eod_history import build_eod_bundle, bundle_paths, parse_bundle_name, restore_eod_bundle, session_window


def _bse(folder):
    csv_name, receipt = bundle_paths(DAY, "BSE")
    price = folder / csv_name
    price.parent.mkdir(parents=True)
    price.write_text(
        "TradDt,Src,Sgmt,FinInstrmId,FinInstrmTp,ISIN,SctySrs,OpnPric,HghPric,LwPric,ClsPric,TtlTradgVol\n"
        f"{DAY},BSE,CM,500012,STK,INE123A01018,A,100,105,98,102,1500\n"
    )
    (folder / receipt).write_text(json.dumps({
        "status": "VALIDATED_DOWNLOAD", "filename": price.name, "report_date": str(DAY),
        "finished_at": f"{DAY}T20:00:00.123456+05:30", "sha256": hashlib.sha256(price.read_bytes()).hexdigest(),
    }))


def test_calendar_window_uses_confirmed_normal_sessions():
    window = session_window(date(2026, 12, 28))
    assert len(set(window)) == len(window) == 60
    assert window == sorted(window, reverse=True)
    assert window[:2] == [date(2026, 12, 28), date(2026, 12, 24)]
    assert all(d.weekday() < 5 for d in window)
    assert date(2026, 11, 10) not in window
    jan = session_window(date(2027, 1, 4))
    assert len(set(jan)) == len(jan) == 60
    assert jan[:3] == [date(2027, 1, 4), date(2027, 1, 1), date(2026, 12, 31)]


def test_calendar_window_stops_at_provisional_year(monkeypatch):
    from titan.storage import eod_history

    monkeypatch.setattr(eod_history, "_load_calendar_year_metadata", lambda: ({2026, 2027}, {2027}))
    assert session_window(date(2027, 1, 4)) == []


def test_bundle_is_reproducible_and_preserves_original_files_and_availability(tmp_path):
    folder = _session(tmp_path, DAY, price=100).staging_dir
    _bse(folder)
    (folder / "unrelated.txt").write_text("exclude")
    for exchange in ("NSE", "BSE"):
        name, raw = build_eod_bundle(folder, exchange)
        assert build_eod_bundle(folder, exchange) == (name, raw)
        key = parse_bundle_name(name)
        assert (key.exchange, key.session, key.digest) == (exchange, DAY, hashlib.sha256(raw).hexdigest())
        assert key.available_at.tzinfo == timezone.utc
        target = tmp_path / "shadow" / exchange / str(DAY)
        target.mkdir(parents=True)
        (target / "incomplete.tmp").write_text("interrupted extraction")
        restore_eod_bundle(name, raw, target)
        required = set(bundle_paths(DAY, exchange))
        if exchange == "NSE":
            required.add("reference_data/ca_feed_08122026.csv")
        assert {p.relative_to(target).as_posix() for p in target.rglob("*") if p.is_file()} == required
        assert all((target / p).read_bytes() == (folder / p).read_bytes() for p in required)
        mtime = target.stat().st_mtime_ns
        restore_eod_bundle(name, raw, target)
        assert target.stat().st_mtime_ns == mtime


def test_nse_failure_does_not_disqualify_verified_bse_or_prior_good_revision(tmp_path):
    folder = _session(tmp_path, DAY, price=100).staging_dir
    _bse(folder)
    earlier = build_eod_bundle(folder, "NSE")
    ca = folder / f"reference_data/ca_feed_{DAY:%d%m%Y}.csv"
    ca.write_text("unverified")
    partial = build_eod_bundle(folder, "NSE")
    assert partial and partial[0] != earlier[0]
    with zipfile.ZipFile(io.BytesIO(partial[1])) as bundle:
        assert str(ca.relative_to(folder)) not in bundle.namelist()
    price = folder / bundle_paths(DAY, "NSE")[0]
    price.write_bytes(price.read_bytes().replace(b"08-Dec-2026", b"07-Dec-2026"))
    receipt = folder / bundle_paths(DAY, "NSE")[1]
    record = json.loads(receipt.read_bytes())
    record["datasets"][0]["sha256"] = hashlib.sha256(price.read_bytes()).hexdigest()
    receipt.write_text(json.dumps(record))
    assert build_eod_bundle(folder, "NSE") is None
    assert build_eod_bundle(folder, "BSE")
    restore_eod_bundle(*earlier, tmp_path / "shadow" / "NSE" / str(DAY))


def test_rejects_corrupt_unknown_or_out_of_cutoff_identity_without_replacing_cache(tmp_path):
    folder = _session(tmp_path, DAY, price=100).staging_dir
    name, raw = build_eod_bundle(folder, "NSE")
    target = tmp_path / "shadow" / "NSE" / str(DAY)
    restore_eod_bundle(name, raw, target)
    saved = {p.relative_to(target): p.read_bytes() for p in target.rglob("*") if p.is_file()}
    with pytest.raises(ValueError):
        restore_eod_bundle(name, raw + b"x", target)
    altered = io.BytesIO(raw)
    with zipfile.ZipFile(altered, "a") as archive:
        archive.writestr("../outside", b"untrusted")
    different = altered.getvalue()
    spoof = name.replace(parse_bundle_name(name).digest, hashlib.sha256(different).hexdigest())
    with pytest.raises(ValueError, match="members"):
        restore_eod_bundle(spoof, different, target)
    with pytest.raises(ValueError, match="acquisition time"):
        restore_eod_bundle(name.replace("143000000000Z", "142959000000Z"), raw, target)
    assert all((target / p).read_bytes() == data for p, data in saved.items())
    assert not (target.parent / "outside").exists()
