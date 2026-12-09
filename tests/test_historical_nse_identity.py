import hashlib
import io
import json
import shutil
import zipfile
from datetime import datetime, timedelta

import pytest

from tests.test_momentum_history import DAY, ISIN, _session
from titan.pipeline.momentum_history import _daily, _Evidence
from titan.storage.eod_history import build_eod_bundle, parse_bundle_name, restore_eod_bundle
from titan.storage.nse_historical_identity import udiff_name


def recovery(root, *, row=None, extra_row="", timestamp=None):
    directory = _session(root, DAY, price=101).staging_dir
    shutil.rmtree(directory / "reference_data")
    market = directory / "nse_market_data"
    name = udiff_name(DAY)
    when = f"{DAY + timedelta(days=2)}T20:00:00+05:30"
    trade = row or f"{DAY},CM,NSE,STK,ISSUER,EQ,{ISIN},Issuer Ltd,101.00,100"
    header = "TradDt,Sgmt,Src,FinInstrmTp,TckrSymb,SctySrs,ISIN,FinInstrmNm,ClsPric,TtlTradgVol"
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as z:
        z.writestr(name[:-4], header + "\n" + trade + "\n" + extra_row)
    raw = stream.getvalue()
    (market / name).write_bytes(raw)
    path = market / "manifest.json"
    manifest = json.loads(path.read_bytes())
    manifest.update(finished_at=when, historical_identity={
        "session": str(DAY), "file": name, "url": "https://nsearchives.nseindia.com/content/cm/" + name,
        "sha256": hashlib.sha256(raw).hexdigest(), "received_at": timestamp or when,
    })
    path.write_text(json.dumps(manifest))
    return directory, datetime.fromisoformat(when)


def test_one_off_archive_roundtrip_and_cutoff(tmp_path):
    directory, when = recovery(tmp_path)
    name, raw = build_eod_bundle(directory, "NSE")
    assert name.startswith("eod-v2_") and parse_bundle_name(name).available_at == when
    shadow = tmp_path / "eod_history" / "NSE" / str(DAY)
    restore_eod_bundle(name, raw, shadow)
    rows, isins = _daily(shadow, DAY, "NSE", when, tmp_path, _Evidence(), set())
    assert isins == {ISIN} and next(iter(rows.values()))[1].deliverable_qty == 50
    with pytest.raises(ValueError, match="unavailable at cutoff"):
        _daily(shadow, DAY, "NSE", when - timedelta(seconds=1), tmp_path, _Evidence(), set())


@pytest.mark.parametrize("row", [
    f"{DAY - timedelta(days=1)},CM,NSE,STK,ISSUER,EQ,{ISIN},Issuer,101,100",
    f"{DAY},CM,BSE,STK,ISSUER,EQ,{ISIN},Issuer,101,100",
    f"{DAY},CM,NSE,STK,ISSUER,EQ,{ISIN},Issuer,101,999",
    f"{DAY},CM,NSE,STK,DIFFERENT,EQ,{ISIN},Issuer,101,100",
])
def test_missing_or_contradictory_evidence_stays_an_archive_gap(tmp_path, row):
    directory, _ = recovery(tmp_path, row=row)
    assert build_eod_bundle(directory, "NSE") is None


def test_conflicting_isin_stays_a_gap(tmp_path):
    directory, _ = recovery(tmp_path, extra_row=f"{DAY},CM,NSE,STK,ISSUER,EQ,INE111A01011,Other,101,100")
    assert build_eod_bundle(directory, "NSE") is None


def test_later_source_cannot_be_backdated(tmp_path):
    directory, _ = recovery(tmp_path, timestamp=f"{DAY + timedelta(days=3)}T20:00:00+05:30")
    assert build_eod_bundle(directory, "NSE") is None


@pytest.mark.parametrize("key,value", [("url", "https://example.com/price.csv"), ("sha256", "0" * 64)])
def test_source_or_checksum_mismatch_stays_a_gap(tmp_path, key, value):
    directory, _ = recovery(tmp_path)
    receipt = directory / "nse_market_data" / "manifest.json"
    manifest = json.loads(receipt.read_bytes())
    manifest["historical_identity"][key] = value
    receipt.write_text(json.dumps(manifest))
    assert build_eod_bundle(directory, "NSE") is None


def test_offline_import_is_repeatable_and_reports_missing_dates(tmp_path, monkeypatch):
    import csv

    from titan.storage.eod_history import bundle_paths
    from titan.storage.import_nse_history import import_files

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 10, 12, tzinfo=tz)

    monkeypatch.setattr("titan.storage.import_nse_history.datetime", Clock)
    directory, _ = recovery(tmp_path)
    csv_path, manifest_path = bundle_paths(DAY, "NSE")[:2]
    manifest = json.loads((directory / manifest_path).read_bytes())
    proof = manifest["historical_identity"]
    proof["received_at"] = f"{DAY}T20:00:00+05:30"
    csv_bytes = (directory / csv_path).read_bytes()
    fields = ["dataset", "session", "sha256", "source_url", "production_bundle"]
    entries = io.StringIO()
    table = csv.DictWriter(entries, fieldnames=fields)
    table.writeheader()
    for day in (DAY, DAY - timedelta(days=1)):
        table.writerow(dict(dataset="NSE", session=str(day), sha256=hashlib.sha256(csv_bytes).hexdigest(),
                            source_url="https://drive.google.com/file/d/example/view", production_bundle=""))
    prices = tmp_path / "prices.zip"
    with zipfile.ZipFile(prices, "w") as z:
        z.writestr(f"{DAY}/{csv_path.split('/')[-1]}", csv_bytes)
        z.writestr("history_validation_test.csv", entries.getvalue())
    identities = tmp_path / "identities.zip"
    with zipfile.ZipFile(identities, "w") as z:
        z.writestr("acquisition.json", json.dumps([proof]))
        z.write(directory / "nse_market_data" / proof["file"], proof["file"])
    out = tmp_path / "output"
    ready, gaps = import_files(prices, identities, out)
    assert len(ready) == 1 and set(gaps) == {str(DAY - timedelta(days=1))}
    assert import_files(prices, identities, out) == (ready, gaps)
    assert [p.name for p in out.iterdir()] == ready


@pytest.mark.parametrize("change,accepted", [
    ({}, True),
    ({"archive_field_value": "04-Nov-2026"}, False),
    ({"clicked": False}, False),
    ({"status_code": 403}, False),
    ({"mime": "text/html"}, False),
    ({"download_url": "https://example.com/api/reports"}, False),
    ({"finished_utc": "2020-01-01T20:00:00+05:30"}, False),
])
def test_archive_ui_receipt_binds_click_response_and_session(tmp_path, change, accepted):
    directory, when = recovery(tmp_path)
    path = directory / "nse_market_data/manifest.json"
    manifest = json.loads(path.read_bytes())
    proof = manifest["historical_identity"]
    endpoint = "https://www.nseindia.in/api/reports"
    proof["url"] = endpoint
    click = {
        "requested_session": str(DAY), "selected_date": str(DAY), "status": "VERIFIED",
        "click_completed": change.get("clicked", True), "reconciled": True,
        "download_used_blob_url": False, "archive_field_value": DAY.strftime("%d-%b-%Y"),
        "suggested_filename": proof["file"], "download_url": endpoint,
        "page_url": "https://www.nseindia.in/all-reports", "finished_utc": proof["received_at"],
        "download_sha256": proof["sha256"], "network_after_click": [{
            "url_without_query": endpoint, "http_status": change.get("status_code", 200),
            "content_type": change.get("mime", "application/zip"),
        }],
    }
    click.update({k: v for k, v in change.items() if k in click})
    proof["browser_receipt"] = click
    path.write_text(json.dumps(manifest))
    built = build_eod_bundle(directory, "NSE")
    if not accepted:
        assert built is None
        return
    name, raw = built
    dest = tmp_path / "restored" / "NSE" / str(DAY)
    restore_eod_bundle(name, raw, dest)
    assert parse_bundle_name(name).available_at == when
    assert json.loads((dest / "nse_market_data/manifest.json").read_bytes())["historical_identity"] == proof
