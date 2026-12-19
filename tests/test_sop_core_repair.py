import pytest

from tests.test_momentum_history import DAY, _session
from titan.ingest.nse_access import reconciled_record_to_access_status
from titan.schemas.sop_v3_models import AccessLabel
from titan.storage.eod_history import build_eod_bundle
from titan.storage.eod_sync import restore_nse_twins


def pair(root, other_price=101):
    full = _session(root / "full", DAY, price=101).staging_dir
    thin = _session(root / "thin", DAY, price=other_price).staging_dir
    (thin / "reference_data" / f"ca_feed_{DAY:%d%m%Y}.csv").unlink()
    return dict(build_eod_bundle(f, "NSE") for f in (thin, full))


def test_restore_richer_acquisition_independent_of_listing_order(tmp_path):
    items = pair(tmp_path)
    dest = tmp_path / "NSE" / str(DAY)
    for copies in (items, dict(reversed(items.items()))):
        assert restore_nse_twins(copies, dest) == list(items)[1]
        assert (dest / "reference_data" / f"ca_feed_{DAY:%d%m%Y}.csv").is_file()


@pytest.mark.parametrize("corrupt", [True, False])
def test_no_restore_when_prices_differ_or_checksum_fails(tmp_path, corrupt):
    items = pair(tmp_path, 101 if corrupt else 102)
    if corrupt:
        items[next(iter(items))] += b"tamper"
    dest = tmp_path / "NSE" / str(DAY)
    with pytest.raises(ValueError):
        restore_nse_twins(items, dest)
    assert not dest.exists()


@pytest.mark.parametrize("access,series,expected", [
    ("Unknown", "EQ", AccessLabel.UNKNOWN), ("Unknown", "BE", AccessLabel.UNKNOWN),
    ("Blocked", "EQ", AccessLabel.UNAVAILABLE), ("Blocked", "ST", AccessLabel.UNAVAILABLE),
])
def test_access_cannot_be_promoted_by_complete_master_or_band(access, series, expected):
    rec = dict(series=series, master_snapshot={"blockers": []}, band_snapshot_status="COMPLETE",
               trading_access=access, pending_checks=["unverified session"])
    assert reconciled_record_to_access_status(rec).label == expected


def test_special_session_requires_both_legs_and_exact_listing():
    from datetime import date
    from types import SimpleNamespace
    from titan.pipeline.momentum_history import _bridge_matches
    older, special, newer = [date(2026, 11, i) for i in (6, 8, 9)]
    links = {special: {"listing": (None, SimpleNamespace(close=102), 100)}}
    assert _bridge_matches(links, older, newer, "listing", 100, 102)
    for key, first, last in [("other", 100, 102), ("listing", 101, 102), ("listing", 100, 105)]:
        assert not _bridge_matches(links, older, newer, key, first, last)


def test_delivery_date_arithmetic_and_scrip_code():
    import io
    import zipfile
    from datetime import date
    from titan.storage.eod_support import delivery_rows
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("SCBSEALL0812.TXT",
                   "DATE|SCRIP CODE|DELIVERY QTY|DAY'S VOLUME|DELV. PER.\n08122026|500001|20|100|20.00\n")
    assert delivery_rows(buf.getvalue(), DAY) == {"500001": (100, 20)}
    with pytest.raises(ValueError):
        delivery_rows(buf.getvalue(), date(2025, 12, 8))


def test_bse_actions_require_a_complete_dated_snapshot(tmp_path):
    import csv
    import hashlib
    import json
    from tests.test_momentum_history import CUTOFF
    from titan.pipeline.momentum_history import _bse_actions, MomentumHistory

    stage = _session(tmp_path, DAY, price=100)
    directory = stage.staging_dir
    path = directory / "bse_data/corporate_actions/corporate_actions.csv"
    path.parent.mkdir(parents=True)
    with path.open("w") as f:
        csv.writer(f).writerows([["scrip_code", "Purpose", "exdate"], ["500001", "Bonus", "20261120"]])
    url = ("https://api.bseindia.com/BseIndiaAPI/api/DefaultData/w?"
           "Fdate=20251203&TDate=20270107&ddlcategorys=E&segment=0&strSearch=S")
    ds = {"dataset": "corporate_actions", "requested_report_date": str(DAY),
          "requests": [{"url": url, "http_status": 200}],
          "exports": [{"source_url": url, "rows": 1, "files": [
              {"file": path.name, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}]}],
          "finished_at": CUTOFF.isoformat(), "status": "VALIDATED_DATED_RECORDS", "window_dates_match": True}
    (directory / "ingest_summary.json").write_text(json.dumps({
        "date_tag": str(DAY), "steps": {"bse_data": {"manifest": {"datasets": [ds]}}}}))
    result = MomentumHistory(str(DAY))
    _, affected = _bse_actions(stage, DAY, CUTOFF, result)
    assert affected == {"500001"}
    path.write_text(path.read_text().replace("500001", "500002"))
    with pytest.raises(ValueError):
        _bse_actions(stage, DAY, CUTOFF, result)


def test_group_opposing_events_only_when_master_proves_identity():
    from titan.pipeline.review_digest import group_evidence
    from tests.test_momentum_history import ISIN
    sec = {"ticker": "ACME", "series": "ST", "exchange": "NSE", "isin": "NSE:ACME"}
    decisions = [{"security": sec, "decision_id": str(i), "direction": d}
                 for i, d in enumerate(("Bullish", "Bearish"))]
    rec = {"target_date": "2026-12-08", "symbol": "ACME", "series": "ST",
           "master_snapshot": {"symbol": "ACME", "series": "ST", "isin": ISIN, "raw_codes": {"DelFlg": "N"}}}
    access = {"target_date": "2026-12-08", "report_date": "2026-12-07", "records": [rec],
              "master": {"status": "VALIDATED_DOWNLOAD", "file_date": "2026-12-07"}}
    result = group_evidence(decisions, access, "2026-12-08", "2026-12-07")
    assert result["unique_issuers"] == 1 and result["issuers"][0]["opposing_directions"]
    assert len(result["issuers"][0]["events"]) == 2
    assert group_evidence(decisions, access, "2026-12-09", "2026-12-07")["unique_issuers"] == 0
