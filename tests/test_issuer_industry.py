from datetime import datetime, timedelta
from hashlib import sha256
from types import SimpleNamespace as NS
from unittest.mock import Mock

import pytest

from test_eod_sync import Drive
from titan.common.industry import (MASTER, NIFTY, constituents, encode, profile, resolve,
                                   validate_cache, verify_isin)
from titan.ingest import issuer_profiles as reader
from titan.pipeline.issuer_context import benchmark, enrich_metrics, load_master
from titan.pipeline.staged_loader import StagedSessionData, _sectors
from titan.storage.scan_inputs import ScanInputs

DAY = "2026-12-14"
NOW = datetime.fromisoformat(DAY+"T21:00:00+05:30")
END = NOW + timedelta(minutes=30)
ABB = "INE117A01022"
BHEL = "INE257A01026"
URL = "https://www.bseindia.com/stock-share-price/abb-india-ltd/abb/500002/"
CELLS = [["Industry Classification of ABB India Ltd(500002)"],
         ["Macro-Economic Indicator", ":Industrials"], ["Sector :", "Capital Goods"],
         ["Industry", "Electrical Equipment"], ["Basic Industry", "Heavy Electrical Equipment"]]


def sample():
    return profile("BSE", "500002", ABB, URL, f"(ABB | 500002 | {ABB})", CELLS, NOW)


def snapshot():
    return dict(session=DAY, version=1, profiles={ABB:sample()}, last_attempt={}, gaps=[])


def save(path, obj):
    (path/"reference_data").mkdir(parents=True, exist_ok=True)
    raw = encode(obj)
    (path/"reference_data"/MASTER).write_bytes(raw)
    proof = dict(file=MASTER, status="Partial", completed=NOW.isoformat(), sha256=sha256(raw).hexdigest())
    (path/"ingest_summary.json").write_bytes(encode(dict(date_tag=DAY, industry_master=proof)))
    return proof


def test_bse_visible_profile_and_link_must_match():
    assert sample()["basic_industry"] == "Heavy Electrical Equipment"
    for url, isin, cells in [(URL+"500103/", ABB, CELLS), (URL, BHEL, CELLS),
                             (URL.replace("india.com", "india.com.invalid"), ABB, CELLS),
                             (URL, ABB, CELLS[1:]), (URL, ABB, CELLS[:-1]),
                             (URL, ABB, CELLS+[CELLS[-1]])]:
        with pytest.raises(ValueError):
            profile("BSE", "500002", isin, url, f"(ABB | 500002 | {ABB})", cells, NOW)


def test_nse_profile_normalization_without_api():
    url = "https://www.nseindia.in/get-quote/equity/AAKASH/Aakash-Exploration-Services-Limited"
    cells = [["Macro-Economic Sector", "Energy"], ["Sector", "Oil Gas & Consumable Fuels"],
             ["Industry", "Oil"], ["Basic Industry", "Offshore Support Solution Drilling"]]
    result = profile("NSE", "AAKASH", "INE087Z01024", url, "Aakash (INE087Z01024)", cells, NOW)
    assert benchmark(result) == "Nifty Oil & Gas"
    assert not benchmark(sample())


def test_issuer_universe_rejects_ambiguous_or_malformed_codes(tmp_path):
    path = tmp_path/"bse_data/security_master/security_master.csv"
    path.parent.mkdir(parents=True)
    rows = "Status,Segment,ISIN_NUMBER,SCRIP_CD,NSURL\n"+f"Active,Equity,{ABB},500002,{URL}\n"
    path.write_text(rows)
    assert reader.universe(tmp_path) == {ABB: ("BSE", "500002", URL)}
    path.write_text(rows+f"Active,Equity,{ABB},500103,{URL.replace('500002','500103')}\n")
    assert not reader.universe(tmp_path)


def test_constituents_require_complete_unique_issuer_snapshot():
    rows = [f"ABB,Capital Goods,ABB,EQ,{ABB}"]
    for i in range(999):
        for digit in range(10):
            try:
                isin = verify_isin(f"INE{i:08}{digit}")
                break
            except ValueError:
                continue
        rows.append(f"Example,Power,TEST{i},EQ,{isin}")
    header = "Company Name,Industry,Symbol,Series,ISIN Code\n"
    assert constituents((header+"\n".join(rows)).encode())[ABB] == "Capital Goods"
    for bad in (rows[1:], rows[1:]+[rows[1]], [rows[0].replace("Capital Goods","Nifty Energy")]+rows[1:]):
        with pytest.raises(ValueError):
            constituents((header+"\n".join(bad)).encode())


def test_read_visible_dialog_once():
    page = Mock(url=URL)
    page.goto.return_value.status = 200
    page.get_by_text.return_value.inner_text.return_value = f"(ABB | 500002 | {ABB})"
    table = page.locator.return_value.filter.return_value
    table.locator.return_value.evaluate_all.return_value = CELLS
    assert reader.read_page(page, "BSE", "500002", ABB, URL, lambda: NOW, END) == sample()
    page.get_by_role.return_value.click.assert_called_once()


def test_access_denied_stops_venue_and_never_invents_classification():
    obj = snapshot()
    obj["profiles"].clear()
    page = Mock()
    page.goto.return_value.status = 403
    reader.enrich(obj, {ABB:("BSE","500002",URL), BHEL:("BSE","500103",URL.replace("500002","500103"))},
                  page, lambda: NOW, END)
    assert page.goto.call_count == 1 and obj["gaps"][0][1] == "HTTP 403" and not obj["profiles"]


def test_conflicts_quarantined_and_stale_profiles_expire():
    obj = snapshot()
    obj.update(nifty=dict(url=NIFTY, sectors={ABB:"Power"}, observed=NOW.isoformat()))
    assert resolve(obj, END) == ({}, [ABB])
    assert not resolve(obj, END+timedelta(days=91))[0]
    assert not resolve(obj, NOW-timedelta(seconds=1))[0]


@pytest.mark.parametrize("fault", ["hash", "cutoff", "identity", "none"])
def test_receipt_gate(tmp_path, fault):
    obj = snapshot()
    if fault == "identity":
        obj["profiles"][ABB]["basic_industry"] = "Changed"
    save(tmp_path, obj)
    if fault == "hash":
        (tmp_path/"reference_data"/MASTER).write_bytes(encode(obj)+b" ")
    data = StagedSessionData(DAY, tmp_path)
    load_master(data, NOW-timedelta(seconds=1) if fault == "cutoff" else END)
    assert bool(data.industry_by_isin) == (fault == "none")
    assert bool(data.classification_gaps) == (fault != "none")


def test_cold_restore_into_next_morning(tmp_path):
    remote = tmp_path/"remote"
    drive = Drive(remote)
    save(remote/"staging/ingest-eod"/DAY, snapshot())
    drive.list_files = lambda parent: [dict(item, modifiedTime=NOW.isoformat()) for item in drive._list(parent, False)]
    tomorrow = NOW + timedelta(hours=11)
    staging = tmp_path/"staging"
    scan = ScanInputs(drive, staging, tomorrow, {})
    scan.industry(NOW.date())
    assert len(scan.log["verified"]) == 2 and not drive.uploads
    folder = staging/"ingest-morning"/str(tomorrow.date())
    get = Mock(side_effect=OSError("offline"))
    receipt = reader.acquire(folder, tomorrow+timedelta(minutes=5), clock=lambda:tomorrow, get=get)
    raw = (folder/"reference_data"/MASTER).read_bytes()
    restored = validate_cache(raw, receipt, folder.name, tomorrow)
    assert restored["profiles"][ABB] == sample() and receipt["gaps"] and get.call_count == 1
    assert reader.acquire(folder, END, clock=lambda:tomorrow, get=get)["status"] == "Unavailable"
    assert get.call_count == 1


def test_multiple_memberships_cannot_supply_peers(tmp_path):
    data = StagedSessionData(DAY, tmp_path)
    data.nse_listings[("ABB","EQ")] = NS(isin=ABB)
    path = tmp_path/"symbols.csv"
    path.write_text("symbol,isin,sector_index_name,sector_effective_date,industry\n"
                    + "".join(f"ABB,{ABB},Nifty {index},{DAY},Capital Goods\n" for index in ("Energy","India")))
    info = dict(status="ok",sha256=sha256(path.read_bytes()).hexdigest(),completed_at_ist=NOW.isoformat())
    steps = {"reference_data":{"manifest":{"fetches":{"symbol_sector_map":info}}}}
    (tmp_path/"ingest_summary.json").write_bytes(encode(dict(date_tag=DAY, steps=steps)))
    _sectors(data, path, END)
    assert data.classifications[ABB]["sector"] == "Capital Goods" and not data.industry_by_isin
    assert data.symbol_sector_map["ABB"] == "Nifty Energy | Nifty India"


def test_peers_require_same_window_and_verified_basis_and_exclude_dual_listings(tmp_path):
    data = StagedSessionData(DAY, tmp_path)
    sessions = [str(i) for i in range(21)]
    data.history_health = dict(sessions=sessions)
    secs, rows = {}, {}
    for i in range(11):
        key = str(i)
        isin = str(min(i,9))
        data.classifications[isin] = dict(sector="Power", industry="Other" if i==7 else "Power")
        data.industry_by_isin[isin] = "Electricity"
        secs[key] = NS(identity_state="Verified", isin=isin, ticker=key, series="EQ", exchange="NSE")
        rows[key] = dict(listing_id=key, adjustment_status="Verified", evidence_ids=["market-history"],
                         signal_session="0", values=dict(reported_turnover_inr=i+1, return_1_pct=i))
    rows["5"]["adjustment_status"] = "Provisional"
    rows["6"]["signal_session"] = "1"
    secs["8"].identity_state = "Unresolved"
    enrich_metrics(data, rows, secs)
    assert [r["peer_listing_id"] for r in rows["0"]["comparisons"]] == ["1", "2", "3"]
    assert rows["0"]["comparisons"][0]["returns"][0]["excess_pp"] == -1
    assert all(rows[str(i)]["peer_status"] == "Missing" for i in range(5,11))
    assert rows["8"]["sector"] is None
