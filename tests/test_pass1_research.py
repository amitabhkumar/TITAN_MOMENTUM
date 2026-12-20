from datetime import date, datetime
import gzip
import json
from types import SimpleNamespace as NS

import pytest

from titan.pipeline import route8_state as st
from titan.pipeline.momentum_history import _verified_copy, MomentumHistory
from titan.pipeline.peer_selection import context20, choose
from titan.pipeline.session_checks import review, target_index, same_listing
from titan.storage import dated_sme


TARGET = "2026-12-21"
DAY = "2026-12-18"
I, P, Q, Z = ("INE00" + n + "A01001" for n in "1234")


def test_context_keeps_primary_and_rejects_same_issuer():
    u = {p: dict(pct=dict.fromkeys(["1", "3", "5", "20"], 3.1),
                 facts={"size": 50 + n}, listing=["NSE", p, "EQ"]) for n, p in enumerate([I, P, Q, Z, I[:-1]+"8"])}
    sel = choose(I, [P, Q], u)
    assert not context20(I, u, u, sel)
    del u[P]["pct"]["20"]
    extra = context20(I, u, u, sel)
    assert set(extra) == {Q, Z} and extra[Q]["primary"] and not extra[Z]["primary"]
    assert set(sel) == {P, Q} and extra[Q]["excess_pp"]["3"] == 0
    del u[I]["pct"]["20"]
    assert not context20(I, u, u, sel)


def test_context_cannot_weaken_product_evidence():
    u = {p: dict(pct=dict.fromkeys(["1", "3", "5", "20"], 1.), listing=[]) for p in [I, P, Q]}
    del u[P]["pct"]["20"]
    assert not context20(I, u, u, {P: {"fit": "Product and business model matched"}})


@pytest.mark.parametrize("offset,windows", [(0, set()), (1, {"1"}), (3, {"1","3"}), (5, {"1","3","5"})])
def test_window_must_not_cross_action(offset, windows):
    dates = [f"2026-12-{n}" for n in [18,17,16,15,14,11]]
    bars = [NS(session_date=d, close=100, volume=1) for d in dates]
    listing = NS(prior=bars[:0:-1], signal=bars[0], action_free_from=dates[offset])
    r = NS(close=105, signal_session=DAY, exchange="BSE", series="A", ticker="500001",
           isin=I, adjustment_verified=False, returns={})
    data = NS(route8_returns={}, route8_limited={})
    st.collect_returns(data, listing, r, dates)
    assert not data.route8_returns
    assert set(next(iter(data.route8_limited.values()), {"pct": {}})["pct"]) == windows
    data.route8_limited.clear()
    bars[1].volume = 0
    st.collect_returns(data, listing, r, dates)
    assert not data.route8_limited


def test_master_excludes_rights_and_enforces_cutoff():
    day = date.fromisoformat(DAY)
    name = dated_sme.filename(day).split("/")[-1]
    text = ("FinInstrmId,TckrSymb,SctySrs,ISIN,FinInstrmNm,PricRg,SctyStsNrmlMkt,"
            "ElgbltyNrmlMkt,CallAuctnInd,DelFlg,ElgbltyClsgAuctnSsn\n"
            "1,EX,ST,INE001A01001,Example,10-20,6,1,5,N,0\n"
            "2,EX-RE,ST,INE001A20001,Rights,10-20,6,1,5,N,0\n").encode()
    raw = gzip.compress(text)
    rec = dict(filename=name, file_date=DAY, status="VALIDATED_DOWNLOAD",
               source_url="https://nsearchives.nseindia.com/content/cm/"+name,
               bytes=len(raw),sha256=st.digest(raw),csv_bytes=len(text),csv_sha256=st.digest(text),
               rows=2,retrieved_at=DAY+"T16:00:00+05:30")
    source = dict(steps=dict(nse_reports=dict(manifest=dict(datasets=[rec]))))
    at = datetime.fromisoformat(rec["retrieved_at"])
    assert dated_sme.verified(day, raw, source, at)[0] == {("EX","ST"):(I,"Example")}
    with pytest.raises(ValueError):
        dated_sme.verified(day, raw, source, at.replace(hour=15))
    with pytest.raises(ValueError):
        dated_sme.verified(day, raw+b"x",source,at)


def test_enriched_copy_requires_same_core(tmp_path):
    other = tmp_path / "alt"
    other.mkdir()
    def read(folder, rec):
        rec.received = st.stamp(DAY+"T21:00:00+05:30")
        rec.hashes = dict(nse="v1",equity_l="e")
        if folder == other:
            rec.hashes.update(sme_identity="a",nse=sha)
            return {("NSE","X","SM",I):1}, {I}
        return {}, set()
    sha = "v1"
    assert _verified_copy(tmp_path, other, MomentumHistory(DAY),read)[1] == {I}
    sha = "v2"
    with pytest.raises(ValueError):
        _verified_copy(tmp_path,other,MomentumHistory(DAY),read)


def test_session_review_never_migrates_series():
    row = dict(symbol="EX",series="EQ",target_date=TARGET,reg1_effective_date=TARGET,
               master_snapshot=dict(symbol="EX",series="EQ",isin=I,raw_codes={"DelFlg":"N"},
                                    session_mode="PERIODIC_CALL_AUCTION"))
    idx = target_index([row],TARGET)
    assert "auction" in review(idx,"EX",I,"EQ")[0]
    assert "Series change" in review(idx,"EX",I,"BE")[0]
    assert not review(idx,"EX",P,"EQ")[1]
    assert not review(target_index([row,row],TARGET),"EX",I,"EQ")[1]
    assert not target_index([dict(row,reg1_effective_date=DAY)],TARGET)
    assert not same_listing(NS(master_isins={("EX","EQ"):P}),NS(ticker="EX",series="EQ",isin=I))


def test_delta_forbids_backdating_and_overwrite(tmp_path,monkeypatch):
    p = tmp_path/st.ADDITIONS
    path = list("abcdefgh")
    dt = TARGET+"T09:00:00+05:30"
    p.write_text(json.dumps(dict(reference=st.REFERENCE_SHA,prepared=dt,rows={I:dict(path=path,observed=dt)})))
    monkeypatch.setattr(st,"ADDITIONS_SHA",st.digest(p.read_bytes()))
    doc = dict(rows={},paths={"g":path})
    assert I in st.additions(p,doc,st.stamp(dt))[0]
    with pytest.raises(ValueError):
        st.additions(p,doc,st.stamp(dt).replace(hour=8))
    with pytest.raises(ValueError):
        st.additions(p,dict(doc,rows={I:{}}),st.stamp(dt))
    p.write_bytes(p.read_bytes()+b" ")
    with pytest.raises(ValueError):
        st.additions(p,doc,st.stamp(dt))

