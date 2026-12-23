from datetime import datetime
from hashlib import sha256
import json
from types import SimpleNamespace as N
from unittest.mock import Mock
import pytest
from titan.ingest import late_bse as l,bse_data as b

DAY="2026-12-17"
TARGET="2026-12-18"
START=datetime.fromisoformat(TARGET+"T07:24:00+05:30")

@pytest.fixture
def prior(tmp_path):
    out=tmp_path/"staging"/"ingest-morning"/TARGET/"bse_data"
    out.mkdir(parents=True)
    source=tmp_path/"eod_history"/"NSE"/DAY/"ingest_summary.json"
    source.parent.mkdir(parents=True)
    download=dict(method="browser_download",source_url=b.SCRIP_URL,retrieved_at=DAY+"T21:00:00+05:30",
                  sha256="1"*64,validation={"members":[{"name":"SCRIP/BSE_EQ_SCRIP_16122026.csv"}]})
    row=dict(dataset="regulatory_files",status="PARTIAL",requested_report_date=DAY,
             page_http_status=200,downloads=[download])
    job=dict(job="ingest-eod",date_tag=DAY,is_trading_day=True,finished_at_ist=DAY+"T22:01:00+05:30",
             steps={"bse_data":{"manifest":{"date_plan":{"eod_date":DAY},"datasets":[row]}}})
    def write():
        source.write_text(json.dumps(job))
    write()
    return out,row,write

def run(out,fetch,**kw):
    return l.recover(None,out,kw.get("clock",START),kw.get("explicit"),
                     kw.get("results",[dict(status="COMPLETE")]),fetch)

def test_stale_only_once(prior):
    out,_,_=prior
    get=Mock(return_value={"status":"PARTIAL"})
    assert run(out,get)["state"]=="QUARANTINED"
    assert run(out,get)["state"]=="PRIOR_ATTEMPT"
    get.assert_called_once_with(None,"regulatory_files",DAY,out)

@pytest.mark.parametrize("case",["verified","denied","wrong","duplicate","current","calendar","wrong_date","absent","access"])
def test_skip(prior,case):
    out,row,write=prior
    kw={}
    if case=="verified":row.update(record_dates_match=True,status="VALIDATED_DATED_RECORDS")
    if case=="denied":row["page_http_status"]=403
    if case=="wrong":row["downloads"][0]["source_url"]="invalid"
    if case=="duplicate":row["downloads"]*=2
    if case=="current":row["downloads"][0]["validation"]["members"][0]["name"]="BSE_EQ_SCRIP_17122026.csv"
    if case=="calendar":kw["clock"]=START.replace(hour=10)
    if case=="wrong_date":kw["explicit"]=DAY
    if case=="absent":row.clear()
    if case=="access":kw["results"]=[{"status":"ACCESS_BLOCKED"}]
    write()
    get=Mock()
    assert run(out,get,**kw)["state"] in {"ALREADY_VALIDATED","OUTSIDE_WINDOW","HELD","SOURCE_HOLD"}
    get.assert_not_called()

def test_interruption(prior):
    out,_,_=prior
    get=Mock(side_effect=OSError("private"))
    assert run(out,get)["state"]=="HELD"
    assert run(out,get)["state"]=="PRIOR_ATTEMPT"
    assert get.call_count==1

@pytest.mark.parametrize("case",["identity","series","code","conflict","hash","future","duplicate","status"])
def test_join(monkeypatch,prior,case):
    out,_,_=prior
    data=out/"regulatory_files"
    data.mkdir()
    (data/"00_scrip.zip").write_bytes(b"demo")
    home=out.parents[3]
    (home/"processed").mkdir()
    ref=dict(signal=DAY,target=TARGET,access_granted=False,forecast_credit=False,state="DATED_ARCHIVE_ONLY",
             sha256="1"*64 if case=="hash" else sha256(b"demo").hexdigest(),
             verified_at=START.replace(hour=8 if case=="future" else 7).isoformat())
    (home/"processed"/("bse_late_reference_"+TARGET+".json")).write_text(json.dumps(ref))
    ident="INE999Z01012"
    sec=N(exchange="BSE",ticker="500123",series="A" if case!="series" else "X",
          isin="" if case=="code" else "INE999Z01018" if case=="conflict" else ident)
    a=dict(FinInstrmId="500123",Sts="S",SctySrs="A",TckrSymb="TEST",ISIN=ident)
    r=dict(ScripCode="500123",Status="A" if case=="status" else "S",GroupName="A",ScripId="TEST",GSM="100",ESM="100")
    monkeypatch.setattr(b,"regulatory_tables",lambda *_:[("eq",[],[a]),("reg",[],[r])])
    rec=[dict(id="one",current="test")]*(2 if case=="duplicate" else 1)
    reg=dict(status="INDEXED",review_count=len(rec),records=rec)
    report=N(pending_items=[N(pending_id="test",security=sec)])
    result=l.reference_index(home/"staging",ref,reg,report,START)
    assert not result["access_granted"] and not result["forecast_credit"]
    if case in ("hash","future","duplicate"):
        assert "by_id" not in result
    else:
        assert result["by_id"]["one"]["state"]==dict(identity="LISTING_REFERENCE",series="SERIES_REVIEW",code="CODE_ONLY").get(case,"HOLD")
