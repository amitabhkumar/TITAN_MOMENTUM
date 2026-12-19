"""Regression controls for submitted evidence. All observations here are synthetic."""
import json
from decimal import Decimal
from types import SimpleNamespace as NS

import pytest

from titan.common.identity import NseDeal, nse_deals
from titan.pipeline.bse_deals import read_file
from titan.pipeline.listings import access_target
from titan.pipeline.peer_selection import choose
from titan.pipeline.route8 import attested_changes, required_windows, REFERENCE_SHA
from titan.pipeline.route8_state import stamp, digest, encode
from titan.pipeline.supplemental import parse
from titan.outcomes.recall import evaluate_missed_mover_recall

SESSION = "2026-12-18"
NOW = SESSION+"T22:00:00+05:30"
AT = stamp(NOW)
A, B, C, D, E = ("INE00%dA01001" % i for i in range(1,6))


def profile(product, sales, size, amount):
    facts = dict(product=product, business_model="OEM", customer="Drivers", driver="Inputs",
                 basis="Standalone", quarter_end="2026-09-30", unit="INR crore", sales=sales)
    return dict(facts=dict(profile=dict(facts=facts), size=size), amount=amount)


def test_operating_fit_before_size_and_trading():
    pool = {A: profile("Seats",100,1,5), B:profile("Tyres",100,1,5),
            C:profile("Seats",98,100,500), D:profile("Seats",10,1,5), E:dict(amount=5)}
    result = choose(A, pool, pool)
    assert list(result) == [C, D] and result[C]["scale"] == "Comparable quarterly sales"


def test_incompatible_companies_are_not_forced_in():
    pool = {A:profile("Cement",100,1,5), B:profile("Lime",100,1,5)}
    assert not choose(A, pool, pool)


def test_distinct_issuers_and_market_scale_before_turnover():
    pool = {k:dict(amount=10, facts=dict(size=s)) for k,s in
            [(A,5),(A[:7]+"05001",5),(B,8),(B[:7]+"02001",8),(C,10),(D,5.1),(E,2)]}
    result = choose(A, pool, pool)
    assert list(result) == [D,B,C]
    assert all(r["fit"] == "Basic industry proxy" for r in result.values())


def test_missing_comparability_not_sorted_by_id():
    assert not choose(A, [A,B,C,D,E], {i:{} for i in [A,B,C,D,E]})


@pytest.mark.parametrize("absent,expected", [("1",False),("3",False),("5",False),("20",True)])
def test_mandatory_windows(absent, expected):
    periods={k:2 for k in ["1","3","5","20"] if k!=absent}
    assert required_windows(dict(peers={B:dict(excess_pp=periods)}, sector_excess_pp=periods,
                                 nifty50_excess_pp=periods)) == expected


def test_access_dates_are_independent(tmp_path):
    assert access_target(NS(staging_dir=tmp_path/"ingest-eod"/SESSION,session_date=SESSION))=="2026-12-21"
    assert access_target(NS(staging_dir=tmp_path/"ingest-morning"/SESSION,session_date=SESSION))==SESSION


def test_independent_movers_do_not_manufacture_a_forecast():
    r=evaluate_missed_mover_recall(session_date=SESSION,market_entries=[],assessed_decisions=[],publication_verified=False)
    assert r.top20_gainers_recall.headline_recall_pct is None and not r.missed_top20_gainers
    assert r.secondary_abs_move_ge_5pct_negative.expanded_recall_pct is None


def test_exchange_provenance_is_part_of_deal_identity():
    rows=[NseDeal(SESSION,"bulk_deals","501234","Client","BUY",100,Decimal("52.63"))]
    assert nse_deals(rows)[0].event_id != nse_deals(rows,venue="BSE")[0].event_id


@pytest.mark.parametrize("defect", ["ok","modified","future","wrong-day","fraction","side"])
def test_scheduled_deals_atomic(tmp_path,defect):
    day = "2026-12-17" if defect=="wrong-day" else SESSION
    qty="11.5" if defect=="fraction" else "11.0"
    side="?" if defect=="side" else "P"
    body=("DEAL_DATE,SCRIP_CODE,CLIENT_NAME,TRANSACTION_TYPE,QUANTITY,PRICE,Security_Name,REMARK\n"
          f"{day},501234,Example,{side},{qty},102.015,Sample,\n").encode()
    f=tmp_path/"bulk_deals.csv"
    f.write_bytes(body+(b"x" if defect=="modified" else b""))
    at=SESSION+"T23:00:00+05:30" if defect=="future" else NOW
    meta=dict(status="VALIDATED_DATED_RECORDS",dataset="bulk_block",requested_report_date=SESSION,
              finished_at=at,started_at=SESSION+"T20:00:00+05:30",exports=[dict(rows=1,
              source_url="https://api.bseindia.com/test",files=[dict(file=f.name,bytes=len(body),sha256=digest(body))])])
    (tmp_path/"manifest.json").write_text(json.dumps(meta))
    if defect=="ok":
        records, proof=read_file(tmp_path,SESSION,AT)
        assert records[0].quantity==11 and records[0].trade_price==Decimal("102.015")
        assert records[0].side=="BUY" and "BSE_bulk_deals" in proof
    else:
        with pytest.raises((KeyError,ValueError)):
            read_file(tmp_path,SESSION,AT)


@pytest.mark.parametrize("invalid", ["none","stale","partial","modified","missing"])
def test_unchanged_requires_both_exchanges(invalid):
    data=NS(route8_ref_time=SESSION+"T08:00:00+05:30",route8_ref={A:1,B:1})
    evidence={}
    for venue in ("BSE","NSE"):
        if venue=="BSE" and invalid=="missing":continue
        raw=dict(venue=venue,scope="All reference ISINs",reference_sha256=REFERENCE_SHA,
                 continuous=invalid!="partial",changed=[A],count=1,through=NOW)
        raw["from"]=SESSION+("T09:00:00+05:30" if invalid=="stale" else "T07:00:00+05:30")
        evidence[venue]=dict(url="https://www."+venue.lower()+"india.com/sample",report=raw,
                             sha256=digest(encode(raw)),published=NOW,available=NOW)
        if invalid=="modified":raw.update(changed=[B])
    gaps=[]
    paths, changed=attested_changes(data,dict(as_of=NOW,classification_delta=evidence), AT, gaps)
    if invalid=="none":
        assert set(paths)=={B} and changed=={A} and not gaps
    else:
        assert not paths and gaps


@pytest.mark.parametrize("invalid", ["none","late","wrong","tamper","no_overlap"])
def test_broker_observations_have_dated_lineage(invalid):
    data=NS(session_date=SESSION,nse_listings={})
    row=dict(source_id="N11",subject="Estimate update",kind="target_revision",published=NOW,
             locator="Page 1",excerpt="Earnings estimate changed",listing=["NSE","SAMPLE","EQ"],isin=A)
    raw=dict(entries=[row],publisher="Example Research",through=NOW,count=1)
    raw["from"]=SESSION+"T04:00:00+05:30"
    stream=dict(report=raw,sha256=digest(encode(raw)),url="https://example.org/feed",
                route=7,prior_success_through=SESSION+"T06:00:00+05:30",retrieved=NOW)
    doc=dict(session=SESSION,as_of=NOW,retrospective_only=False,streams=[stream])
    if invalid=="late":stream.update(retrieved=SESSION+"T23:00:00+05:30")
    if invalid=="wrong":doc["retrospective_only"]=True
    if invalid=="tamper":row["subject"]="edited"
    if invalid=="no_overlap":stream["prior_success_through"]=raw["from"]
    if invalid=="none":
        items, details=parse(data,doc,AT,AT)
        assert items[0].source=="RESEARCH_ROUTE_7" and details[7]["overlap"]==7200
        assert items[0].direction=="Pending" and items[0].security.identity_gap
    else:
        with pytest.raises(ValueError):parse(data,doc,AT,AT)

