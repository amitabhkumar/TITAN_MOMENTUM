"""Synthetic day-level checks. All securities, prices and participants are fictional."""
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from hashlib import sha256
import json
import pytest

from titan.ingest.coverage import NineRouteCoverageBuilder, momentum_route_coverage, determine_report_completeness
from titan.pipeline.case_sources import _answer, block_completion
from titan.pipeline.primary_evidence import digest
from titan.pipeline.review_followup import load_questions, _follow
from titan.pipeline.route_audit import measure
from titan.pipeline.scan_validation import Quote, identity, reference
from titan.schemas.momentum import MomentumEvidence, MomentumScan
from titan.schemas.sop_v3_models import RouteStatus

NOW = datetime(2025, 3, 11, 17, tzinfo=timezone.utc)
TODAY = NOW.date()
STAMP = NOW.isoformat()
TICK = 'IN0000000001'


def technical(annual=True):
    days = [TODAY - timedelta(days=x) for x in range(365) if (TODAY-timedelta(days=x)).weekday() < 5]
    bars = [Quote(d, 10., 100, 60, 12., 8., 10.) for d in days]
    bars[0] = Quote(TODAY, 14., 200, 100, 16., 10., 10.)
    rows = [MomentumEvidence(**reference(bars), ticker=ticker, exchange=venue, series=series,
              isin=isin, issuer_name='Test', adjustment_verified=True, rvol20_status='Verified')
            for ticker, venue, series, isin in [('DEMO','NSE','EQ',TICK),('111111','BSE','A','IN0000000002')]]
    keys = {identity(r) for r in rows}
    book = SimpleNamespace(dates=days, verified=keys, series=keys, window=lambda k:bars)
    amounts = {b.day:b.close*b.volume for b in bars}
    h = SimpleNamespace(reference=book, signal_session=str(TODAY),
                        reported_values={k:amounts for k in keys}, annual_dates=days if annual else [])
    audit = measure(h, rows)
    validation = dict(route_checks=audit, signal_session=str(TODAY), status='Matched',
                      expected_primary=2, supplied=2, verified=2, provisional=0,
                      held={}, notices=[], unmatched_symbols=[], previous_only=[])
    metrics = ('rvol20','volume20_high','delivery_pct','delivery_vs_20d_mean_ratio',
               'ma50','ma50_cross','range20','range50')
    names = ('sec_bhavdata_full_', 'BhavCopy_BSE_', 'ca_feed_', 'corporate_actions.csv', 'BSE delivery ')
    return MomentumScan(signal_session=str(TODAY),cutoff=NOW,observed_at=NOW,
        listing_count=2,adjustment_verified_count=2,max_history=len(days)-1,
        metric_counts=dict.fromkeys(metrics,2), provisional_metric_counts={},
        sources=[name+' sha256='+('a'*64) for name in names], gaps=[],
        validation=validation, observations=[], listings=rows)


def matrix(scan):
    builder = NineRouteCoverageBuilder(str(TODAY))
    for rid in range(1,10):
        builder.record_route(rid,status=RouteStatus.DONE,source='Test source',window=str(TODAY),scope='Test')
    return momentum_route_coverage(builder.build_matrix(), scan)


def done(scan):
    return {r.route_id for r in matrix(scan) if r.status == RouteStatus.DONE and r.route_id in (2,3,4)}


def test_complete_routes_and_prior_high():
    s = technical()
    assert done(s) == {2,3,4}
    m = next(iter(s.validation['route_checks']['measurements'].values()))
    assert m['2']['reported_value_ratio20'] == pytest.approx(2.8)
    assert m['3']['quantity_ratio20'] == pytest.approx(100/60)
    assert m['4'] == dict(prior_high_52w=12., breakout_52w=True)
    assert m['structure']['ma20'] == pytest.approx(10.2)
    assert m['structure']['close_location'] == pytest.approx(2/3)
    assert determine_report_completeness(matrix(s),[]).value=='COMPLETE'
    assert determine_report_completeness([matrix(s)[0]]*9,[]).value=='PRELIMINARY'


def test_independent_gaps():
    s=technical(False)
    assert done(s)=={2,3}
    s.gaps.append("BSE delivery missing")
    assert done(s)=={2}
    s.validation['held']['conflict']=['series']
    assert not done(s)


def test_counts_do_not_override_mismatches():
    s=technical()
    s.listings[0].volume += 1
    assert not done(s)
    s=technical()
    s.metric_counts['rvol20']=1
    assert done(s)=={3,4}
    s.listings=[]
    assert not done(s)


def packet(kind='Settlement', outcome='delivered', delta=0):
    event='2025-03-10/bulk_deals/1'
    q=dict(id='case1',isin=TICK,ticker='DEMO',kind=kind,source=event,required='Primary',
           question='Did the 10 March NSE sale of 12 shares by Example settle?')
    party='EXAMPLE LIMITED'
    task=dict(id=q['id'],ticker=q['ticker'],isin=TICK,kind=kind,question=q['question'],
              required=q['required'],original_event=event,trade_date='2025-03-10',
              parties=[dict(party=party,quantity_sold=12,venue='NSE')])
    src=dict(schema=1,id=q['id'],isin=TICK,kind=kind,original_event=event,published=STAMP,
             retrieved=STAMP,source_locator='https://example.org/a',source_page_or_row='1',
             provider='example.org',source_type='clearing_result',trade_date=task['trade_date'],
             party=party,quantity_sold=12+delta,venue='NSE',settlement_reference='example-id',
             final_outcome=outcome,effective_on=str(TODAY))
    if kind=='Ownership':
        task['parties'][0].update(source_legs=[event],quantity_bought=0)
        task['reconciled_reports']=[dict(venue='NSE',id=event,symbol='DEMO',isin=TICK,
            client=party,side='SELL',qty='12',price='10',matched_original_scope='True',
            covered_by='',use_once='True')]
        src.update(source_type='reconciled_beneficial_positions',positions=[dict(
            party=party,before=32,after=20+delta,other_movements=0,effective_net=-12,
            beneficial_id_reference='A',external_reconciliation='external',legs=[event])])
    if kind=='Issuer':
        src.update(source_type='issuer_response',answered_question=q['question'],
                   response='The proposal has been withdrawn.', answer_time=STAMP)
    src['request_hash']=digest(task)
    items=[]
    blobs={}
    def add(prefix, obj):
        body=json.dumps(obj).encode()
        h=sha256(body).hexdigest()
        blobs[h]=body
        items.append(dict(name='sop_v3_'+prefix+'_'+h+'.json',id=h,modifiedTime=STAMP))
        return h
    add('open_questions',dict(schema=1,scope='OPEN_QUESTIONS_ONLY',parent_sha256='a'*64,
                              recorded_at=STAMP,count=1,questions=[q]))
    anchor=add('primary',src)
    ref=dict(task=task,provider='example.org',id=q['id'],source_sha256=anchor,
             event_available=STAMP,verified=STAMP,question_sha256=digest(q),request_hash=digest(task))
    add('verified',dict(schema=1,scope='INDEPENDENTLY_VERIFIED_PRIMARY_EVIDENCE',entry=ref))
    return SimpleNamespace(ensure_folder=lambda n:n,list_files=lambda f:items,download_bytes=blobs.__getitem__)


@pytest.mark.parametrize('kind',['Settlement','Ownership','Issuer'])
def test_independent_receipt_closes_only_its_question(kind):
    c=packet(kind)
    result=load_questions(c,NOW)
    assert _follow(result,[],NOW)['resolved_count']==1
    assert not block_completion(result)
    c.list_files('processed').pop()
    assert block_completion(load_questions(c,NOW))


@pytest.mark.parametrize('kind,delta,outcome',[('Settlement',1,'delivered'),('Ownership',1,'delivered'),
                                              ('Settlement',0,'sale_disclosed')])
def test_incomplete_evidence_stays_open(kind,delta,outcome):
    ledger=load_questions(packet(kind,outcome,delta),NOW)
    assert block_completion(ledger)
    assert _follow(ledger,[],NOW)['pending']==1


def test_after_cutoff_and_unrelated_notice():
    c=packet()
    c.list_files('processed')[-1]['modifiedTime']=(NOW+timedelta(minutes=1)).isoformat()
    assert block_completion(load_questions(c,NOW))
    q=dict(kind='Issuer',question='Which year applies to the trading window?',isin=TICK,source='example-123456')
    answer='Corrected effective date of trading window closure is 1 January 2025'
    assert _answer(q,TICK+' '+answer) is None
    assert _answer(q,'example-123456 '+TICK+' '+answer)==answer


def test_independent_source_bytes_are_rechecked():
    c = packet()
    get = c.download_bytes
    primary = c.list_files("processed")[1]["id"]
    c.download_bytes = lambda key: get(key) + (b" " if key == primary else b"")
    ledger = load_questions(c, NOW)
    assert ledger["primary"]["issues"] == ["case1"]
    assert block_completion(ledger)


def test_real_notice_rows_are_used_even_when_unresolved():
    c = packet()
    c.list_files("processed").pop()
    ledger = load_questions(c, NOW)
    row = dict(isin=TICK, news_id="new-source-id", news_dt=STAMP,
               scrip_code="123456", symbol_match="ISIN", exchange="NSE")
    result = _follow(ledger, [row], NOW)
    assert result["pending"] == 1
    assert result["same_day_before_registration"] == {"case1":["new-source-id"]}


def test_no_market_wide_pass_without_both_venues_and_sources():
    s = technical()
    s.sources = []
    assert not done(s)
    s = technical()
    s.validation["unmatched_symbols"] = ["UNMATCHED/EQ"]
    assert not done(s)
