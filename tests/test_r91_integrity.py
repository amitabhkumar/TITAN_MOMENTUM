"""Offline operational contract tests. All issuers, market values and filings are fixtures."""
from collections import defaultdict
from copy import deepcopy
from datetime import datetime, date, timedelta
from pathlib import Path
from types import SimpleNamespace as N
from tempfile import TemporaryDirectory
import gzip
import json
import unittest
from hashlib import sha256
from unittest.mock import Mock, patch

from titan.common.calendar_gate import IST
from titan.pipeline.handoff import (seal, publish, checks, read_for_research, read_pair,
                                   fingerprint, event_key, LISTS)
from titan.pipeline.four_levels import load, PREFIX
from titan.pipeline.action_boundary import corroborate, SplitHistory
from titan.pipeline.momentum_history import MomentumHistory, _reconcile_actions
from titan.pipeline.scan_validation import SourceBook
from titan.ingest.ownership_selection import plan, qualification, header
from titan.ingest.weekly_ownership import Drive
from titan.features.market_metrics import DailyOhlcvBar, _adjusted_bar
from titan.pipeline.digest_exporter import _atomic_write_json

OLD = "INE000A01011"
NEW = "INE000A01029"
T = datetime(2026,12,24,21,0,tzinfo=IST)
DAY = str(T.date())


def quote(day, close, prev, volume=100):
    return N(model_copy=lambda update:N(**update)), DailyOhlcvBar(
        session_date=str(day),open=close,high=close+1,low=close-1,close=close,
        volume=volume,deliverable_qty=volume//2),prev


class Actions(unittest.TestCase):
    def setUp(self):
        self.day, self.ex = date(2026,12,23), T.date()
        self.o, self.n = ('NSE','SAMPLE','EQ',OLD), ('NSE','SAMPLE','EQ',NEW)
        self.b, self.c = ('BSE','500001','A',OLD), ('BSE','500001','A',NEW)
        self.before = {self.o:quote(self.day,500,490), self.b:quote(self.day,502,489)}
        self.after = {self.n:quote(self.ex,105,500), self.c:quote(self.ex,106,502)}
        self.events = [dict(ca_type='split',purpose='Face Value Split From Rs 10 to Rs 2',
                            ex_date=DAY,price_factor='.2',isin=OLD,symbol='SAMPLE',needs_manual_review='False')]
        self.terms = {('500001',self.ex):[dict(short_name="SAMPLE",Purpose="Stock Split From Rs.10/- to Rs.2/-")]}

    def proof(self):
        return corroborate(self.before,self.after,self.o,self.n,self.day,self.ex,self.events,self.terms)

    def test_verified_split_and_volume(self):
        step, independent, code = self.proof()
        self.assertEqual((step,independent,code),(.2,.2,'500001'))
        v=_adjusted_bar(self.before[self.o][1].model_copy(update={'corporate_action_adj_factor':step}))
        self.assertEqual((v.close,v.volume,v.deliverable_qty),(100,500,250))
        self.assertEqual(_adjusted_bar(v),v)

    def test_restatement_only_once(self):
        self.after[self.n]=quote(self.ex,105,100)
        self.assertEqual(self.proof()[0],.2)
        self.before[self.o][1].corporate_action_adj_factor=.2
        self.assertIsNone(self.proof())

    def test_combined_event(self):
        self.events.append(dict(self.events[0],ca_type='bonus',purpose='Bonus 3:1',price_factor='.25'))
        self.assertIsNone(self.proof())
        self.terms['500001',self.ex].append(dict(short_name="SAMPLE",Purpose="Bonus issue 3:1"))
        self.assertEqual(self.proof()[0],.05)
        self.events.reverse()
        self.assertEqual(self.proof()[1],.05)

    def test_similar_code_is_not_proof(self):
        self.before.pop(self.b)
        self.assertIsNone(self.proof())

    def test_duplicate_or_wrong_event(self):
        self.events*=2
        self.assertIsNone(self.proof())
        self.events.pop()
        for field, value in [('price_factor','.5'),('needs_manual_review','True'),('isin',NEW),
                             ('ex_date','2026-12-22'),('symbol','OTHER'),('purpose','Bonus 4:1')]:
            with self.subTest(field=field),patch.dict(self.events[0],{field:value}):
                self.assertIsNone(self.proof())

    def test_missing_adjacent_session(self):
        self.day -= timedelta(days=1)
        self.before = {self.o:quote(self.day,500,490), self.b:quote(self.day,502,489)}
        self.assertIsNone(self.proof())

    def test_obsolete_notice_is_never_the_price_key(self):
        stale="INE000A01037"
        self.events[0]["isin"]=stale
        self.assertEqual(self.proof()[0],.2)
        self.after[("NSE","OTHER","EQ",stale)]=quote(self.ex,101,500)
        self.assertIsNone(self.proof())

    def test_reject_discontinuity(self):
        self.after[self.n]=quote(self.ex,50,400)
        self.assertIsNone(self.proof())

    def test_multiple_bse_classes(self):
        self.after[('BSE','500003','B',NEW)]=quote(self.ex,102,502)
        self.assertIsNone(self.proof())

    def test_joint_identity_and_independent_book(self):
        book=SourceBook([self.ex,self.day],self.day,self.ex,self.events,self.day,set(),[],{})
        state=MomentumHistory(DAY,bse_terms=self.terms)
        actions=defaultdict(list,{OLD:[(self.ex,.2)]})
        joins=SplitHistory(self.events)
        joins.advance(self.ex,self.after,state,actions,book,[])
        book.capture(self.ex,self.after,{NEW})
        _reconcile_actions(actions,{'SAMPLE':[(OLD,self.ex,None,self.events[0]['purpose'])]},
                           self.after,{NEW},state)
        joins.advance(self.day,self.before,state,actions,book,[])
        book.capture(self.day,self.before,{OLD})
        self.assertEqual(joins.confirmed[self.n]["prior_isin"], OLD)
        self.assertEqual(joins.confirmed[self.n]["bse"], "500001")
        self.assertEqual(actions[NEW],[(self.ex,.2)])
        self.assertEqual(book.window(self.n)[1].close,100)
        self.assertEqual(book.window(self.n)[1].volume,500)
        self.assertEqual(self.before[self.n][1].close,500)


class Ownership(unittest.TestCase):
    def setUp(self):
        self.x=dict(FLD_ScripCode='500001',Company_NAme='Example',D='2026-12-01T10:00:00',
                    sQtrName='June',EndDate='2026-06-30',XBRLAttachment='/500001_A.html')
        self.y=dict(self.x,D='2026-10-20T10:00:00',sQtrName='September',EndDate='2026-09-30',
                    XBRLAttachment='/500001_B.html')

    def test_two_clocks_and_no_duplicate(self):
        a=plan([self.x,self.y,self.y],T)
        self.assertEqual(a,plan([self.y,self.x],T))
        self.assertEqual(len(a),2)
        self.assertTrue(a[0]['selection']['earlier_period'])
        self.assertTrue(a[1]['selection']['latest_period_candidate'])

    def test_ties_are_not_guessed(self):
        z=dict(self.y,XBRLAttachment='/500001_C.html')
        a=plan([z,self.y],T)
        self.assertTrue(all(q['selection']['tied_revision'] for q in a))
        self.assertTrue(all(q['selection']['tied_publication'] for q in a))

    def test_no_late_or_cross_code(self):
        self.assertFalse(plan([dict(self.y,D='2026-12-26T12:00:00')],T))
        for url in ('https://elsewhere.example/500001_A.html','/500002_A.html'):
            with self.assertRaises(ValueError):
                plan([dict(self.y,XBRLAttachment=url)],T)
        with self.assertRaises(ValueError):
            plan([self.x,dict(self.x,EndDate="2026-09-30")],T)

    def test_header_vs_issuer(self):
        a=plan([self.y],T)[0]
        h=header([[['Scrip Code','500001'],['ISIN',OLD],['Quarter ended','30-09-2026'],
                   ['Type of report','Quarterly']]])
        self.assertFalse(qualification(a,h)['usable_as_period_evidence'])
        q=qualification(a,h,{'500001':OLD})
        self.assertTrue(q['usable_as_period_evidence'])
        self.assertFalse(q['settlement_verified'] or q['current_position_verified'])
        for change in (dict(body_isin='ZZZ999Z99999'),dict(body_end='2026-09-29'),
                       dict(body_isin=NEW),dict(filing_type='Pre-listing'),dict(body_code='500002')):
            self.assertFalse(qualification(a,dict(h,**change),{'500001':OLD})['usable_as_period_evidence'])

    def test_missing_checksum_vs_conflict(self):
        data=b'proof'
        d=Drive.__new__(Drive)
        d.folder='folder'
        d.client=Mock()
        d.client.create_bytes.return_value=('id',None)
        d.client.download_bytes.return_value=data
        d.files=Mock()
        meta=dict(id='id',parents=['folder'],trashed=False,shared=False,size='5',name='new')
        d.files.get.return_value.execute.return_value=meta
        self.assertEqual(d.save('new',data,'application/json'),'id')
        d.client.download_bytes.assert_called_once()
        d.client.download_bytes.return_value=b'wrong'
        with self.assertRaises(ValueError):
            d.save('new',data,'application/json')
        meta['sha256Checksum']='0'*64
        d.client.download_bytes.reset_mock()
        with self.assertRaises(ValueError):
            d.save('new',data,'application/json')
        d.client.download_bytes.assert_not_called()

    def test_event_id_issuer_document_and_order(self):
        key=lambda doc,issuer='500001':event_key('BSE','news','L',issuer,doc)
        self.assertEqual([key(x) for x in ('a','b')],list(reversed([key(x) for x in ('b','a')])))
        self.assertNotEqual(key('a'),key('a','500002'))
        self.assertNotEqual(key('a'),key('b'))

def sample():
    run=dict(session_date=DAY,mode="EVENING_DISCOVERY",run_id="SYNTH",is_trading_day=True,
             artifact_basename="synthetic",cutoff_time_ist=T.isoformat(),completeness="PRELIMINARY",
             completion_time_ist=T.isoformat())
    tri=dict(headline_decisions=[],flagged_decisions=[],routine_items=[],pending_items=[],
             accounting=dict(assessed_items=0,raw_items=0,unique_items=0,routine_items=0,pending_items=0))
    doc=dict(generated_at_ist=T.isoformat(),run_metadata=run,triage_summary=tri,
             routes_coverage=[dict(route_id=i,status='Partial') for i in range(1,10)],
             pdf_delivery=dict(durably_frozen=True,frozen_sha256='f'*64,
                               json_state='Verified',artifact_basename='synthetic'),
             four_levels=dict(status='UNAVAILABLE'),market_movers={k:[] for k in LISTS})
    rec=dict(latest_session_date=DAY,latest_run_mode=run["mode"],generated_at_ist=T.isoformat())
    return doc,rec


class Handoff(unittest.TestCase):
    def setUp(self):
        self.doc,self.rec=sample()
        self.trace=N(price_basis={})
        self.tmp=TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.path=self.root/'sop_v3_latest_session_digest.json'
        self.recall=self.root/'sop_v3_recall_summary.json'

    def send(self):
        publish(self.path,self.recall,self.doc,self.rec,self.trace,T,_atomic_write_json)

    def read(self,**overrides):
        fields=dict(session=DAY,mode="EVENING_DISCOVERY",as_of=T,expected_run="SYNTH",
                    expected_hash=fingerprint(self.doc))
        return read_pair(self.root,**dict(fields,**overrides))

    def test_positive_and_stale(self):
        self.send()
        self.assertEqual(self.read(),self.doc)
        for kw in [dict(expected_hash='d'*64),dict(expected_run='previous'),
                   dict(session='2026-12-23'),dict(mode='MORNING_SCAN'),
                   dict(as_of=T+timedelta(days=1)),dict(as_of=T-timedelta(seconds=1))]:
            with self.subTest(kw=kw),self.assertRaises(ValueError):
                self.read(**kw)

    def test_bad_receipt_even_when_caller_has_correct_external_pin(self):
        self.send()
        p=self.root/"sop_v3_publication_receipt.json"
        proof=json.loads(p.read_bytes())
        _atomic_write_json(p,dict(proof,revision_sha256="a"*64))
        with self.assertRaises(ValueError):
            self.read()

    def test_torn_pair(self):
        self.send()
        _atomic_write_json(self.recall,dict(self.rec,changed=True))
        with self.assertRaises(ValueError):
            self.read()

    def test_invalid_selection(self):
        self.doc['triage_summary']['headline_decisions']=[dict(access_status=dict(label='Unknown'))]
        self.assertIn("UNVERIFIED_SELECTION",checks(self.doc))

    def test_legacy(self):
        with self.assertRaises(ValueError):
            read_for_research(self.doc,self.rec,run_id="SYNTH",session=DAY,target=DAY,
                              mode="EVENING_DISCOVERY",as_of=T,frozen_sha256='f'*64,revision_sha256='x')

    def test_changed_report(self):
        self.send()
        _atomic_write_json(self.path,dict(self.doc,changed=True))
        with self.assertRaises(ValueError):
            self.read()

    def test_missing_or_duplicate_route(self):
        self.doc['routes_coverage'][8]['route_id']=1
        self.assertIn("INVALID_ROUTE_SET",checks(self.doc))

    def test_unsupported_completion(self):
        self.doc["run_metadata"]["completeness"]="COMPLETE"
        self.assertIn("UNSUPPORTED_COMPLETION",checks(self.doc))

    def test_unsupported_source(self):
        self.doc['routes_coverage'][0]['status']='Done'
        self.assertIn("UNSUPPORTED_ROUTE",checks(self.doc))

    def test_unbalanced(self):
        self.doc['triage_summary']['accounting']['pending_items']=1
        self.assertIn("UNBALANCED_QUEUE",checks(self.doc))

    def test_mover_with_raw_pre_bonus_close(self):
        key=('NSE','SAMPLE','EQ',DAY)
        self.trace.price_basis[key]=N(isin=NEW,signal_session=DAY,close=99.,volume=120,
                                      previous_close=100.,prior_sessions=1,adjustment_verified=True)
        row=dict(symbol='SAMPLE',exchange='NSE',series='EQ',isin=NEW,volume=120,
                 price_session_date=DAY,close=99.,prev_close=300.,return_pct=-67.,return_pct_unrounded=-67.)
        self.doc['market_movers'][LISTS[1]]=[row]
        self.assertIn("MOVER_BASIS_MISMATCH",seal(self.doc,self.rec,self.trace,T)["holds"])
        row.update(prev_close=100.,return_pct=-1.,return_pct_unrounded=-1.)
        self.send()
        self.assertEqual(self.read()["market_movers"][LISTS[1]][0]["return_pct"],-1.)

    def test_no_silent_holiday_fallback(self):
        self.doc["run_metadata"]["is_trading_day"]=False
        self.doc["market_movers"][LISTS[0]]=[{}]
        self.assertIn("UNCHECKED_CLOSED_MARKET",checks(self.doc))


class Classifications(unittest.TestCase):
    def setUp(self):
        self.data={}
        self.files=[]
        self.client=Mock()
        self.client.list_files.return_value=self.files
        self.client.download_bytes.side_effect=self.data.__getitem__
        self.stage=N(session_date=DAY)

    def add(self,when,label):
        row=dict(basic_code='IN010203004',macro_code='IN01',sector_code='IN0102',
                 industry_code='IN010203',macro_economic_sector='Industry',
                 sector=label,industry='Sample',basic_industry='Example',source='https://www.nseindia.com/',
                 evidence_sha256='d'*64,nse=['SAMPLE'],bse='500001',recorded=when.isoformat())
        raw=json.dumps(dict(schema="TITAN_FOUR_LEVELS_1",source_sha256='a'*64,
                            by_isin={NEW:row})).encode()
        self.data[label]=gzip.compress(raw)
        self.files.append(dict(name=PREFIX+sha256(raw).hexdigest()+'.json.gz',id=label,modifiedTime=when.isoformat()))

    def test_asof_version(self):
        self.add(T,'latest')
        self.add(T-timedelta(days=1),'older')
        self.add(T+timedelta(days=1),'future')
        result=load(self.client,self.stage,T)
        self.assertEqual(result["by_isin"][NEW]["sector"],'latest')
        self.assertEqual(result['status'],'HISTORICAL_ONLY')

    def test_tie(self):
        self.add(T,'one')
        self.add(T,'two')
        self.assertEqual(load(self.client,self.stage,T)['status'],'REJECTED')

    def test_checksum_failure_never_falls_back(self):
        self.add(T,'new')
        self.add(T-timedelta(days=1),'older')
        self.data['new']=self.data['older']
        self.assertEqual(load(self.client,self.stage,T)['status'],'REJECTED')

    def test_predecessor_is_historical_only_and_dated(self):
        from titan.pipeline.four_levels import context
        self.add(T-timedelta(days=2),'industry')
        ref=load(self.client,self.stage,T)
        ref["by_isin"][OLD]=ref["by_isin"].pop(NEW)
        key=("NSE","SAMPLE","EQ",NEW)
        proof=dict(prior_isin=OLD,current_isin=NEW,bse="500001",
                   prior_date="2026-12-23",ex_date=DAY)
        stage=N(four_levels=ref,nse_equity_rows=[],bse_equity_rows=[],split_predecessors={key:proof})
        doc={"momentum_scan":{"signal_session":DAY}}
        ctx=context(stage,doc)
        self.assertTrue(ctx["predecessors"]["/".join(key)]["historical_only"])
        self.assertNotIn(NEW,ctx["by_isin"])
        self.assertFalse(ctx["access_clearance"])
        for override in (dict(bse="500999"), dict(prior_date="2026-12-20"),
                         dict(ex_date="2026-12-29"),dict(current_isin=OLD)):
            with self.subTest(override=override),patch.dict(proof,override):
                self.assertFalse(context(stage,doc)["predecessors"])
