"""Synthetic operational controls. No access or forecast claims."""
from unittest import TestCase
from copy import deepcopy
from titan.pipeline import assessment_workflow as a, research_handoff as h
from titan.pipeline.review_worklist import worklist
from titan.pipeline.window_evidence import seal

DAY='2024-03-14'
PREV='2024-03-13'
KEY='BSE/500000/A/IN0000000001'


def sample(slot):
    sec=dict(exchange='BSE',ticker='500000',series='A',isin='IN0000000001')
    item=dict(source='BSE official EOD BhavCopy',event_id='s',pending_id='p',source_record_id='s',
              decision_id='d',security=sec,exact_unanswered_question='Does the move persist?',
              why_it_matters='Unconfirmed continuation',next_checkpoint='Next eligible session')
    obs=dict(signal_id='s',triggers=['breakout_20d'],evidence=dict(sec,
             signal_session=DAY,history_end=PREV,prior_sessions=20,adjustment_verified=True,
             close=110,previous_close=100,rvol20_status='Available',volume=400,rvol20=2,
             prior_high_20d=105,breakout_20d=True))
    measurements={KEY:{'1':dict(close=110,prior_close=100,prior_session=PREV,change_pct=10)}}
    rows={KEY:dict(rvol20=2,range20=[90,105])}
    f='a'*64
    checks=dict(session=DAY,fingerprint=f,components=rows,measurements=measurements,
                status='Measured',components_sha256=seal(DAY,f,rows))
    validation=dict(signal_session=DAY,status='Partial',held={},route_checks=checks,previous_session=PREV)
    return dict(run_metadata=dict(is_trading_day=True),market_context=dict(indices_snapshot={}),
                triage_summary=dict(pending_items=[item]),momentum_scan=dict(validation=validation,
                signal_session=DAY,observed_at=slot['observed'],observations=[obs]))


def packet(doc,slot):
    gaps=[]
    part=h.summary(doc,slot,DAY,gaps)
    return dict(slot=slot,research_handoff=part,price_session=DAY,queue=dict(active=doc['triage_summary']['pending_items']),
                signals=doc['momentum_scan']['observations'],gaps=gaps,
                observations=dict(status='VERIFIED_EXPORT',positions_unobserved=[]))


class MissingBenchmark(TestCase):
    def setUp(self):
        self.slot=dict(run='r',mode='MORNING_SCAN',observed='2024-03-15T07:50:00+05:30')
        self.doc=sample(self.slot)

    def test_both_sessions_no_credit(self):
        for mode,t in [('MORNING_SCAN',self.slot['observed']),('EVENING_DISCOVERY',DAY+'T20:45:00+05:30')]:
            slot=dict(self.slot,mode=mode,observed=t)
            d=sample(slot)
            before=deepcopy(d)
            rows=a.technical_queue(d)
            self.assertEqual(before,d)
            self.assertEqual(rows['counts'],{'Pending':1})
            row,=rows['rows']
            self.assertEqual(row['access'],'Unknown')
            self.assertEqual(row['price_only']['close'],110)
            self.assertIsNone(row['price_only']['relative_return_pp'])
            self.assertIsNone(row['price_only']['benchmark'])
            self.assertNotIn('direction',row)
            d['technical_assessments']=rows
            p=packet(d,slot)
            h.validate(p)
            self.assertIn(a.BENCHMARK_GAP,p['gaps'])
            inv=worklist(p)
            self.assertEqual(inv['price_only_pending'],1)
            self.assertEqual(inv['counts'],{'Pending':1})
            self.assertFalse(inv['original_questions_closed'])
            self.assertFalse(inv['trade_clearance'])
            self.assertFalse(inv['forecast_credit'])
            entry=inv['rows'][0]['current'][0]
            self.assertEqual(entry['price_only'],row['price_only'])
            self.assertEqual(entry['question'],before['triage_summary']['pending_items'][0]['exact_unanswered_question'])

    def test_valid_index_preserves_assessment(self):
        self.doc['market_context']['indices_snapshot']['NIFTY 50']=dict(price_session_date=DAY,change_pct=0.5)
        row,=a.technical_queue(self.doc)['rows']
        self.assertEqual(row['status'],'Assessed')
        self.assertNotIn('price_only',row)
        self.assertAlmostEqual(row['evidence']['vs_nifty50_pp'],9.5)

    def test_stale_invalid_or_ambiguous_context(self):
        for x in [None,{},dict(price_session_date=PREV,change_pct=0), dict(price_session_date=DAY,change_pct=float('nan'))]:
            self.doc['market_context']['indices_snapshot']['NIFTY 50']=x
            self.no_evidence(self.doc)

    def no_evidence(self,d):
        row,=a.technical_queue(d)['rows']
        self.assertEqual(row['status'],'Pending')
        self.assertNotIn('price_only',row)

    def test_unverified_market_components(self):
        for remap in ('held','stale','earlier','range','price','mismatch','corrupt','ambiguous','seal'):
            with self.subTest(remap=remap):
                d=deepcopy(self.doc)
                m=d['momentum_scan'];v=m['validation'];r=v['route_checks']
                e=m['observations'][0]['evidence']
                if remap=='held':v['held'][KEY]=['Uncertain']
                if remap=='stale':e['signal_session']=PREV
                if remap=='earlier':v['previous_session']=DAY
                if remap=='range':e['prior_high_20d']=104
                if remap=='price':r['measurements'][KEY]['1']['close']=99
                if remap=='mismatch':e['isin']='IN0000000002'
                if remap=='corrupt':e['adjustment_verified']=False
                if remap=='ambiguous':m['observations']*=2
                if remap=='seal':r['components_sha256']='b'*64
                self.no_evidence(d)

    def test_old_record_keeps_original(self):
        rows=a.technical_queue(self.doc)
        r=rows['rows'][0]
        del r['price_only']
        r['issue']="'NIFTY 50'"
        self.doc['technical_assessments']=rows
        before=deepcopy(self.doc)
        p=packet(self.doc,self.slot)
        h.validate(p)
        self.assertEqual(before,self.doc)
        self.assertEqual(worklist(p)['price_only_pending'],1)
        r['issue']='Conflicting signals'
        p=packet(self.doc,self.slot)
        self.assertNotIn('price_only_pending',worklist(p))

    def test_reader_recomputes_fact_binding(self):
        self.doc['technical_assessments']=a.technical_queue(self.doc)
        p=packet(self.doc,self.slot)
        for field,value in [('close',112),('benchmark',0),('relative_return_pp',10),('trade_clearance',True),('observed',DAY)]:
            with self.subTest(field=field):
                bad=deepcopy(p)
                bad['research_handoff']['technical'][0]['price_only'][field]=value
                with self.assertRaises(ValueError):h.validate(bad)
        for flags in [dict(status='Assessed'),dict(access='Clear'),dict(direction='Up')]:
            bad=deepcopy(p)
            bad['research_handoff']['technical'][0].update(flags)
            with self.assertRaises((ValueError,KeyError)):h.validate(bad)
        p['signals']=[]
        with self.assertRaises(ValueError):h.validate(p)

    def test_closures_cannot_claim_fresh_fact(self):
        self.doc['technical_assessments']=a.technical_queue(self.doc)
        self.doc['run_metadata']['is_trading_day']=False
        with self.assertRaises(ValueError):packet(self.doc,self.slot)
