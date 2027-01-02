"""Synthetic route evidence only. The portable reader needs no site packages."""
from pathlib import Path
import json
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from titan.pipeline.review_routes import audit_routes, route_supplements, ordinary_context
from titan.pipeline.window_evidence import seal
from titan.pipeline.reviewer_input import validate
from tools.build_review_reader import build
from test_reviewer_input import sample

DAY = '2026-01-06'
OBS = DAY+'T21:04:00+05:30'
CUTOFF = DAY+'T22:00:00+05:30'
PRIOR = DAY+'T20:40:00+05:30'
KEY = 'NSE/DEMO/EQ/IN0000000001'
KEY2 = 'BSE/000001/A/IN0000000002'


def matrix():
    return [dict(route_id=i, source='Fixture', scope='Synthetic', window=DAY,
                 status='Unavailable' if i == 7 else 'Partial') for i in range(1,10)]


def parent():
    components = {KEY: dict(rvol20=2, delivery_pct=50), KEY2: dict(rvol20=1, delivery_pct=50)}
    prices = {k: {'1':dict(prior_close=100, close=110, change_pct=10, prior_session='2026-01-05')}
              for k in components}
    audit = dict(status='Measured',fingerprint='a'*64,universe=2,session=DAY,all_keys=True,
                 checked={'1':2},measurements=prices,components=components,
                 components_sha256=seal(DAY,'a'*64,components))
    validation = dict(expected_primary=2, supplied=2, verified=2, held={}, signal_session=DAY,
                      route_checks=audit, unmatched_symbols=['unlinked'])
    return dict(routes_coverage=matrix(), calendar_gate=dict(is_trading_day=True),
                momentum_scan=dict(signal_session=DAY, observed_at=OBS, listing_count=2,
                                   validation=validation),
                watermarks=[dict(source_name='BSE_CORPORATE_ANNOUNCEMENTS',
                                 last_successful_coverage=PRIOR,attempted_at=OBS,overlap_minutes=30)])


def audit(frozen):
    return audit_routes(matrix(), frozen=frozen, observed=OBS, cutoff=CUTOFF, price_session=DAY)


def broker():
    notes = [dict(id='broker/one',isin='IN0000000001',source_sha256='b'*64,published=PRIOR)]
    primary = dict(status='CHECKED',broker_notes=notes,index_sha256='c'*64)
    admitted = dict(status='PARTIAL',original_notes=notes,complete_universe_verified=False)
    return dict(handoff=dict(observed=OBS),research_follow_up=dict(
        review=dict(history=dict(primary=primary)),market=dict(routes={'7':admitted})))


class TestReviewRoutes(unittest.TestCase):
    def test_preserve_scope_without_promoting_components(self):
        result = audit(parent())
        self.assertEqual(result['producer_routes'],matrix())
        self.assertEqual(result['market']['1']['checked'],2)
        self.assertIn('unmatched_exchange_symbols',result['market']['1']['issues'])
        self.assertEqual(result['market']['2']['checked'],0)
        self.assertEqual(result['market']['2']['rvol20']['checked'],2)
        self.assertEqual(result['market']['3']['delivery_pct']['checked'],2)
        self.assertEqual(result['market']['3']['checked'],0)
        self.assertEqual(result['market']['4']['required_window'],'52 weeks')
        self.assertFalse(any(result[k] for k in ['forecast_credit','trade_clearance','watermark_advance']))
        self.assertEqual(result['observed_extremes']['change_pct']['high']['ties'],2)
        self.assertEqual(result['observed_extremes']['rvol20']['high']['examples'],[KEY])

    def test_deny_held_keys(self):
        p = parent()
        p['momentum_scan']['validation']['held'][KEY] = 'unverified'
        r = audit(p)
        self.assertEqual(r['market']['2']['rvol20']['checked'],1)
        self.assertEqual(r['observed_extremes']['rvol20']['high']['examples'],[KEY2])
        self.assertNotIn('change_pct',r['observed_extremes'])

    def test_components_tamper_is_local(self):
        p = parent()
        p['momentum_scan']['validation']['route_checks']['components'][KEY]['rvol20'] = 900
        r = audit(p)
        self.assertNotIn('rvol20',r['observed_extremes'])
        self.assertNotIn('rvol20',r['market']['2'])
        self.assertEqual(r['market']['1']['checked'],2)

    def test_duplicate_isin_denied(self):
        p = parent()
        checks = p['momentum_scan']['validation']['route_checks']
        rows = checks['components']
        rows[KEY2[:-1]+'1'] = rows.pop(KEY2)
        checks['components_sha256'] = seal(DAY,'a'*64,rows)
        r = audit(p)
        self.assertNotIn('rvol20',r['observed_extremes'])
        self.assertIn('ambiguous_component_keys',r['market']['2']['issues'])

    def test_missing_scan_and_closed_session(self):
        for update in ({'momentum_scan':None},{'calendar_gate':dict(is_trading_day=False)}):
            a = audit(parent() | update)
            self.assertEqual(a['market'],{})
            self.assertIn('market_gap',a)
            self.assertEqual(a['bse_announcements']['last_success'], PRIOR)

    def test_raw_summary_not_original(self):
        a = audit_routes(matrix())
        self.assertEqual(a['market'],{})
        self.assertNotIn('bse_announcements',a)
        self.assertFalse(a['broker']['original_note_refs'])

    def test_reject_wrong_frozen_day_or_after_cutoff(self):
        for update in ({'signal_session':'2026-01-05'}, {'observed_at':CUTOFF}):
            p = parent()
            p['momentum_scan'].update(update)
            with self.assertRaises(ValueError):
                audit(p)

    def test_reject_wrong_matrices(self):
        for update in (matrix()[:-1],matrix()[:8]+matrix()[:1],[dict(r,status='Done') for r in matrix()]):
            with self.assertRaises(ValueError):
                audit_routes(update,frozen=parent())

    def test_gap_from_last_success(self):
        r = audit(parent())['bse_announcements']
        self.assertEqual(r['next_search_start'], DAY+'T20:10:00+05:30')
        self.assertEqual(r['uncovered_seconds'],4800)
        self.assertFalse(r['through_cutoff_verified'])

    def test_bad_source_window_never_suggests_zero(self):
        for invalid in ({'overlap_minutes':False},{'last_successful_coverage':CUTOFF},{'attempted_at':'invalid'}):
            p = parent()
            p['watermarks'][0].update(invalid)
            self.assertIsNone(audit(p)['bse_announcements']['uncovered_seconds'])
        p = parent()
        p['watermarks'] *= 2
        self.assertIsNone(audit(p)['bse_announcements']['uncovered_seconds'])

    def test_calendar_is_not_broker_research(self):
        m = matrix()
        for source in ('UNEXECUTED_OR_MISSING_SOURCE','Exchange Calendar Gate (Weekend)'):
            m[6].update(source=source)
            self.assertIn('7',audit_routes(m)['scope_gaps'])

    def test_admitted_broker_reference(self):
        a = audit_routes(matrix(),observed=OBS,supplements=route_supplements(broker()))
        self.assertEqual(len(a['broker']['original_note_refs']),1)
        self.assertFalse(a['broker']['complete_universe_verified'])
        self.assertEqual(a['producer_routes'][6]['status'],'Unavailable')

    def test_admitted_notes_do_not_require_market_data(self):
        doc = broker()
        doc['research_follow_up'].pop('market')
        sup = route_supplements(doc)
        self.assertEqual(audit_routes(matrix(), observed=OBS,supplements=sup)['broker']['status'],'Partial')
        with self.assertRaises(ValueError):
            audit_routes(matrix(), observed=OBS,supplements=dict(sup, broker_notes=[]))

    def test_malformed_original_notes(self):
        self.assertEqual(route_supplements({}),{})
        d = broker()
        d['research_follow_up']['review']['history']['primary']['broker_notes'] = []
        with self.assertRaises(ValueError):
            route_supplements(d)
        for invalid in ({'isin':'ticker'},{'published':CUTOFF},{'source_sha256':'x'},{'id':'secondary/note'}):
            test = route_supplements(broker())
            test['broker_notes'][0].update(invalid)
            with self.assertRaises(ValueError):
                audit_routes(matrix(),observed=OBS,supplements=test)

    def test_ordinary_review_bridge_all_modes(self):
        for mode in ['MORNING_SCAN','POST_MARKET_REVIEW','EVENING_DISCOVERY','WEEKLY_REVIEW']:
            with self.subTest(mode=mode), TemporaryDirectory() as tmp:
                root = Path(tmp)
                result = validate(root,**sample(root,mode))
                self.assertEqual(result['routes'],{r['route_id']:r['status'] for r in result['route_audit']['producer_routes']})
                self.assertEqual(result['route_audit']['market'],{})
                if mode == 'WEEKLY_REVIEW':
                    self.assertNotIn('research_handoff',result)
                else:
                    self.assertEqual(result['research_handoff']['accounting']['source_records'],1)
                    self.assertTrue(result['research_gaps'])

    def test_ordinary_sector_context_requires_matching_reference_day(self):
        doc = dict(routes_coverage=matrix(), handoff=dict(observed=OBS),
                   run_metadata=dict(mode='EVENING_DISCOVERY',run_id='abc',cutoff_time_ist=CUTOFF),
                   triage_summary=dict(pending_items=[]),
                   sector_evidence=dict(signal_session=DAY,status='HISTORICAL_ONLY',trade_clearance=False,
                                        forecast_credit=False,reference_sha256='a'*64,scope='Historical'))
        self.assertEqual(ordinary_context(doc,parent(),DAY)['sector_evidence'],doc['sector_evidence'])
        doc['sector_evidence']['signal_session'] = '2026-01-05'
        with self.assertRaises(ValueError):
            ordinary_context(doc,parent(),DAY)

    def test_legacy_pending_metadata_keeps_original(self):
        doc = dict(routes_coverage=matrix(),handoff=dict(observed=OBS),
                   run_metadata=dict(mode='EVENING_DISCOVERY',run_id='abc',cutoff_time_ist=CUTOFF),
                   triage_summary=dict(pending_items=[dict(pending_id='pending')]))
        context = ordinary_context(doc,parent(),DAY)
        self.assertNotIn('research_handoff',context)
        self.assertTrue(context['research_gaps'])
        self.assertEqual(context['route_audit']['producer_routes'],matrix())

    def test_reader_in_clean_python(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp)/'reader.pyz'
            build(path)
            code = """import sys,json
sys.path.insert(0,sys.argv[1])
from titan.pipeline.review_routes import audit_routes
a=audit_routes(**json.load(sys.stdin))
assert a['market']['1']['checked']==2 and len(a['broker']['original_note_refs'])==1
"""
            payload = dict(rows=matrix(),frozen=parent(),observed=OBS,cutoff=CUTOFF,price_session=DAY,
                           supplements=route_supplements(broker()))
            subprocess.run([sys.executable,'-I','-S','-c',code,str(path)], text=True,
                           input=json.dumps(payload),check=True)


if __name__=='__main__':
    unittest.main()
