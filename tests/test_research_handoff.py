"""Do not erase research that remains open in a separate freeze."""
from copy import deepcopy
from unittest import TestCase
from titan.pipeline import research_handoff as rh
from titan.pipeline.review_worklist import worklist
from titan.pipeline.preliminary import sha, encode
from titan.pipeline.held_status import _metrics

DAY = '2027-01-04'
SLOT = dict(session=DAY, mode='EVENING_DISCOVERY', run='e', observed=DAY+'T21:00:00+05:30')


def row(source_id='id1', question='What is the effective date?', ident='1'):
    return dict(pending_id=ident, decision_id='d'+ident, event_id='evt'+ident, source='BSE_ANNOUNCEMENTS',
                source_record_id=source_id, exact_unanswered_question=question, why_it_matters='Timing',
                next_checkpoint='Read original', security={'isin':'test'})


class Storage:
    root_folder_id = 'root'

    def __init__(self):
        self.data = {}
        self.count = 0

    def add(self, mode, run, rows):
        name = f'TITAN_V3.0_{DAY}_{mode}_{run}'
        data = encode(dict(mode=mode, run_id=run, pending_items=rows, accounting=dict(pending_items=len(rows)),
                           calendar_gate=dict(session_date=DAY), sop_version='V3.0_Rev1',
                           freeze_record=dict(artifact_basename=name)))
        self.data[name+'.json'] = data
        self.data[name+'.freeze_receipt.json'] = encode(dict(
            artifact_basename=name, json_file_id=name+'.json', json_sha256=sha(data), json_state='Verified',
            durably_frozen=True, issued_at_ist=DAY+'T16:20:00+05:30', verified_at_ist=DAY+'T16:21:00+05:30'))

    def list_folders(self, key):
        return [dict(name='frozen', id='f')]

    def list_files(self, key):
        self.count += 1
        return [dict(name=k,id=k,modifiedTime=DAY+'T16:22:00+05:30',sha256Checksum=sha(v))
                for k,v in self.data.items()]

    def download_bytes(self, key):
        return self.data[key]


def packet(rows, **options):
    gaps = []
    doc = dict(triage_summary=dict(pending_items=rows), **options)
    p = rh.summary(doc, SLOT, DAY, gaps)
    return dict(slot=SLOT, gaps=gaps, research_handoff=p, price_session=DAY, queue=dict(active=rows),
                observations=dict(status='VERIFIED_EXPORT',positions_unobserved=[]))


class Research(TestCase):
    def setUp(self):
        self.p = packet([row()])
        self.disk = Storage()
        self.disk.add('MORNING_SCAN', 'm', [row('morning')])
        self.disk.add('POST_MARKET_REVIEW', 'p', [row(question='What consideration is due?')])

    def test_preserve_cross_mode_id_collision_and_variants(self):
        rh.attach_parents(self.p, self.disk)
        rh.validate(self.p)
        inventory = worklist(self.p)
        self.assertEqual(inventory['current_sources'], 1)
        self.assertEqual(inventory['earlier_only'], 1)
        self.assertEqual(inventory['total_question_versions'], 3)
        self.assertFalse(inventory['original_questions_closed'])
        self.assertFalse(self.p['research_handoff']['continuity_credit'])

    def test_ambiguous_earlier_source_keeps_current_only_for_that_mode(self):
        self.disk.add('MORNING_SCAN', 'other', [row('duplicate')])
        rh.attach_parents(self.p, self.disk)
        rh.validate(self.p)
        self.assertEqual(worklist(self.p)['unresolved_parents'], ['MORNING_SCAN'])
        self.assertEqual(worklist(self.p)['counts'], {'Pending':1})

    def test_change_after_snapshot_is_disclosed(self):
        before = self.disk.list_files
        def changed(folder):
            rows = before(folder)
            return rows if self.disk.count == 1 else rows[1:]
        self.disk.list_files = changed
        rh.attach_parents(self.p, self.disk)
        self.assertEqual(self.p['research_handoff']['parents'], [])
        self.assertIn('unavailable',self.p['gaps'][-1])

    def test_frozen_pair_mismatch_has_no_credit(self):
        self.disk.data[next(iter(self.disk.data))] += b' '
        rh.attach_parents(self.p, self.disk)
        self.assertIn('MORNING_SCAN', worklist(self.p)['unresolved_parents'])

    def test_tampered_text_is_rejected(self):
        rh.attach_parents(self.p, self.disk)
        self.p['research_handoff']['parents'][0]['rows'][0]['why_it_matters'] = 'changed'
        with self.assertRaises(ValueError):
            rh.validate(self.p)

    def test_prevent_claim_upgrade(self):
        for field in ('trade_clearance','forecast_credit','original_questions_closed','continuity_credit'):
            bad=deepcopy(self.p)
            bad['research_handoff'][field]=True
            with self.assertRaises(ValueError):
                rh.validate(bad)

    def test_orphan_sector_data_and_false_sector_label(self):
        self.p['sector_evidence']=dict(status='Current',trade_clearance=False,forecast_credit=False)
        with self.assertRaises(ValueError):rh.validate(self.p)
        del self.p['research_handoff']
        with self.assertRaises(ValueError):rh.validate(self.p)

    def test_partial_register_intersection(self):
        rh.attach_parents(self.p,self.disk)
        self.p['observations']=dict(status='PARTIAL',positions_unobserved=[8],earlier_only=[],
            rows=[dict(news_id='morning',question='Question',why='Material term',next_check='Read body')])
        inv=worklist(self.p)
        self.assertEqual((inv['total_sources'],inv['current_sources'],inv['earlier_only']), (2,2,0))
        self.assertEqual(inv['unknown_positions'],[8])

    def test_old_pending_no_invented_assessment(self):
        r=row()
        x=dict(decision_id=r['decision_id'], security=r['security'],status='Pending',
               issue='Missing benchmark',event_id=r['event_id'])
        report=dict(counts=dict(Pending=1),rows=[x],trade_clearance=False,forecast_credit=False)
        p=packet([r],technical_assessments=report)
        rh.validate(p)
        self.assertNotIn('trade_clearance',x)
        self.assertEqual(worklist(p)['counts'],{'Pending':1})
        x['trade_clearance']=True
        with self.assertRaises(ValueError):packet([r],technical_assessments=report)

    def test_unsupported_technical_assessment(self):
        r=row()
        x=dict(decision_id=r['decision_id'], security=r['security'],status='Assessed',event_id=r['event_id'],
               trade_clearance=False,forecast_credit=False,evidence=dict(session=DAY,observed=SLOT['observed']),
               facts='observed',mechanism='flow',opposing='',next_check='Tomorrow')
        with self.assertRaises(ValueError):
            packet([r],technical_assessments=dict(rows=[x],counts=dict(Assessed=1),
                                                  forecast_credit=False,trade_clearance=False))

    def test_zero_metric_guard_and_matched_status(self):
        counts=dict(ma50=0,rvol20=0)
        d=dict(momentum_scan=dict(listing_count=0,observations=[],signal_session=DAY,
            validation=dict(signal_session=DAY,status='Unavailable',verified=0,provisional=0,held=[],supplied=0,
                            notices=[],matched_counts=counts),gaps=[],metric_counts=counts,
            provisional_metric_counts=counts.copy()),run_metadata=dict(price_session=dict(gaps=[])))
        self.assertEqual(_metrics(d,DAY)['ma50']['availability'],'N/A')
        counts['ma50']=1
        with self.assertRaises(ValueError):_metrics(d,DAY)
        d['momentum_scan']['validation'].update(status='Matched',verified=1,supplied=1)
        d['momentum_scan']['listing_count']=1
        self.assertEqual(_metrics(d,DAY)['ma50']['availability'],'PARTIAL')
