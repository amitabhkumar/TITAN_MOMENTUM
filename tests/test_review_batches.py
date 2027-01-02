"""Local synthetic tests for progress separate from worker or forecast credit."""
from hashlib import sha256
from unittest import TestCase
from titan.pipeline.review_batches import (BSE, build, ordinary_queue, bind_document, page, reconcile)
from titan.pipeline.review_contract import digest
from titan.pipeline.review_worklist import worklist

PDF = b'%PDF-test'
PIN = sha256(PDF).hexdigest()
URL = 'https://www.bseindia.com/xml-data/corpfiling/AttachLive/a.pdf'


def fixture(n=1):
    active=[dict(pending_id=str(i),event_id='E'+str(i),decision_id='D'+str(i),source=BSE,
                 source_record_id='S'+str(i),attachment='a.pdf',security=dict(issuer_name='TEST',isin='ISIN'),
                 next_checkpoint='Read original',event_summary='QIP closing date',
                 research_priority='Priority',why_it_matters='Dilution',
                 exact_unanswered_question='What is the denominator?') for i in range(n)]
    return dict(slot={'run':'test'},queue={'active':active},
                observations=dict(status='VERIFIED_EXPORT',positions_unobserved=[]),
                research_handoff=dict(technical=[],ownership=[],parents=[],missing_parents=[]))


def tasks(n=1):
    body=fixture(n)
    return build(body,worklist(body))


def note(item):
    return dict(task_id=item['task_id'],run='test',item_sha256=digest(item),
                status='Pending',forecast_credit=False,trade_clearance=False,
                basis='Title omits the old equity base.',unanswered='Which shares were outstanding at allotment?',
                why='The share count determines dilution.',next_check='Check the pre-issue capital table.')


def read(item,**kw):
    args=dict(pdf=PDF,expected_pdf_hash=PIN,page_text=['50 million shares'],
              facts=[dict(page=1,passage='50 million')],source_id='S0',event_id='E0',decision_id='D0',
              attachment='a.pdf',url=URL)
    return bind_document(item,**dict(args,**kw))


class ReviewTests(TestCase):
    def test_no_filter(self):
        q=tasks(61)
        allids=[]
        cursor=0
        while cursor is not None:
            p=page(q,cursor)
            allids.extend(x['task_id'] for x in p['items'])
            cursor=p['next_offset']
        self.assertEqual(len(set(allids)),61)
        self.assertEqual(q['priority'],61)

    def test_ordinary_and_gaps(self):
        b=fixture()
        q=ordinary_queue(b['queue']['active'],dict(b['research_handoff'],missing_parents=['morning']),b['slot'])
        self.assertIsNone(q['priority_new'])
        self.assertIsNone(reconcile(q,[],[])['new_priority'])

    def test_empty_denominator(self):
        self.assertIsNone(reconcile(tasks(0),[],[])['current']['completion_rate'])

    def test_specific_pending(self):
        q=tasks(2)
        a=note(q['items'][0])
        out=reconcile(q,[a['task_id']],[a])
        self.assertEqual(out['current_priority'],dict(total=2,assessed=0,specific_pending=1,
                                                     unreviewed=1,completion_rate=0))
        self.assertFalse(out['forecast_credit'] or out['production_accepted'])

    def test_bad_batch(self):
        q=tasks()
        a=note(q['items'][0])
        for e in ([],[a,a],[dict(a,unanswered='Read document')],[dict(a,run='wrong')],
                  [dict(a,item_sha256='wrong')],[dict(a,forecast_credit=True)],[dict(a,why='pending')]):
            with self.assertRaises(ValueError):
                reconcile(q,[a['task_id']],e)

    def test_bound_quote(self):
        x=tasks()['items'][0]
        self.assertEqual(read(x)['evidence']['quotes'][0]['passage'],'50 million')
        for kw in (dict(decision_id='d'),dict(source_id='s'),dict(event_id='e'),dict(pdf=PDF+b'x'),
                   dict(attachment='other.pdf'),dict(url=URL+'x'),dict(facts=[dict(page=2,passage='50')]),
                   dict(facts=[dict(page=1,passage='90 million')])):
            with self.assertRaises(ValueError):read(x,**kw)

    def test_assessment_requires_evidence(self):
        q=tasks()
        x=q['items'][0]
        a=dict(note(x),status='Assessed',facts='50 million shares',timing='Before issue',
               issuer='TEST',direction='Uncertain',mechanism='New shares dilute holders',
               prior_response='Up 1%',remaining_opportunity='Depends on deployment of proceeds',
               countercase='Profits may offset dilution',invalidation='Withdrawn offer',
               confidence='Low',confidence_reason='Proceeds unclear',open_evidence='Final price',
               access='Unknown',scope='Pre-issue ownership',document_sha256=PIN,original_read=True)
        with self.assertRaises(ValueError):reconcile(q,[a['task_id']],[a])
        q['items'][0]=read(x)
        a.update(item_sha256=digest(q['items'][0]))
        self.assertEqual(reconcile(q,[a['task_id']],[a])['current']['assessed'],1)
        for bad in (dict(countercase=' '),dict(mechanism='pending'),dict(original_read=False),
                    dict(issuer='OTHER'),dict(document_sha256='x')):
            with self.assertRaises(ValueError):reconcile(q,[a['task_id']],[dict(a,**bad)])

    def test_followup_and_sibling_isolation(self):
        b=fixture()
        a=b['queue']['active'][0]
        b['research_handoff']['parents']=[dict(run='older',rows=[
            dict(a,decision_id='old',exact_unanswered_question='Who owns the shares?')])]
        worker=dict(event_id='E0',decision_id='D0',notice='S0',pending_id='0',isin='ISIN',
                    status='Assessed',next_check='Check the final share count at closing.')
        b['filing_subset']=dict(completed=[dict(result=worker)])
        it=worklist(b)['rows'][0]
        self.assertEqual(it['current'][0]['next_check'],worker['next_check'])
        self.assertEqual(it['current'][0]['original_checkpoint'],'Read original')
        self.assertEqual(it['earlier'][0]['next_check'],'Read original')
        self.assertEqual(len(it['open_versions']),2)
        worker['event_id']='unrelated'
        with self.assertRaises(ValueError):worklist(b)

    def test_quotation_shapes_and_no_inferred_excerpt(self):
        from titan.pipeline.review_batches import _quotes, evidence_gaps
        fact = dict(page=1, passage='This is a test passage')
        record = dict(document_sha256=PIN, source_url=URL)
        self.assertEqual(_quotes(dict(record, facts=fact)), _quotes(dict(record, facts=[fact])))
        self.assertEqual(len(_quotes(dict(record, facts=fact))), 1)
        for unquoted in ['a summary', {'amount':1}, None]:
            self.assertFalse(_quotes(dict(record, facts=unquoted)))
        q=tasks()
        gap, = evidence_gaps(q)['items']
        self.assertEqual(gap['work'], 'VERIFY_ORIGINAL_AND_IDENTITY')
        self.assertIn('S0',gap['next_check'])
        self.assertEqual(gap['outstanding'],['What is the denominator?'])
        q['items'][0]=read(q['items'][0])
        self.assertEqual(evidence_gaps(q)['items'], [])
