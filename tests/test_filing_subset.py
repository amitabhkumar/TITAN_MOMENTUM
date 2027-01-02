"""Offline, synthetic controls. No new market collection, writes or credentials."""
from copy import deepcopy
from datetime import datetime
from hashlib import md5
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from titan.ingest import filing_archive as ar
from titan.ingest.held_filings import bundle
from titan.pipeline import filing_subset as fs
from titan.pipeline.consolidation import join
from titan.pipeline.filing_terms import terms
from titan.pipeline.review_contract import digest

DAY = '2024-12-23'
CLOCK = DAY+'T19:00:00+05:30'
PUBLIC = DAY+'T16:05:00'
START = datetime.fromisoformat(DAY+'T18:30:00+05:30')
URL = 'https://www.bseindia.com/xml-data/corpfiling/AttachLive/notice.pdf'
TITLE = 'Example Manufacturing - 123456 - Closure of Trading Window'
PAGE = ('Example Manufacturing. Scrip 123456. December 23, 2024. Notice to stock exchanges. '
        'The trading window will remain closed from December 24, 2024 until 48 hours after declaration '
        'of the financial results for the quarter ending December 31, 2024. This restriction applies to '
        'all designated persons including their immediate relatives under the insider trading policy.')


class Archive:
    root_folder_id = 'r'

    def __init__(self):
        self.files, self.raw, self.downloads = {}, {}, []

    def list_folders(self, folder):
        return {'r':[dict(name='filing_evidence', id='a')], 'a':[dict(name='bse_v1',id='b')]}[folder]

    def list_files(self, folder):
        assert folder == 'b'
        return list(self.files.values())

    def download_bytes(self, key):
        self.downloads.append(key)
        return self.raw[key]

    def add(self, name, raw, t):
        self.files[name] = dict(id=name, name=name, md5Checksum=md5(raw,usedforsecurity=False).hexdigest(),
                                sha256Checksum=ar.checksum(raw), version='1', size=len(raw),
                                description=ar.description(raw, name), createdTime=t, modifiedTime=t)
        self.raw[name] = raw


class Subset(TestCase):
    def setUp(self):
        self.q = dict(source=fs.BSE, source_record_id='new', public_time=PUBLIC,
                      security=dict(issuer_name='Example',ticker='123456',isin='INE000A00000',exchange='BSE'),
                      attachment='notice.pdf',event_summary='window',why_it_matters='Restriction timing',
                      exact_unanswered_question='Which dates?',research_priority='Priority',
                      decision_id='D',pending_id='Q',event_id='E',next_checkpoint='Review body')
        self.a = dict(news_id='new', scrip_code='123456', attachment='notice.pdf', news_dt=PUBLIC,
                      subject=TITLE, exchange_summary='window',isin='INE000A00000')
        self.doc = dict(run_metadata=dict(mode='EVENING_DISCOVERY',run_id='evening',session_date=DAY),
                        incoming_evidence=dict(bse_announcements=dict(rows=[self.a])),
                        triage_summary=dict(pending_items=[self.q]))
        self.pkt = dict(slot=dict(observed=CLOCK,cutoff=DAY+'T22:00:00+05:30',run='evening'),gaps=[],
                        queue={'active':[self.q]},observations=dict(status='VERIFIED_EXPORT',
                        rows=[dict(news_id='new',file_name='notice.pdf', evidence=dict(row_sha256=digest(self.a)))]))
        self.store = Archive()
        self.body = b'%PDF-1.6 test fixture only'
        row = dict(news='new', code='123456', url=URL, attachment='notice.pdf', subject=TITLE,
                   public=PUBLIC, collected=DAY+'T16:11:00+05:30',state='Listed')
        self.proof = dict(schema=ar.VERSION, row=row, sha256=ar.checksum(self.body), pages=1,
                          text_deferred=False,sparse_pages=[],saved_for_review_at=DAY+'T16:15:00+05:30',
                          bytes=len(self.body), forecast_credit=False, assessed=False)
        self.name = ar.request_key(row)+'.zip'
        self.store.add(self.name,bundle(self.proof,self.body,[PAGE]),DAY+'T16:16:00+05:30')

    def seed(self):
        prior = deepcopy(self.doc)
        prior['run_metadata']['run_id']='earlier'
        seed = join(prior,[],DAY+'T16:20:00+05:30',proofs={'new':dict(self.proof,page_text=[PAGE])})
        raw = ar.pack(dict(seed,source_digest_sha256=digest(prior)))
        key = 'research-20241223T162000000000-'+ar.checksum(raw)+'.json'
        self.store.add(key,raw,DAY+'T16:21:00+05:30')
        return key

    def run_check(self, **kw):
        before = deepcopy(self.doc)
        fs.enrich(self.pkt,self.doc,self.store,clock=lambda:datetime.fromisoformat(CLOCK),**kw)
        fs.validate(self.pkt)
        self.assertEqual(self.doc,before)
        return self.pkt.get('filing_subset')

    def test_verified_body(self):
        result=self.run_check()
        self.assertEqual(result['counts'], {'Routine':1})
        self.assertEqual(result['body_reads_verified'],1)
        self.assertFalse(result['forecast_credit'] or result['trade_clearance'] or result['original_questions_closed'])
        self.assertIsNone(result['completed'][0]['worker'])

    def test_exact_frozen_worker_reference_is_separate(self):
        self.doc['generated_at_ist']=CLOCK
        self.doc['supplemental_research']=join(self.doc,[],CLOCK,proofs={'new':dict(self.proof,page_text=[PAGE])})
        self.pkt['slot']['revision']=digest(self.doc)
        self.store.files.clear()
        sub=self.run_check()
        self.assertEqual(sub['original_references'][0]['status_at_export'],'Routine')
        self.assertFalse(sub['original_references'][0]['credit'])
        self.assertEqual(sub['counts'],{'Pending':1})
        self.pkt['slot']['revision']='f'*64
        self.assertEqual(self.run_check()['original_references'],[])

    def test_legacy_unbound_question(self):
        self.q.pop('decision_id')
        self.assertIsNone(self.run_check())
        self.assertTrue(self.pkt['gaps'])

    def test_earlier_same_day(self):
        key=self.seed()
        result=self.run_check()
        self.assertEqual(self.store.downloads,[key])
        self.assertEqual(result['counts'],{'Routine':1})
        self.assertEqual(result['completed'][0]['result']['carried_from'],'earlier')
        self.assertEqual(result['body_reads_verified'],0)

    def test_changed_question_cannot_reuse_prior(self):
        self.seed()
        self.q['exact_unanswered_question']='New question'
        self.store.raw[self.name]=b'unavailable'
        self.assertEqual(self.run_check()['counts'],{'Pending':1})

    def test_unknown_or_changed_proof(self):
        for field,value in [('version','2'),('description',''),('modifiedTime',CLOCK),('sha256Checksum','e'*64)]:
            with self.subTest(field=field):
                orig=self.store.files[self.name][field]
                self.store.files[self.name][field]=value
                self.assertEqual(self.run_check()['counts'],{'Pending':1})
                self.store.files[self.name][field]=orig

    def test_future_proof(self):
        t=DAY+'T20:00:00+05:30'
        self.store.files[self.name].update(modifiedTime=t,createdTime=t)
        self.assertEqual(self.run_check()['counts'],{'Pending':1})

    def test_duplicate_inventory(self):
        self.store.files['duplicate']=self.store.files[self.name]
        self.assertEqual(self.run_check()['scope'],'UNAVAILABLE')
        self.assertEqual(self.store.downloads,[])

    def test_no_archive_creation(self):
        self.store.list_folders=lambda parent: []
        self.assertEqual(self.run_check()['counts'],{'Pending':1})
        self.assertTrue(self.pkt['gaps'])

    def test_missing_or_partial_register(self):
        self.pkt['observations']['status']='PARTIAL'
        self.assertIsNone(self.run_check())
        self.assertEqual(self.store.downloads,[])

    def test_expiring_budget(self):
        self.pkt['slot']['cutoff']=CLOCK
        self.assertEqual(self.run_check()['scope'],'UNAVAILABLE')
        self.assertEqual(self.store.downloads,[])

    def test_held_document(self):
        self.store.files['hold-'+self.name[:-4]+'.json']={'name':'hold-'+self.name[:-4]+'.json'}
        self.assertEqual(self.run_check()['counts'],{'Pending':1})

    def test_tampered_disposition_rejected_after_digest_refresh(self):
        self.run_check()
        for changeto in [dict(forecast_credit=True),dict(isin='INE111A00000'),dict(source_url=URL+'?redirect=1'),
                         dict(opposing=''),dict(status='Assessed'),dict(public_time=CLOCK)]:
            with self.subTest(changeto=changeto), self.assertRaises(ValueError):
                pkt=deepcopy(self.pkt)
                sub=pkt['filing_subset']
                sub['completed'][0]['result'].update(changeto)
                sub.pop('content_sha256')
                sub['content_sha256']=digest(sub)
                fs.validate(pkt)

    def local(self, root, urls):
        folder=root/'ingest-eod'/DAY/'bse_data'/'announcements'
        folder.mkdir(parents=True,exist_ok=True)

        def write(name,obj):
            data=ar.pack(obj)
            (folder/name).write_bytes(data)
            return dict(file=name,sha256=ar.checksum(data),bytes=len(data))

        stem=DAY+'_ann_page_001'
        dom=write(stem+'_after_dom.json',dict(url='https://www.bseindia.com/corporates/ann',
                                              links=[dict(url=u) for u in urls]))
        request=write(stem+'.json',dict(Table=[dict(NEWSID='NEW',DissemDT=PUBLIC,ATTACHMENTNAME='notice.pdf',
                                                     SCRIP_CD=123456,NEWSSUB=TITLE)]))
        request.update(url='https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w?pageno=1',
                       http_status=200,after_dom=dom,retrieved_at=DAY+'T18:40:00+05:30')
        status='VALIDATED_DATED_RECORDS'
        source=dict(dataset='announcements',requested_report_date=DAY,status=status,page_http_status=200,
                    record_dates_match=True,unique_ids=True,started_at=START.isoformat(),finished_at=CLOCK,
                    source_url='https://www.bseindia.com/corporates/ann.html',
                    daily_reconciliation=[dict(status=status,date=DAY,requests=[request])])
        write('manifest.json',source)
        plan=dict(historical_replay=False,announcement_window_truncated=False)
        step=dict(manifest=dict(datasets=[source],date_plan=plan))
        (folder.parents[1]/'ingest_summary.json').write_bytes(ar.pack(dict(
            started_at_ist=START.isoformat(),finished_at_ist=CLOCK,job='ingest-eod',date_tag=DAY,
            steps=dict(bse_data=step))))
        return folder/dom['file']

    def test_current_dom_link_keeps_missing_body_pending(self):
        self.store.files.clear()
        with TemporaryDirectory() as temp:
            stage=Path(temp)
            path=self.local(stage,[URL])
            sub=self.run_check(staging=stage,started=START)
            self.assertEqual(sub['links'][0]['url'],URL)
            self.assertIs(sub['links'][0]['body_verified'],False)
            self.assertEqual(sub['counts'],{'Pending':1})
            path.write_bytes(path.read_bytes()+b' ')
            self.assertEqual(self.run_check(staging=stage,started=START)['links'],[])

    def test_no_implicit_or_ambiguous_links(self):
        self.store.files.clear()
        for urls in ([],[URL+'?other'],['https://example.invalid/notice.pdf'],
                     [URL,URL.replace('AttachLive','AttachHis')]):
            with self.subTest(urls=urls), TemporaryDirectory() as temp:
                stage=Path(temp)
                self.local(stage,urls)
                self.assertEqual(self.run_check(staging=stage,started=START)['links'],[])


class DatedBodyFindings(TestCase):
    def test_verified_date_and_stage(self):
        body=('Announcement 123456. A joint venture of the company has commenced commercial production '
              'on 22 December 2024. The installed capacity of 100 tonnes per annum was confirmed.')
        heading='Commencement of commercial production in joint venture'
        self.assertEqual(terms(dict(code='123456'),heading,[body],PUBLIC)['status'],'Assessed')
        for caution in ['trial production','subject to approval','has not commenced','proposal','cancelled']:
            self.assertIsNone(terms(dict(code='123456'),heading,[body+caution],PUBLIC))
        for date in ['24 December 2024','31 February 2024','22 December 2023']:
            self.assertIsNone(terms(dict(code='123456'),heading,[body.replace('22 December 2024',date)],PUBLIC))

    def test_unconfirmed_retirement(self):
        text='Scrip 123456. The general manager superannuated on 22 December 2024.'
        for extra in ('resignation','dismissed','proposed'):
            self.assertIsNone(terms(dict(code='123456'),'Change in management',[text+extra],PUBLIC))
        self.assertEqual(terms(dict(code='123456'),'Change in management',[text],PUBLIC)['status'],'Assessed')
