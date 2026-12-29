from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from titan.ingest import postmarket_filings as pm
from titan.pipeline import filing_publication as publication


class TestMissingOnly(TestCase):
    def setUp(self):
        self.start = datetime.fromisoformat("2025-03-18T16:02:00+05:30")
        self.day = self.start.date().isoformat()
        self.store = Mock(files={}, batch_keys=set(), isolated={}, shared_sources={},
                          recovered=SimpleNamespace(by_key={}))
        self.store.previous.return_value = [],None
        self.item = dict(code="123456",news="example",attachment="abc.pdf",state="Listed",
                         url="https://www.bseindia.com/xml-data/corpfiling/AttachLive/abc.pdf",
                         public=self.start.isoformat())
        self.key = pm.archive.request_key(self.item)

    def test_boundaries(self):
        self.assertEqual(pm.seconds(self.start, self.start), 1050)
        self.assertEqual(pm.seconds(self.start,self.start+timedelta(minutes=18)),0)
        self.assertEqual(pm.seconds(self.start,self.start+timedelta(days=1)),0)
        self.assertEqual(pm.seconds(self.start,self.start-timedelta(minutes=1)),0)

    def test_skip_every_prior_store(self):
        for attr, value in (("files",{self.key+".source.zip":{}}),
                            ("files",{"hold-"+self.key+".json":{}}),
                            ("batch_keys",{self.key}),("isolated",{self.key:1}),
                            ("recovered",SimpleNamespace(by_key={self.key:None}))):
            with self.subTest(attr=attr), patch.object(self.store,attr,value):
                tasks,_=pm.select([self.item,dict(self.item,news="other")],self.day,self.store)
                self.assertEqual(tasks,[])
        self.store.previous.return_value = [self.item],self.day
        self.assertFalse(pm.select([self.item],self.day,self.store)[0])

    def test_today_only(self):
        other=dict(self.item, news="other",public="2025-03-17T00:00:00+05:30")
        self.assertEqual(pm.select([self.item],self.day,self.store)[0],[self.item])
        self.assertFalse(pm.select([other],self.day,self.store)[0])
        with self.assertRaises(ValueError):
            pm.select([dict(self.item, url="https://example.com/x")],self.day,self.store)

    def test_once_per_url(self):
        download=Mock(return_value=b"%PDF-mock")
        with patch.object(pm.archive,"evidence",return_value=b"synthetic"):
            result=pm.acquire([self.item,dict(self.item,news="two")],download,self.store,300,clock=lambda:1)
        download.assert_called_once_with(self.item["url"])
        self.assertEqual(len(result["saved"]),2)
        self.assertFalse(result["pending"])

    def test_no_retry(self):
        items = [self.item,dict(self.item,news="two",url="second")]
        for failure in (PermissionError(),TimeoutError(),ConnectionError()):
            download=Mock(side_effect=failure)
            result=pm.acquire(items,download,self.store,300,clock=lambda:1)
            self.assertEqual(len(result["pending"]),2)
            download.assert_called_once()
        self.store.put.assert_not_called()

    def test_budget_before_request(self):
        download=Mock()
        result=pm.acquire([self.item],download,self.store,25,clock=lambda:1)
        self.assertEqual(result["stopped"],"Budget")
        download.assert_not_called()

    def test_no_write_twice(self):
        self.store.put.side_effect=ConnectionError()
        with patch.object(pm.archive,"evidence",return_value=b"mock"), self.assertRaises(ConnectionError):
            pm.acquire([self.item],lambda u:b"%PDF-mock",self.store,300,clock=lambda:1)
        self.store.put.assert_called_once()

    def test_prior_parent_still_required(self):
        sync=Mock()
        sync.publish_daily.side_effect = ValueError("unverified morning continuity")
        with patch.object(pm,"scheduled") as run, patch("titan.pipeline.withheld_review.preserve") as keep:
            with self.assertRaisesRegex(ValueError,"continuity"):
                publication.release(sync,"run-postmarket",Path("staging"),self.day,self.start,True,True,True)
            run.assert_called_once()
            keep.assert_called_once()
        sync.publish_daily.assert_called_once()

    def test_hold_on_worker_failure(self):
        sync=Mock()
        with patch.object(pm,"scheduled",side_effect=ValueError()) as run, \
                patch("titan.pipeline.withheld_review.preserve") as keep, self.assertRaises(ValueError):
            publication.release(sync,"run-postmarket",Path("staging"),self.day,self.start,True,True,True)
        run.assert_called_once()
        keep.assert_called_once()
        sync.publish_daily.assert_not_called()

    def test_manual_and_closed_skip(self):
        with patch.object(pm,"scheduled") as run:
            for flags in ((False, True, True),(True,True,False)):
                publication.release(Mock(),"run-postmarket",Path("staging"),self.day,self.start,*flags)
            run.assert_not_called()

    def test_no_double_child(self):
        with TemporaryDirectory() as tmp:
            root=Path(tmp)/"staging"
            manifest=root/"ingest-postmarket"/self.day/pm.ROOT/"announcements"/"manifest.json"
            manifest.parent.mkdir(parents=True)
            manifest.write_text("{}")
            (root.parent/"processed").mkdir()
            with patch.object(pm,"seconds",return_value=200), patch.object(pm.subprocess,"run") as launch:
                launch.return_value.returncode=0
                pm.scheduled(root,self.day,self.start)
                with self.assertRaises(FileExistsError):
                    pm.scheduled(root,self.day,self.start)
                launch.assert_called_once()

    def test_response_audit_and_denial(self):
        browser = Mock(page=None)
        browser.open.side_effect = lambda: setattr(browser,"page",Mock())
        reader = pm.VisibleDownload(browser)
        def reply(url):
            reader.observe(SimpleNamespace(url=url,status=403))
            raise TimeoutError()
        browser.download.side_effect = reply
        result = pm.acquire([self.item],reader,self.store,300,clock=lambda:1)
        self.assertEqual(result["stopped"],"PermissionError")
        self.assertEqual(result["attempts"][0]["observed_http"][0][:2],[403,True])
        browser.download.assert_called_once()
        self.store.put.assert_not_called()

    def test_response_must_match(self):
        for status, exact in ((200,True),(200,False),(404,True)):
            browser=Mock(page=None)
            browser.open.side_effect=lambda:setattr(browser,"page",Mock())
            reader=pm.VisibleDownload(browser)
            def response(url):
                reader.observe(SimpleNamespace(url=url if exact else "other", status=status))
                return b"%PDF-synthetic"
            browser.download.side_effect=response
            with patch.object(pm.archive,"evidence",return_value=b"synthetic"):
                result=pm.acquire([self.item],reader,self.store,300,clock=lambda:1)
            self.assertEqual(bool(result["saved"]), status==200 and exact)

    def test_full_capture_and_changed_dom(self):
        from titan.pipeline.filing_publication import DIGEST
        pack=pm.archive.pack
        with TemporaryDirectory() as tmp:
            run=Path(tmp)/"staging"/"ingest-postmarket"/self.day
            folder=run/pm.ROOT/"announcements"
            folder.mkdir(parents=True)
            processed=Path(tmp)/"processed"
            processed.mkdir()
            time=self.start.isoformat()
            fields=dict(NEWSID="example",SCRIP_CD="123456",DissemDT=self.day+"T12:00:00",
                        NEWS_DT=self.day+"T12:00:00",ATTACHMENTNAME="abc.pdf",NEWSSUB="Notice")
            raw=pack({"Table":[fields]})
            dom=pack({"links":[{"url":self.item["url"]}]})
            name=self.day+"_ann_page_001"
            (folder/(name+".json")).write_bytes(raw)
            link=folder/(name+"_after_dom.json")
            link.write_bytes(dom)
            req=dict(file=name+".json",http_status=200,retrieved_at=time,sha256=pm.archive.checksum(raw),
                     url="https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w",
                     after_dom=dict(file=link.name,bytes=len(dom),sha256=pm.archive.checksum(dom)))
            manifest=dict(dataset="announcements",requested_report_date=self.day,started_at=time,finished_at=time,
                          unique_ids=True,record_dates_match=True,expected_rows=1,captured_unique_rows=1,
                          status="VALIDATED_DATED_RECORDS",source_url="https://www.bseindia.com/corporates/ann.html",
                          page_http_status=200,daily_reconciliation=[dict(date=self.day,requests=[req],
                          status="VALIDATED_DATED_RECORDS")])
            (folder/"manifest.json").write_bytes(pack(manifest))
            config=dict(date_plan=dict(historical_replay=False,announcement_window_truncated=False),
                        datasets=[manifest],status="COMPLETE")
            summary=dict(job="ingest-postmarket",date_tag=self.day,started_at_ist=time,finished_at_ist=time,
                         is_trading_day=True,status="PRELIMINARY",
                         steps={pm.ROOT:dict(ok=True,status="COMPLETE",manifest=config)})
            (run/"ingest_summary.json").write_bytes(pack(summary))
            acq=dict(status="VERIFIED_EXPORT",source_rows=1,public_by_cutoff=1,excluded_unknown_time=0,
                     excluded_after_cutoff=0)
            row=dict(news_id="example",scrip_code="123456",attachment="abc.pdf")
            ann=dict(acquisition=acq,total_raw=1,total_unique=1,rows=[row])
            run_info=dict(is_trading_day=True,mode="POST_MARKET_REVIEW",session_date=self.day,completion_time_ist=time)
            doc=dict(sop_version="V3.0_Rev1",run_metadata=run_info,generated_at_ist=time,
                     incoming_evidence=dict(bse_announcements=ann))
            (processed/DIGEST).write_bytes(pack(doc))
            rows,digest=pm.capture(folder,self.day,self.start,self.start)
            self.assertEqual((rows[0]["url"],digest),(self.item["url"],pm.archive.checksum(pack(doc))))
            link.write_bytes(dom+b" ")
            with self.assertRaises(ValueError):
                pm.capture(folder,self.day,self.start,self.start)
