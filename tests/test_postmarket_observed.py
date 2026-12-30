"""Synthetic moving traversal with verified links. All external IO is replaced."""
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from titan.ingest import postmarket_filings as pm
from titan.pipeline.review_contract import parse

DAY = "2025-09-23"
START = datetime.fromisoformat(DAY + "T16:02:00+05:30")
NOW = START + timedelta(minutes=6)
HOST = "https://www.bseindia.com"
UI = HOST + "/corporates/ann.html"
URL = HOST + "/xml-data/corpfiling/AttachLive/observed.pdf"


class ObservedCapture(TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "staging"
        self.directory = self.root / "ingest-postmarket" / DAY
        self.folder = self.directory / pm.ROOT / "announcements"
        self.folder.mkdir(parents=True)
        (self.root.parent/"processed").mkdir()
        common = dict(execution_calendar_date=DAY, requested_report_date=DAY, date_policy="sample",
                      started_at=START.isoformat(), finished_at=NOW.isoformat(),
                      page_http_status=200, access_errors=[], responses=[])
        self.requests = []
        self.ann = dict(common, dataset="announcements", coverage="UNVERIFIED", status="FAILED",
                        requested_from_date=DAY, error="ValueError: Unobserved announcement position",
                        response_clock="RESPONSE_AND_BODY_V1", source_url=UI, exports=[],
                        daily_reconciliation=[dict(date=DAY, expected_rows=52, requests=self.requests)])
        self.quote = dict(common, dataset="market_quotes", status="VALIDATED_SNAPSHOT", responses=[],
                          source_url=HOST+"/markets/Equity/EQReports/MarketWatch.aspx")
        high = dict(common, dataset="high_low", status="VALIDATED_SNAPSHOT", responses=[],
                    source_url=HOST+"/markets/equity/EQReports/HighLow?Flag=H")
        plan = dict(historical_replay=False, announcement_window_truncated=False,
                    event_date=DAY, policy="sample", announcement_from_date=DAY)
        self.top = dict(schema_version=2, requested_report_date=DAY, date_plan=plan,
                        started_at=START.isoformat(), finished_at=NOW.isoformat(), status="PARTIAL",
                        datasets=[self.quote,self.ann,high])
        step = dict(ok=False, status="PARTIAL", manifest=self.top)
        self.summary = dict(job="ingest-postmarket", date_tag=DAY, is_trading_day=True,
                            started_at_ist=START.isoformat(), finished_at_ist=NOW.isoformat(),
                            status="PARTIAL_OR_BLOCKED", steps={pm.ROOT:step})
        for i, (n,count,lo,hi) in enumerate(((1,51,0,50),(2,52,49,51),(1,51,0,50))):
            when = START + timedelta(minutes=i+1)
            url = ("https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
                   f"?pageno={n}&strCat=-1&strPrevDate=20250923&strScrip=&strSearch=P"
                   "&strToDate=20250923&strType=C&subcategory=-1")
            name = DAY + ("_ann_recheck_" if i == 2 else "_ann_page_") + f"{n:03d}"
            rows = [dict(NEWSID=f"id-{j}", SCRIP_CD=123456, SLONGNAME="Test Company", NEWSSUB=f"Notice {j}", NEWS_DT=DAY,
                         ATTACHMENTNAME="observed.pdf" if j == 0 else "",
                         DissemDT=(START-timedelta(seconds=j+1)).replace(tzinfo=None).isoformat())
                    for j in range(lo,hi)]
            data = self.save(name+".json", dict(Table=rows, Table1=[dict(ROWCNT=count)]))
            dom = self.save(name+"_after_dom.json", dict(url=UI, text="Data", links=[dict(url=URL)] if not i else []))
            self.requests.append(dict(data, page_number=n, official_rows=count, backward=i==2,
                                      http_status=200, url=url, retrieved_at=when.isoformat(), after_dom=dom))
            self.ann["responses"].append(dict(data, url=url, http_status=200, method="GET",
                                              content_type="application/json",
                                              response_observed_at=(when-timedelta(seconds=2)).isoformat(),
                                              retrieved_at=(when-timedelta(seconds=1)).isoformat()))
        self.write()

    def save(self, name, value):
        raw = pm.archive.pack(value)
        (self.folder/name).write_bytes(raw)
        return dict(file=name, bytes=len(raw), sha256=pm.archive.checksum(raw))

    def write(self):
        for dataset in self.top["datasets"]:
            dest = self.folder.parent / dataset["dataset"]
            dest.mkdir(exist_ok=True)
            obj = {k:v for k,v in dataset.items() if k not in ("execution_calendar_date","date_policy")}
            (dest/"manifest.json").write_bytes(pm.archive.pack(obj))
        (self.folder.parent/"manifest.json").write_bytes(pm.archive.pack(self.top))
        (self.directory/"ingest_summary.json").write_bytes(pm.archive.pack(self.summary))

    def observed(self):
        return pm._observations(self.folder, DAY, START, NOW)

    def test_position_gap_independent_of_morning_and_publication(self):
        self.assertIsNone(pm.partial_receipt(self.root, DAY, START))
        rows, pin = self.observed()
        self.assertEqual((len(rows),pin["missing_positions"],pin["peak"]), (51,1,52))
        self.assertFalse(pin["coverage_complete"] or pin["watermark_advance"])
        self.assertEqual([r["url"] for r in rows if r["state"] == "Listed"],[URL])
        self.assertFalse((self.root.parent/"processed"/"sop_v3_latest_session_digest.json").exists())

    def test_wrong_scope_denial_and_stale_input_rejected(self):
        for obj,fields in ((self.summary,dict(is_trading_day=False)),
                           (self.ann,dict(error="ValueError: ambiguous failure")),
                           (self.quote,dict(responses=[dict(http_status=403)])),
                           (self.ann,dict(access_errors=[dict(status=429)])),
                           (self.top["date_plan"],dict(historical_replay=True))):
            with self.subTest(fields=fields), patch.dict(obj,fields):
                self.write()
                with self.assertRaises(ValueError):
                    self.observed()
        self.write()
        with self.assertRaises(ValueError):
            pm._observations(self.folder,DAY,START-timedelta(seconds=1),NOW)

    def test_unlinked_and_ambiguous_names_never_inferred(self):
        for links in ([], [dict(url=URL),dict(url=URL.replace("AttachLive","AttachHis"))]):
            ref = self.requests[0]["after_dom"]
            self.requests[0]["after_dom"] = self.save(ref["file"], dict(url=UI,text="Data",links=links))
            self.write()
            rows,pin = self.observed()
            self.assertFalse(any(x["url"] for x in rows))
            self.assertEqual(pin["held_links"],1)

    def test_changed_dom_or_page_is_held(self):
        for ref in (self.requests[0], self.requests[0]["after_dom"]):
            path = self.folder/ref["file"]
            original = path.read_bytes()
            path.write_bytes(original + b" ")
            with self.assertRaises(ValueError):
                self.observed()
            path.write_bytes(original)

    def test_same_token_and_budget_no_second_dispatch(self):
        with patch.object(pm, "datetime", wraps=datetime) as d, patch.object(pm.subprocess, "run") as launch:
            launch.return_value.returncode=0
            d.now.return_value=NOW
            self.assertEqual(pm.scheduled_observations(self.root,DAY,START),"COMPLETED")
            self.assertEqual(pm.scheduled_observations(self.root,DAY,START),"HELD")
            d.now.return_value=START+timedelta(minutes=30)
            self.assertEqual(pm.scheduled_observations(self.root,DAY,START),"NO_WINDOW")
            launch.assert_called_once()
            self.assertEqual(parse(launch.call_args.args[0][-1])["scope"],"OBSERVED_ROWS_ONLY")

    def test_different_input_pin_cannot_open_store(self):
        _, pin = self.observed()
        with patch.object(pm, "datetime", wraps=datetime) as d, \
                patch("titan.storage.gdrive.GDriveConfig.from_env") as cfg:
            d.now.return_value=NOW
            with self.assertRaises(ValueError):
                pm.run(self.folder,DAY,START,90,recovery=dict(pin,items="0"*64))
            cfg.assert_not_called()

    def test_zero_work_writes_a_private_verified_result(self):
        _,pin=self.observed()
        store=Mock(files={},shared_sources={},recovered=SimpleNamespace(by_key={}))
        store.previous.return_value=([],None)
        with patch.object(pm, "datetime", wraps=datetime) as d, \
                patch("titan.storage.gdrive.GDriveConfig.from_env"), \
                patch("titan.storage.gdrive.build_drive_service"), \
                patch("titan.storage.gdrive.GoogleDriveClient"), \
                patch.object(pm.archive,"Archive",return_value=store), \
                patch.object(pm.archive,"read_isolated_sources",return_value={}), \
                patch.object(pm.archive,"retained_batch_keys",return_value=set()), \
                patch.object(pm,"select",return_value=([],dict(previous_or_held=1,inline=50))), \
                patch("titan.ingest.filing_browser.Browser") as browser:
            d.now.return_value=NOW
            self.assertTrue(pm.run(self.folder,DAY,START,90,recovery=pin))
            browser.assert_not_called()
            store.put.assert_called_once()
            receipt = parse(store.put.call_args.args[1])
            self.assertTrue(receipt["zero_eligible_links"])
            self.assertEqual((receipt["requests"],receipt["saved"]), (0,0))
            self.assertFalse(receipt["publishable"] or receipt["forecast_credit"])

    def test_producer_reads_verified_staged_pages_without_any_new_request(self):
        from titan.pipeline.publication_sync import preliminary_capture
        from titan.pipeline.observation_register import register
        from titan.pipeline.review_contract import digest
        self.summary['staging_dir'] = str(self.directory)
        self.summary['steps'][pm.ROOT]['staging_dir'] = str(self.folder.parent)
        self.write()
        stamp, cutoff = NOW.isoformat(), DAY+'T16:30:00+05:30'
        summary_hash = pm.archive.checksum((self.directory/'ingest_summary.json').read_bytes())
        doc = dict(handoff=dict(queue_sha256=digest([]), target=DAY, observed=stamp),
                   postmarket_bse_observations=dict(summary_sha256=summary_hash, session=DAY, cutoff_ist=stamp),
                   generated_at_ist=stamp, triage_summary=dict(pending_items=[]),
                   incoming_evidence=dict(bse_announcements=dict(acquisition=dict(status='UNAVAILABLE'),
                                                                rows=[], total_unique=0)),
                   run_metadata=dict(mode='POST_MARKET_REVIEW', session_date=DAY, run_id='sample',
                                     source_coverage=dict(observed_at=stamp, through_cutoff_verified=False,
                                                          scheduled_cutoff=cutoff),
                                     cutoff_time_ist=cutoff, completion_time_ist=stamp))
        result = register(doc, current=preliminary_capture(doc, self.root))
        self.assertEqual((len(result['rows']), result['peak'], result['unaccounted']), (51, 52, 0))
