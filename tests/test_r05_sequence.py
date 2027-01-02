"""Offline v2 scheduled capture, including a valid BSE disclosure with healthy NSE data."""
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

from titan.common.calendar_gate import next_trading_day, previous_trading_day
from titan.ingest import bse_data, filing_archive as archive
from titan.pipeline import filing_publication as gate, withheld_review as hold

API = "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
BSE = "https://www.bseindia.com/corporates/ann.html"
URL = "https://www.bseindia.com/xml-data/corpfiling/AttachLive/"
OK = "VALIDATED_DATED_RECORDS"


class VerifiedSource(TestCase):
    def make(self, day="2026-12-09", morning=False, closed=False):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.job = "run-morning" if morning else "run-evening"
        self.started = datetime.fromisoformat(day + ("T07:20" if morning else "T20:45") + ":00+05:30")
        self.day = day
        self.staging = self.root / "staging"
        self.directory = self.staging / archive.JOBS[self.job] / day / "bse_data" / "announcements"
        self.directory.mkdir(parents=True)
        (self.root/"processed").mkdir()
        at = lambda n: (self.started + timedelta(seconds=n)).isoformat()
        plan = dict(bse_data.dataset_dates(self.started), historical_replay=False, announcement_window_truncated=False)
        self.ann = dict(dataset="announcements", status=OK, requested_report_date=day,
                        requested_from_date=plan["announcement_from_date"], started_at=at(3), finished_at=at(200),
                        source_url=BSE, record_dates_match=True, unique_ids=True, duplicate_records=0,
                        access_errors=[], daily_reconciliation=[], requests=[], responses=[],
                        response_clock="RESPONSE_AND_BODY_V1", pagination_stable=True, page_http_status=200)
        first = date.fromisoformat(plan["announcement_from_date"])
        disclosures, body = [], []
        for i in range((date.fromisoformat(day)-first).days+1):
            source = (first + timedelta(days=i)).isoformat()
            s = source.replace("-", "")
            row = dict(NEWSID="case"+str(i), SCRIP_CD="123456", NEWS_DT=source+"T06:00:00",
                       ATTACHMENTNAME="case"+str(i)+".pdf", NEWSSUB="Company update")
            body.append(row)
            disclosures.append(dict(news_id=row["NEWSID"], scrip_code="123456", subject=row["NEWSSUB"],
                                    attachment=row["ATTACHMENTNAME"], news_dt=row["NEWS_DT"]))
            daily = dict(date=source, status=OK, captured_unique_rows=1, expected_rows=1,
                         pagination_stable=True, unique_ids=True, record_dates_match=True, duplicate_records=0,
                         requests=[])
            self.ann["daily_reconciliation"].append(daily)
            for j, suffix in enumerate(("", "_recheck")):
                stamp = 10 + 10*i + 4*j
                name = source + "_ann_page_001" + suffix
                content = archive.pack(dict(Table=[row], Table1=[dict(ROWCNT=1)]))
                page = bse_data.write_blob(self.directory, name+".json", content)
                # An unrelated DOM attachment cannot satisfy another page's missing link.
                links = [dict(url=URL+row["ATTACHMENTNAME"])]
                if i == 0:
                    links.append(dict(url=URL+"case1.pdf"))
                dom = bse_data.write_blob(self.directory, name+"_after_dom.json",
                        archive.pack(dict(text="BSE announcements", links=links, url=BSE)))
                url = API + (f"?pageno=1&strCat=-1&strPrevDate={s}&strScrip=&strSearch=P"
                             f"&strToDate={s}&strType=C&subcategory=-1")
                ref = dict(page, url=url, http_status=200, retrieved_at=at(stamp+1))
                self.ann["responses"].append(dict(ref, method="GET", response_observed_at=at(stamp)))
                req = dict(ref, official_rows=1, page_number=1, backward=False, after_dom=dom)
                self.ann["requests"].append(req)
                daily["requests"].append(req)
        n = len(body)
        self.ann.update(expected_rows=n, captured_unique_rows=n,
                        exports=[dict(files=[bse_data.write_blob(self.directory, "announcements.json", archive.pack(body))])])
        self.bse = dict(schema_version=2, status="PARTIAL", requested_report_date=day, date_plan=plan,
                        started_at=at(2), finished_at=at(210), datasets=[self.ann, dict(
                            dataset="corporate_actions" if closed else "regulatory_files",
                            status="PARTIAL", access_errors=[], page_http_status=200, responses=[])])
        self.steps = dict(bse_data=dict(ok=False, status="PARTIAL", manifest=self.bse))
        if not closed:
            self.steps.update(nse_market_data=dict(ok=True, status="VALIDATED_DOWNLOADS"),
                              nse_reports=dict(ok=False, status="PARTIAL_OR_BLOCKED"),
                              nse_deals=dict(ok=True, status="VALIDATED_DOWNLOADS"),
                              bse_bhavcopy=dict(ok=False, status="FAILED", manifest=dict(error="TimeoutError")),
                              reference_data=dict(ok=True, status="COMPLETE"))
        self.summary = dict(job=archive.JOBS[self.job], date_tag=day, steps=self.steps,
                            is_trading_day=not closed, status="PARTIAL_OR_BLOCKED" if closed else "PARTIAL",
                            started_at_ist=at(0), finished_at_ist=at(215))
        run = dict(run_id="TEST", mode="MORNING_SCAN" if morning else "EVENING_DISCOVERY",
                   cutoff_time_ist=day + ("T08:30:00" if morning else "T22:00:00") + "+05:30",
                   session_date=day, is_trading_day=not closed, completion_time_ist=at(220))
        if closed:
            prior = previous_trading_day(day)
            run.update(market_closure=dict(outcome_status="NO_TRADING_SESSION", issue_date=day,
                    last_completed_normal_session=prior, last_completed_trading_session=prior,
                    target_trading_session=next_trading_day(day),
                    observed_price_session_dates=dict(nse_equity=[], bse_equity=[], nse_indices=[]),
                    comparison=dict(status="Withheld")))
        ann = dict(rows=disclosures, total_raw=n, total_unique=n, acquisition=dict(status="VERIFIED_EXPORT",
                   source_rows=n, excluded_unknown_time=0, excluded_after_cutoff=0, public_by_cutoff=n))
        self.doc = dict(run_metadata=run, generated_at_ist=at(230), incoming_evidence=dict(bse_announcements=ann))
        if closed:
            self.doc["handoff"] = dict(target=next_trading_day(day))
        self.raw = dict(zip(gate.NAMES, (b"{}", archive.pack(self.doc), archive.pack(dict(run=run)))))
        for name, raw in self.raw.items():
            (self.root / "processed" / name).write_bytes(raw)
        self.pin = archive.checksum(hold.pack(self.raw, gate.NAMES, run["mode"], day, self.started, "UPSTREAM")[1])

    def check(self):
        (self.directory / "manifest.json").write_bytes(archive.pack(self.ann))
        (self.directory.parent / "manifest.json").write_bytes(archive.pack(self.bse))
        (self.directory.parents[1] / "ingest_summary.json").write_bytes(archive.pack(self.summary))
        items, issues = archive.read_capture(self.directory, self.day, self.started, require_dom_receipts=True)
        with patch.object(gate, "datetime", wraps=datetime) as clock:
            clock.now.return_value = self.started + timedelta(minutes=6)
            gate.withheld_capture(self.directory, self.day, self.started, self.pin, items, issues)
        return items

    def test_market_success_and_unrelated_partial_do_not_hide_bse(self):
        self.make()
        self.assertEqual([item["state"] for item in self.check()], ["Listed", "Listed"])
        self.steps["nse_market_data"].update(ok=False, status="PARTIAL_OR_BLOCKED")
        self.assertEqual([item["state"] for item in self.check()], ["Listed", "Listed"])
        with self.assertRaises(ValueError):
            gate.authorize(None, self.raw, self.job, self.staging, (self.started, True, False))

    def test_independent_disclosures_survive_aggregate_failure(self):
        self.make()
        for item in self.steps.values():
            item.update(ok=False)
            if item["status"] in ("COMPLETE","VALIDATED_DOWNLOADS"):
                item.update(status="FAILED")
        self.summary["status"] = "FAILED"
        self.assertEqual(self.check()[-1]["url"], URL+"case1.pdf")

    def test_independent_morning(self):
        self.make(morning=True)
        self.assertEqual(self.check()[-1]["url"], URL+"case1.pdf")

    def test_dated_closure_news_only(self):
        self.make("2026-12-06", closed=True)
        self.assertEqual(len(self.check()), 3)
        self.bse["date_plan"]["eod_date"] = self.day
        with self.assertRaises(ValueError):
            self.check()

    def test_false_closure_or_calendar_replay(self):
        self.make(closed=True)
        with self.assertRaises(ValueError):
            self.check()

    def test_denial_anywhere_on_same_source_and_provenance_tamper(self):
        self.make()
        for obj, update in (
                (self.bse["datasets"][-1], dict(responses=[dict(http_status=429)])),
                (self.bse["datasets"][-1], dict(access_errors=[dict(status=403)])),
                (self.steps["bse_bhavcopy"]["manifest"], dict(error="HTTP 401")),
                (self.ann["responses"][0], dict(response_observed_at=self.started.isoformat())),
                (self.ann["requests"][0], dict(url=API+"?pageno=1")),
                (self.ann["daily_reconciliation"][-1], dict(duplicate_records=1)),
                (self.bse["date_plan"], dict(historical_replay=True)),
                (self.bse["date_plan"], dict(announcement_window_truncated=True)),
                (self.bse, dict(schema_version=3)),
                (self.summary, dict(status="COMPLETE"))):
            with self.subTest(update=update), patch.dict(obj, update), self.assertRaises(ValueError):
                self.check()
        (self.directory/"announcements.json").write_bytes(b"[]")
        with self.assertRaises(ValueError):
            self.check()

    def test_changed_held_bytes_stop(self):
        self.make()
        (self.root/"processed"/gate.DIGEST).write_bytes(self.raw[gate.DIGEST] + b" ")
        with self.assertRaisesRegex(ValueError,"withheld readback"):
            self.check()

    def test_same_page_proof_and_independent_link(self):
        self.make()
        for q in self.ann["daily_reconciliation"][-1]["requests"]:
            q["after_dom"] = bse_data.write_blob(self.directory, q["after_dom"]["file"],
                    archive.pack(dict(text="BSE announcements", url=BSE, links=[])))
        older, current = self.check()
        self.assertEqual(older["url"], URL+"case0.pdf")
        self.assertEqual((current["state"], current["url"]), ("Missing link", ""))

    def test_evidence_child_before_private_offer_under_both_flags(self):
        self.make()
        self.check()
        for flag in ("0", "1"):
            for stopped in (False, True):
                changes = []
                s = Mock()
                s._daily_snapshot = ("processed", self.raw)

                def capture(*args, **kw):
                    changes.append("capture")
                    if stopped:
                        raise PermissionError("No retries")
                    return True

                def publish(*args):
                    changes.append("offer")
                    return {"slot":{"run":"TEST"}}

                with self.subTest(flag=flag, stopped=stopped), patch.dict("os.environ", TITAN_P0_PRIVATE_REVIEW=flag), \
                        patch.object(hold, "preserve", return_value=self.pin), \
                        patch.object(archive, "after_sync", side_effect=capture) as worker, \
                        patch("titan.pipeline.publication_sync.publish_preliminary", side_effect=publish):
                    gate.release(s, self.job, self.staging, self.day, self.started, True, False, True)
                    self.assertEqual(changes, ["capture", "offer"] if flag == "1" else ["capture"])
                    worker.assert_called_once_with(self.job, self.staging, self.day, self.started, withheld=self.pin)
                    s.publish_daily.assert_not_called()

    def test_held_closure_worker_runs_once_on_saved_evidence(self):
        self.make("2026-12-06", closed=True)
        self.check()
        s = Mock()
        s._daily_snapshot = ("processed", self.raw)
        with patch.object(hold, "preserve", return_value=self.pin), \
                patch.object(archive, "after_sync") as worker, patch.object(gate, "_offer"):
            gate.release(s, self.job, self.staging, self.day, self.started, True, False, False)
            worker.assert_called_once_with(self.job, self.staging, self.day, self.started, withheld=self.pin)
            s.publish_daily.assert_not_called()

    def test_partial_postmarket_capture_compared_before_offer(self):
        self.make()
        s = Mock()
        s._daily_snapshot = ("processed", self.raw)
        before = gate._local_hashes(self.raw)
        times = []
        child = Mock()
        child.result.side_effect = lambda: times.append("joined")
        with patch.object(hold, "preserve", return_value=self.pin), \
                patch.object(gate, "_offer", side_effect=lambda *args: times.append("offered")):
            gate._finish_release(s, "run-postmarket", self.staging, self.day, self.started, True,
                                 False, True, True, (before, child))
            self.assertEqual(times, ["joined", "offered"])
            before[gate.DIGEST] = b"wrong"
            gate._finish_release(s, "run-postmarket", self.staging, self.day, self.started, True,
                                 False, True, True, (before, child))
            self.assertEqual(times, ["joined", "offered", "joined"])
            s.publish_daily.assert_not_called()
