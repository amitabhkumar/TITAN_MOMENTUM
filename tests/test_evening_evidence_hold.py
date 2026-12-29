"""Only synthetic local captures. No browser, account or storage access."""
from datetime import datetime, timedelta
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from unittest import TestCase
from unittest.mock import Mock, patch
from zipfile import ZipFile

from titan.ingest import bse_data as bse, filing_archive as ar
from titan.pipeline import morning_coverage as mc, filing_publication as gate, withheld_review

DAY = "2025-01-14"
BEGIN = datetime.fromisoformat(DAY + "T20:00:00+05:30")
API = ("https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w?pageno={}"
       "&strCat=-1&strPrevDate=20250114&strScrip=&strSearch=P&strToDate=20250114&strType=C&subcategory=-1")
UI = "https://www.bseindia.com/corporates/ann.html"
URL = "https://www.bseindia.com/xml-data/corpfiling/AttachLive/sample.pdf"
CHANGES = [162, 163, 162, 164, 164, 164, 164]


def at(seconds):
    return (BEGIN + timedelta(seconds=seconds)).isoformat()


class VerifiedWindow(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.run = self.base / "staging" / "ingest-eod" / DAY
        self.folder = self.run / "bse_data" / "announcements"
        self.folder.mkdir(parents=True)
        self.build(CHANGES)

    def build(self, counts):
        self.rows = []
        for i in range(max(counts)):
            stamp = (datetime.fromisoformat(DAY+"T08:30:00") + timedelta(seconds=1-i)).isoformat()
            self.rows.append(dict(NEWSID="fixture-"+str(i), NEWS_DT=stamp, DissemDT=stamp,
                                  SCRIP_CD=123456, ATTACHMENTNAME="sample.pdf" if not i else ""))
        state = self.daily = dict(date=DAY)
        responses = []

        def receive(tab, begin, end, folder, receipt, n, label, *, backward):
            i = len(responses)
            count = counts[i]
            start = len(self.rows)-count+50*(n-1)
            document = dict(Table=self.rows[start:start+50], Table1=[dict(ROWCNT=count)])
            src = bse.write_blob(folder, label+".json", ar.pack(document))
            dom = bse.write_blob(folder, label+"_after_dom.json",
                                 ar.pack(dict(text="Announcements", url=UI, links=[dict(url=URL)])))
            source = dict(url=API.format(n), http_status=200, retrieved_at=at(2*i+3), **src)
            responses.append(dict(source, method="GET", response_observed_at=at(2*i+2)))
            receipt["requests"].append(dict(source, official_rows=count, page_number=n,
                                            backward=backward, after_dom=dom))
            expected = receipt.setdefault("expected_rows", count)
            bse.observe_announcement_count(receipt, n, backward, count, expected)
            return document

        with patch.object(bse, "announcement_ui_response", side_effect=receive):
            self.assertEqual(bse.announcement_day(Mock(), DAY, self.folder, state), self.rows)
        self.record = dict(dataset="announcements", source_url=UI, page_http_status=200,
                           requested_report_date=DAY, status="VALIDATED_DATED_RECORDS",
                           started_at=at(1), finished_at=at(20), daily_reconciliation=[state],
                           requests=state["requests"], access_errors=[], response_clock="RESPONSE_AND_BODY_V1",
                           record_dates_match=True, unique_ids=True, expected_rows=len(self.rows),
                           captured_unique_rows=len(self.rows), duplicate_records=0, responses=responses,
                           pagination_stable=state["pagination_stable"])
        plan = dict(historical_replay=False, announcement_window_truncated=False, event_date=DAY, eod_date=DAY)
        self.bse = dict(date_plan=plan, datasets=[], requested_report_date=DAY, status="PARTIAL")
        self.steps = {"bse_data": dict(ok=False, status="PARTIAL", manifest=self.bse)}
        self.summary = dict(steps=self.steps, date_tag=DAY, job="ingest-eod", is_trading_day=True,
                            started_at_ist=at(0), finished_at_ist=at(30), status="PARTIAL")
        self.write()

    def write(self):
        export = bse.write_blob(self.folder, "announcements.json", ar.pack(self.rows))
        self.record["exports"] = [dict(files=[export])]
        self.bse["datasets"][:1] = [dict(self.record, execution_calendar_date=DAY)]
        (self.folder / "manifest.json").write_bytes(ar.pack(self.record))
        (self.run / "ingest_summary.json").write_bytes(ar.pack(self.summary))

    def test_stable_and_mixed_stay_retrospective(self):
        for counts in (CHANGES, [164]*7):
            self.build(counts)
            current = mc.snapshot(self.run, "ingest-eod", DAY)
            self.assertEqual(current["excluded_later"], 1)
            self.assertEqual(len(current["rows"]), 163)
            self.assertEqual(mc.audit(current)["status"], "MORNING_RECEIPT_MISSING")
            prior = dict(current, source="ingest-morning", rows=current["rows"][2:],
                         received_ist=DAY+"T07:30:00+05:30", finished_ist=DAY+"T07:31:00+05:30")
            audit = mc.audit(current, dict(snapshot=prior, sha256=mc._digest(prior)))
            self.assertEqual(audit["status"], "RETROSPECTIVE_METADATA")
            self.assertEqual(len(audit["pending_review"]), 2)
            self.assertFalse(audit["route_complete"] or audit["forecast_credit"])

    def test_tamper_and_mixed_morning_hold(self):
        for change in (lambda: self.daily["requests"].pop(),
                       lambda: self.daily.update(deferred_count_at=2),
                       lambda: self.daily.update(return_increase_at=2),
                       lambda: self.daily.update(pagination_stable=True),
                       lambda: self.daily["observed_counts"].reverse(),
                       lambda: self.rows[-1].update(SCRIP_CD=987654),
                       lambda: self.record["responses"][1].update(response_observed_at=at(14)),
                       lambda: self.daily["requests"][-1].update(url=API.format(3)),
                       lambda: self.summary.update(job="ingest-morning"),
                       lambda: (self.folder / self.daily["requests"][2]["after_dom"]["file"]).unlink(),
                       lambda: (self.folder / self.daily["requests"][1]["file"]).write_bytes(b"{}")):
            self.build(CHANGES)
            change()
            self.write()
            with self.assertRaises((ValueError, KeyError, OSError)):
                mc.snapshot(self.run, self.summary["job"], DAY)

    def failed(self):
        def add(key, state, **kwargs):
            self.steps[key] = dict(ok=key=="bse_bhavcopy", status=state, manifest=dict(status=state, **kwargs))
        page = dict(url="https://www.nseindia.in/all-reports", status=403, title="Access Denied")
        denial = "NSE access denied: "+page["url"]+" (HTTP 403, title='Access Denied')"
        error = "NseAccessDenied: "+denial
        sources = [dict(dataset=k, required_date=DAY, status="UNAVAILABLE_REQUIRED_DATE", error=error,
                        observation=dict(state="PAGE_FAILED", page_http_status=403))
                   for k in ("equity_delivery", "indices")]
        add("nse_market_data", "PARTIAL_OR_BLOCKED", datasets=sources, report_date=DAY)
        add("nse_reports", "FAILED", reports_page=page, report_date=DAY, datasets=[], error=error)
        add("nse_deals", "PARTIAL_OR_BLOCKED", report_date=DAY, datasets=[], navigation_error=denial)
        other = dict(status="failed", method="NSE_VISIBLE_PAGE", error="PermissionError: NSE reference page unavailable")
        url = "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv"
        add("reference_data", "PARTIAL", fetches=dict(
            equity_l=dict(status="failed", error="HTTPError: 403 Client Error for url: "+url),
            symbol_sector_map=dict(status="partial", indices_failed=["fixture (HTTP 403)"],
                                   indices_expected=2, indices_loaded=1), etf_list=other, ca_feed=other))
        csv = (b"TradDt,Src,Sgmt,FinInstrmId,ISIN,OpnPric,HghPric,LwPric,ClsPric,TtlTradgVol\n"
               b"2025-01-14,BSE,CM,123456,fixture,10,10,10,10,1\n")
        name = "BhavCopy_BSE_CM_0_0_0_20250114_F_0000.csv"
        self.bhav = self.run / "bse_bhavcopy" / name
        self.bhav.parent.mkdir()
        self.bhav.write_bytes(csv)
        add("bse_bhavcopy", "VALIDATED_DOWNLOAD", report_date=DAY, rows=1, bytes=len(csv),
            filename=name, source_url="https://www.bseindia.com/download/BhavCopy/Equity/"+name[:-3]+"CSV",
            sha256=ar.checksum(csv))
        for k in ("delivery","bulk_block","asm","gsm","breadth","corporate_actions","high_low",
                  "security_master","regulatory_files"):
            status = "VALIDATED_SNAPSHOT" if k in ("high_low","security_master") else "VALIDATED_DATED_RECORDS"
            self.bse["datasets"].append(dict(dataset=k, status=status, requested_report_date=DAY,
                                         access_errors=[], page_http_status=200, responses=[dict(http_status=200)]))
        raw = BytesIO()
        with ZipFile(raw, "w") as z:
            z.writestr("BSE_EQ_SCRIP_13012025.csv", "FinInstrmId,ISIN\n123456,fixture\n")
            z.writestr("BannedSecurities_13012025.csv", "Date,ISIN,Scrip Code\n")
            for filename in ("REG_IND130125.csv", "REG1_IND130125.csv"):
                z.writestr(filename, "ScripCode,ESM,GSM,Status\n123456,N,N,Active\n")
            members = [dict(name=e.filename, bytes=e.file_size) for e in z.infolist()]
        self.zip = self.folder.parent / "regulatory_files" / "00_scrip.zip"
        self.zip.parent.mkdir()
        receipt = bse.write_blob(self.zip.parent, self.zip.name, raw.getvalue())
        receipt.update(source_url=bse.SCRIP_URL, method="browser_download", validation=dict(members=members))
        err = "Expected only BSE_EQ_SCRIP_14012025.csv, found ['bse_eq_scrip_13012025.csv']"
        self.reg = self.bse["datasets"][-1]
        self.reg.update(status="PARTIAL", edition_state="PENDING_PUBLICATION", observed_edition="2025-01-13",
                        exports=[], archive_members=[], trading_access="Unknown", record_dates_match=False,
                        downloads=[receipt], download_candidates=[bse.SCRIP_URL],
                        download_errors=[dict(error=err, url=bse.SCRIP_URL)])
        self.write()
        run = dict(session_date=DAY, is_trading_day=True, mode="EVENING_DISCOVERY", run_id="SYNTHETIC",
                   completion_time_ist=at(35))
        rows = [dict(news_id=r["NEWSID"], attachment=r["ATTACHMENTNAME"], scrip_code=str(r["SCRIP_CD"]))
                for r in self.rows]
        ann = dict(rows=rows, total_raw=len(rows), total_unique=len(rows),
                   acquisition=dict(status="VERIFIED_EXPORT", source_rows=len(rows), excluded_unknown_time=0,
                                    excluded_after_cutoff=0, public_by_cutoff=len(rows)))
        doc = dict(run_metadata=run, generated_at_ist=at(36), incoming_evidence=dict(bse_announcements=ann))
        self.raw = dict(zip(gate.NAMES, (b"{}", ar.pack(doc), ar.pack(dict(run=run)))))
        root = self.base / "processed"
        root.mkdir()
        for name, raw in self.raw.items():
            (root / name).write_bytes(raw)
        self.digest = ar.checksum(withheld_review.pack(self.raw, gate.NAMES, run["mode"], DAY, BEGIN, "UPSTREAM")[1])

    def check(self):
        items, issues = ar.read_capture(self.folder, DAY, BEGIN, require_dom_receipts=True)
        with patch.object(ar, "filing_limit", return_value=120):
            gate.withheld_capture(self.folder, DAY, BEGIN, self.digest, items, issues)
        return items

    def test_only_evidence_no_publication_no_prior_alias(self):
        self.failed()
        items = self.check()
        self.assertEqual(len(items), 164)
        with self.assertRaises(ValueError):
            gate.authorize(None, self.raw, "run-evening", self.run.parents[1], (BEGIN, True, False))
        current = next(row for row in items if row["state"] == "Listed")
        older = dict(current, news="prior", public="2025-01-13T11:00:00+05:30")
        store = Mock(spec=["previous","files","put","recorded"])
        store.previous.return_value = ([], "2025-01-13")
        store.files = {}
        store.recorded.return_value = False
        collect = Mock()
        result = ar.process([older, current], {}, DAY, store, collect, monotonic()+120, withheld=self.digest)
        collect.assert_not_called()
        self.assertFalse(result["publishable"])
        with self.assertRaises(ValueError):
            gate.verify_status(result, DAY)

    def test_other_failures_do_not_qualify(self):
        self.failed()
        self.check()
        for target, changes in ((self.reg, dict(observed_edition=DAY)),
                                (self.reg, dict(access_errors=[dict(status=403)])),
                                (self.bse["datasets"][2], dict(status="PARTIAL")),
                                (self.bse["date_plan"], dict(historical_replay=True)),
                                (self.steps["nse_reports"]["manifest"], dict(error="network error")),
                                (self.steps["reference_data"], dict(ok=True)),
                                (self.steps["bse_bhavcopy"], dict(ok=False))):
            save = dict(target)
            target.update(changes)
            self.write()
            with self.assertRaises(ValueError):
                self.check()
            target.update(save)
        self.write()
        for f in (self.zip, self.bhav):
            original = f.read_bytes()
            f.write_bytes(original+b" ")
            with self.assertRaises(ValueError):
                self.check()
            f.write_bytes(original)
