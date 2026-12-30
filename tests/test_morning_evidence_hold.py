"""Synthetic held input only. No live services or production records."""
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from titan.ingest import bse_data, filing_archive as archive
from titan.pipeline import filing_publication as gate, withheld_review


DAY, PRIOR = "2025-01-14", "2025-01-13"
START = datetime.fromisoformat(DAY + "T07:20:00+05:30")
STATUS = "VALIDATED_DATED_RECORDS"
DENIAL = "NseAccessDenied: NSE access denied: https://www.nseindia.in/all-reports (HTTP 403, title='Access Denied')"


def at(seconds):
    return (START + timedelta(seconds=seconds)).isoformat()


class MorningEvidence(TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.run = root / "staging" / "ingest-morning" / DAY
        self.folder = self.run / "bse_data" / "announcements"
        self.folder.mkdir(parents=True)
        self.steps = {}

        def add(name, state, **values):
            self.steps[name] = dict(status=state, ok=state == "COMPLETE", manifest=dict(status=state, **values))

        names = dict(equity_delivery="sec_bhavdata_full_13012025.csv", indices="ind_close_all_13012025.csv")
        self.files = {key: dict(file=value, status="UNAVAILABLE", reason=DENIAL) for key, value in names.items()}
        add("nse_market_data", "PARTIAL_OR_BLOCKED", report_date=PRIOR, files=self.files)
        for code in ("nse_deals", "nse_reports", "reference_data"):
            empty = dict(fetches={}) if code == "reference_data" else dict(datasets=[])
            add(code, "BLOCKED_PRIOR_NSE_DENIAL", report_date=PRIOR, blocked_by="nse_market_data",
                retry_policy="NONE", network_attempted=False, **empty)
        data = (b"TradDt,Src,Sgmt,FinInstrmId,ISIN,OpnPric,HghPric,LwPric,ClsPric,TtlTradgVol\n"
                b"2025-01-13,BSE,CM,123456,example,10,10,10,10,1\n")
        self.bhav = self.run / "bse_bhavcopy" / "BhavCopy_BSE_CM_0_0_0_20250113_F_0000.csv"
        self.bhav.parent.mkdir()
        self.bhav.write_bytes(data)
        self.ref = dict(file=self.bhav.name, status="REUSED", acquired_at=PRIOR+"T20:45:00+05:30",
                        sha256=archive.checksum(data))
        add("bse_bhavcopy", "COMPLETE", report_date=PRIOR, files=dict(bse=self.ref))
        self.plan = dict(event_date=DAY, eod_date=PRIOR, announcement_from_date=PRIOR,
                         historical_replay=False, announcement_window_truncated=False)
        self.datasets = [dict(dataset=code, status=STATUS, requested_report_date=date,
                              page_http_status=200, access_errors=[], responses=[dict(http_status=200)])
                         for code, date in [("announcements", DAY), ("asm", PRIOR),
                                            ("gsm", PRIOR), ("corporate_actions", DAY)]]
        add("bse_data", "COMPLETE", requested_report_date=DAY, date_plan=self.plan, datasets=self.datasets)
        self.summary = dict(job="ingest-morning", date_tag=DAY, started_at_ist=at(0), finished_at_ist=at(30),
                            is_trading_day=True, steps=self.steps, status="PARTIAL")
        self.record = self.datasets[0]
        ui = "https://www.bseindia.com/corporates/ann.html"
        self.record.update(source_url=ui, started_at=at(1), finished_at=at(25), unique_ids=True,
                           expected_rows=2, captured_unique_rows=2, pagination_stable=True, responses=[],
                           record_dates_match=True, duplicate_records=0, daily_reconciliation=[], requests=[])
        rows = []
        for i, date in enumerate((PRIOR, DAY)):
            stamp = date + "T06:00:00"
            row = dict(NEWSID="example-"+str(i), SCRIP_CD=123456, NEWS_DT=stamp, DissemDT=stamp, ATTACHMENTNAME="")
            rows.append(row)
            daily = dict(date=date, status=STATUS, expected_rows=1, captured_unique_rows=1, first_page_rows=1,
                         pagination_stable=True, record_dates_match=True, duplicate_records=0, unique_ids=True,
                         requests=[])
            self.record["daily_reconciliation"].append(daily)
            for j, suffix in enumerate(("", "_recheck")):
                seq = 2 + 8*i + 4*j
                name = date+"_ann_page_001"+suffix
                body = archive.pack(dict(Table=[row], Table1=[dict(ROWCNT=1)]))
                dom = bse_data.write_blob(self.folder, name+"_after_dom.json", archive.pack(dict(url=ui, links=[])))
                payload = bse_data.write_blob(self.folder, name+".json", body)
                url = ("https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w?pageno=1"
                       "&strCat=-1&strPrevDate={0}&strScrip=&strSearch=P&strToDate={0}&strType=C&subcategory=-1")
                src = dict(url=url.format(date.replace("-", "")), http_status=200, retrieved_at=at(seq+1), **payload)
                self.record["responses"].append(dict(src, method="GET", response_observed_at=at(seq)))
                q = dict(src, official_rows=1, page_number=1, backward=False, after_dom=dom)
                daily["requests"].append(q)
                self.record["requests"].append(q)
        export = bse_data.write_blob(self.folder, "announcements.json", archive.pack(rows))
        self.record["exports"] = [dict(files=[export])]
        run = dict(session_date=DAY, is_trading_day=True, mode="MORNING_SCAN", run_id="SYNTHETIC",
                   completion_time_ist=at(35))
        ann = dict(rows=[dict(news_id=r["NEWSID"], attachment="", scrip_code="123456") for r in rows],
                   total_raw=2, total_unique=2, acquisition=dict(status="VERIFIED_EXPORT", source_rows=2,
                   excluded_unknown_time=0, excluded_after_cutoff=0, public_by_cutoff=2))
        doc = dict(run_metadata=run, generated_at_ist=at(36), incoming_evidence=dict(bse_announcements=ann))
        self.raw = dict(zip(gate.NAMES, (b"{}", archive.pack(doc), archive.pack(dict(run=run)))))
        (root / "processed").mkdir()
        for name, body in self.raw.items():
            (root / "processed" / name).write_bytes(body)
        self.sha = archive.checksum(withheld_review.pack(self.raw, gate.NAMES, run["mode"], DAY, START, "UPSTREAM")[1])

    def check(self, elapsed=40):
        (self.run / "ingest_summary.json").write_bytes(archive.pack(self.summary))
        (self.folder / "manifest.json").write_bytes(archive.pack(self.record))
        rows, issues = archive.read_capture(self.folder, DAY, START, require_dom_receipts=True)
        with patch.object(gate, "datetime", wraps=datetime) as clock, patch.object(bse_data, "dataset_dates",
                return_value=dict(eod_date=PRIOR)):
            clock.now.return_value = START+timedelta(seconds=elapsed)
            gate.withheld_capture(self.folder, DAY, START, self.sha, rows, issues)

    def test_evidence_only(self):
        self.check()
        with self.assertRaisesRegex(ValueError, "upstream"):
            gate.authorize(None, self.raw, "run-morning", self.run.parents[1], (START, True, False))

    def test_inconsistent_holds_and_wrong_dates_rejected(self):
        self.check()
        for target, changes in ((self.files["indices"], dict(reason="timeout")),
                                (self.steps["nse_reports"]["manifest"], dict(network_attempted=True)),
                                (self.steps["nse_deals"]["manifest"], dict(report_date=DAY)),
                                (self.steps["reference_data"]["manifest"], dict(fetches=dict(extra={}))),
                                (self.ref, dict(acquired_at=at(5))),
                                (self.record["responses"][0], dict(response_observed_at=at(22))),
                                (self.record["requests"][-1], dict(official_rows=2)),
                                (self.record["requests"][0], dict(backward=True)),
                                (self.plan, dict(announcement_from_date=DAY)),
                                (self.datasets[1], dict(status="PARTIAL")),
                                (self.record["daily_reconciliation"][0], dict(pagination_stable=False))):
            original = dict(target)
            target.update(changes)
            with self.assertRaises(ValueError):
                self.check()
            target.update(original)
        self.check()

    def test_expiry_tampering_and_incomplete_readback(self):
        self.check()
        with self.assertRaises(ValueError):
            self.check(7200)
        actual = self.sha
        self.sha = "0"*64
        with self.assertRaises(ValueError):
            self.check()
        self.sha = actual
        self.bhav.write_bytes(self.bhav.read_bytes()+b" ")
        with self.assertRaises(ValueError):
            self.check()
