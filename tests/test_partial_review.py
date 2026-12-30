"""Synthetic parent and child bindings. Page verification is exercised in test_partial_announcements."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from titan.pipeline.partial_review import attach


DAY = "2025-09-23"
START = DAY + "T16:00:00+05:30"
END = DAY + "T16:01:00+05:30"
OBS = DAY + "T16:02:00+05:30"
CUT = DAY + "T16:30:00+05:30"
ERROR = "ValueError: Unobserved announcement position"
FIELD = "partial_announcement_review"


class PartialReview(TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.temp = Path(temp.name)

    def fixture(self, mode="POST_MARKET_REVIEW", job="ingest-postmarket", name="bse_postmarket_snapshots"):
        root = self.temp / job / DAY
        step = root / name
        child = step / "announcements"
        child.mkdir(parents=True, exist_ok=True)
        page = dict(sha256="b" * 64, retrieved_at=END, file="synthetic.json", url="https://example.invalid")
        m = dict(dataset="announcements", error=ERROR, status="FAILED", started_at=START, finished_at=END,
                 daily_reconciliation=[dict(requests=[page])])
        top = dict(schema_version=2, started_at=START, finished_at=END, requested_report_date=DAY,
                   date_plan=dict(event_date=DAY, policy="test", historical_replay=False,
                                  announcement_window_truncated=False), status="PARTIAL",
                   datasets=[dict(m, execution_calendar_date=DAY, date_policy="test")])
        summary = dict(job=job, date_tag=DAY, is_trading_day=True, staging_dir=str(root), status="PARTIAL",
                       started_at_ist=START, finished_at_ist=END,
                       steps={name: dict(ok=False, status="PARTIAL", staging_dir=str(step), manifest=top)})

        def save(path, value):
            raw = json.dumps(value).encode()
            path.write_bytes(raw)
            return sha256(raw).hexdigest()

        child_hash = save(child / "manifest.json", m)
        save(step / "manifest.json", top)
        summary_hash = save(root / "ingest_summary.json", summary)
        self.data = SimpleNamespace(staging_dir=root)
        self.doc = dict(
            run_metadata=dict(session_date=DAY, run_id="synthetic", mode=mode, completeness="PRELIMINARY",
                              is_trading_day=True, cutoff_time_ist=CUT, completion_time_ist=OBS,
                              source_coverage=dict(observed_at=OBS, scheduled_cutoff=CUT,
                                                   through_cutoff_verified=False)),
            generated_at_ist=OBS, incoming_evidence=dict(bse_announcements=dict(
                total_raw=0, total_unique=0, rows=[], acquisition=dict(
                    status="UNAVAILABLE", reason="BSE announcement acquisition status: FAILED"))),
            postmarket_bse_observations=dict(session=DAY, cutoff_ist=OBS, summary_sha256=summary_hash))
        self.result = dict(
            session=DAY, manifest_sha256=child_hash, source_error=ERROR, status="PARTIAL",
            scope="OBSERVED_ROWS_ONLY", reported_peak=2, available_at=END, page_counts=[1, 2, 1],
            quarantined={}, unobserved_positions=[1], page_hash={"abc": page["sha256"]},
            retrieved_at={"abc": END}, rows=[dict(NEWSID="abc", SCRIP_CD=123456,
                DissemDT=START[:19], NEWSSUB="Board meeting")],
            publishable=False, forecast_credit=False, trade_clearance=False, watermark_advance=False)

    def run_review(self):
        before = deepcopy(self.doc)
        with patch("titan.ingest.partial_announcements.read_partial", return_value=self.result):
            attach(self.doc, self.data)
        result = self.doc.pop(FIELD, None)
        self.assertEqual(self.doc, before)
        return result

    def test_preserve_records_and_decisions_across_daily_modes(self):
        for mode, job, name in [("POST_MARKET_REVIEW", "ingest-postmarket", "bse_postmarket_snapshots"),
                                ("EVENING_DISCOVERY", "ingest-eod", "bse_data"),
                                ("MORNING_SCAN", "ingest-morning", "bse_data")]:
            with self.subTest(mode=mode):
                self.fixture(mode, job, name)
                result = self.run_review()
                self.assertEqual(result["rows"], [["abc", "123456", START[:19], 0, 0]])
                self.assertTrue(result["questions"][0])
                self.assertEqual(result["sources"][0]["sha256"], "b" * 64)
                self.assertEqual(result["unobserved_positions"], [1])
                for hold in ("publishable", "forecast_credit", "trade_clearance", "watermark_advance",
                             "coverage_complete", "changes_current_queue"):
                    self.assertIs(result[hold], False)

    def test_no_attachment_for_accepted_or_closed_run(self):
        self.fixture()
        self.doc["incoming_evidence"]["bse_announcements"]["rows"].append({"news_id": "ok"})
        self.assertIsNone(self.run_review())
        self.fixture()
        self.doc["run_metadata"]["is_trading_day"] = False
        self.assertIsNone(self.run_review())

    def test_reject_changed_summary_or_child_or_mismatched_page(self):
        self.fixture()
        self.doc["postmarket_bse_observations"]["summary_sha256"] = "x" * 64
        self.assertIsNone(self.run_review())
        self.fixture()
        self.result["manifest_sha256"] = "f" * 64
        self.assertIsNone(self.run_review())
        self.fixture()
        self.result["retrieved_at"]["abc"] = START
        self.assertIsNone(self.run_review())

    def test_future_undated_or_late_data_held(self):
        for stamp in (START, END[:19], DAY + "T16:45:00+05:30"):
            self.fixture()
            self.doc["run_metadata"]["source_coverage"]["observed_at"] = stamp
            self.doc["postmarket_bse_observations"]["cutoff_ist"] = stamp
            self.assertIsNone(self.run_review())

    def test_conflict_or_clearance_held(self):
        self.fixture()
        self.result["quarantined"]["abc"] = "conflicting release"
        self.assertIsNone(self.run_review())
        self.fixture()
        self.result["publishable"] = True
        self.assertIsNone(self.run_review())

    def test_size_guard_keeps_manifest_reference_and_no_truncated_rows(self):
        self.fixture()
        with patch("titan.pipeline.partial_review._LIMIT", 1):
            result = self.run_review()
        self.assertEqual(result["detail"], "MANIFEST_ONLY")
        self.assertEqual(result["observed_count"], 1)
        self.assertEqual(result["manifest_sha256"], self.result["manifest_sha256"])
        self.assertNotIn("rows", result)
