"""Synthetic snapshots. Validation requires an independent high-count return."""
from datetime import datetime, timedelta
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, call, patch

from titan.ingest import bse_data as bse


DAY = "2025-01-10"
PREFIX = [553, 553, 553, 554, 553, 554, 553, 553]
COUNTS = PREFIX + [554] * 15


class ConsecutiveLag(TestCase):
    def collect(self, trajectory, mutate=None, edit_rows=None):
        self.visits, self.state, self.page = [], {}, Mock()
        start = datetime.fromisoformat(DAY + "T15:00:00")
        self.rows = [
            dict(NEWSID="synthetic-" + str(i), SCRIP_CD=123456, NEWS_DT=DAY,
                 DissemDT=(start - timedelta(seconds=i)).isoformat(),
                 ATTACHMENTNAME="notice-" + str(i) + ".pdf")
            for i in range(max(trajectory))
        ]
        if edit_rows:
            edit_rows(self.rows)

        def fetch(tab, begin, end, dest, state, n, label, *, backward):
            if len(self.visits) >= len(trajectory):
                raise ValueError("No further saved observation")
            count = trajectory[len(self.visits)]
            self.visits.append((n, backward))
            peak = state.setdefault("expected_rows", count)
            bse.observe_announcement_count(state, n, backward, count, peak)
            start = (n-1)*50 + len(self.rows)-count
            batch = [r.copy() for r in self.rows[start:start+50]]
            if mutate:
                mutate(n, backward, batch)
            return {"Table": batch}

        with patch.object(bse, "announcement_ui_response", side_effect=fetch), patch.object(bse, "write_blob"):
            return bse.announcement_day(self.page, DAY, Path("unused"), self.state)

    def test_bounded_forward_plateaus_require_complete_return(self):
        cases = [COUNTS, PREFIX + [553]*3 + [554]*12, [553, 554, 553, 553] + [554]*19,
                 PREFIX + [554, 555] + [555]*13]
        for counts in cases:
            with self.subTest(counts=counts):
                observed = self.collect(counts)
                self.assertEqual(observed, self.rows)
                self.assertEqual(self.visits, [(n, False) for n in range(1, 13)]
                                 + [(n, True) for n in range(11, 0, -1)])
                self.assertEqual(self.page.wait_for_timeout.call_args_list, [call(bse.BSE_PACING_MS)]*22)
                self.assertEqual(self.state["expected_rows"], max(counts))
                self.assertEqual(self.state["captured_unique_rows"], max(counts))
                self.assertEqual(self.state["status"], "VALIDATED_DATED_RECORDS")
                self.assertTrue(self.state["mixed_count_verified"])
                self.assertFalse(self.state["pagination_stable"])

    def test_incomplete_trajectory_retains_facts_without_approval(self):
        with self.assertRaisesRegex(ValueError, "No further saved observation"):
            self.collect(PREFIX)
        self.assertEqual(self.visits, [(n, False) for n in range(1, 9)])
        self.assertEqual(self.state["captured_unique_rows"], 398)
        self.assertEqual(self.state["duplicate_records"], 2)
        self.assertEqual(self.state["expected_rows"], 554)
        self.assertEqual(self.state["additional_reversals"][-1],
                         dict(page=8, backward=False, observed=553, before=554))
        self.assertNotIn("status", self.state)

    def test_unverified_pivot_unequal_drops_or_late_count_never_pass(self):
        for i, count in [(6, 552), (7, 552), (7, 501), (11, 553), (12, 553), (17, 553),
                         (18, 555), (21, 553), (22, 555)]:
            values = COUNTS.copy()
            values[i] = count
            with self.subTest(i=i, count=count), self.assertRaises(ValueError):
                self.collect(values)
            self.assertNotIn("status", self.state)
        with self.assertRaises(ValueError):
            self.collect(PREFIX + [554]*6 + [555]*9)
        self.assertNotIn("status", self.state)

    def test_source_edits_and_missing_positions_never_pass(self):
        for page, back in [(7, False), (8, False), (7, True), (8, True), (1, True)]:
            for change in [lambda batch: batch.pop(), lambda batch: batch.reverse(),
                           lambda batch: batch[3].update(ATTACHMENTNAME="changed.pdf"),
                           lambda batch: batch[1].update(NEWSID="unseen"),
                           lambda batch: batch[2].update(UNCATALOGUED_FIELD=1)]:
                def modify(n, backward, batch):
                    if (n, backward) == (page, back):
                        change(batch)
                with self.subTest(page=page, backward=back, change=change), self.assertRaises(ValueError):
                    self.collect(COUNTS, mutate=modify)
                self.assertNotIn("status", self.state)

    def test_ambiguous_boundary_and_duplicate_identity_are_held(self):
        for change in [lambda x: x[0].update(DissemDT=x[1]["DissemDT"]),
                       lambda x: x[-1].update(NEWSID=" SYNTHETIC-3 "),
                       lambda x: x[0].update(NEWS_DT="2025-01-09")]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.collect(COUNTS, edit_rows=change)
            self.assertNotIn("status", self.state)
