"""Synthetic BSE UI observations. No browser, exchange or Drive calls."""
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch, call

from titan.ingest import bse_data as bse


DAY = "2025-03-18"
RISING = [214, 215, 216, 217, 217, 217, 218, 218, 218]
REVERSAL = [217, 218, 217, 218, 218, 218, 218, 218, 218]


class MixedCounts(TestCase):
    def run_case(self, counts, edit=None, change_source=None):
        start = datetime.fromisoformat(DAY + "T16:00:00")
        self.rows = [dict(NEWSID=f"notice-{i}", SCRIP_CD="123456", NEWS_DT=DAY,
                          DissemDT=(start-timedelta(seconds=i)).isoformat(),
                          ATTACHMENTNAME=f"sample-{i}.pdf") for i in range(max(counts))]
        if change_source:
            change_source(self.rows)
        self.state, self.visited, self.browser = {}, [], Mock()

        def observe(tab, begin, end, dest, state, n, label, *, backward):
            count = counts[len(self.visited)]
            self.visited.append(n)
            previous = state.setdefault("expected_rows", count)
            bse.observe_announcement_count(state, n, backward, count, previous)
            at = (n - 1) * 50 + max(counts) - count
            batch = [r.copy() for r in self.rows[at:at+50]]
            if edit:
                edit(n, backward, batch)
            return {"Table": batch}

        with TemporaryDirectory() as tmp, patch.object(bse, "announcement_ui_response", side_effect=observe):
            return bse.announcement_day(self.browser, DAY, Path(tmp), self.state)

    def test_same_navigation_and_complete_positional_proof(self):
        for counts in (RISING, REVERSAL):
            with self.subTest(counts=counts):
                actual = self.run_case(counts)
                self.assertEqual(actual, self.rows)
                self.assertEqual(self.visited, [1, 2, 3, 4, 5, 4, 3, 2, 1])
                self.assertEqual(self.browser.wait_for_timeout.call_args_list, [call(bse.BSE_PACING_MS)] * 8)
                self.assertEqual(self.state["expected_rows"], 218)
                self.assertEqual(self.state["captured_unique_rows"], 218)
                self.assertTrue(self.state["mixed_count_verified"])
                self.assertFalse(self.state["pagination_stable"])

    def test_late_growth_needs_two_interior_pages(self):
        with self.assertRaises(ValueError):
            self.run_case([125, 126, 126, 127, 127])
        with self.assertRaises(ValueError):
            self.run_case([175, 176, 176, 176, 176, 177, 177])

    def test_every_returned_fact_must_match(self):
        for counts in (RISING, REVERSAL):
            for change in (lambda rows: rows[0].update(ATTACHMENTNAME="substitute.pdf"),
                           lambda rows: rows[2].update(NEWSID="new"),
                           lambda rows: rows[3].update(AMENDMENT="unknown field"),
                           lambda rows: rows.pop(), lambda rows: rows.reverse()):
                with self.subTest(counts=counts, edit=change):
                    def edit(n, backward, rows):
                        if n == 2 and backward:
                            change(rows)
                    with self.assertRaises(ValueError):
                        self.run_case(counts, edit=edit)
                    self.assertNotIn("status", self.state)

    def test_missing_dates_ambiguity_order_identity_and_shift(self):
        for counts in (RISING, REVERSAL):
            for change in (lambda rows: rows[55].update(NEWS_DT="2025-03-17"),
                           lambda rows: rows[74].update(SCRIP_CD=""),
                           lambda rows: rows[56].update(NEWSID=" NOTICE-5 "),
                           lambda rows: rows[45].update(DissemDT=None),
                           lambda rows: rows[1].update(DissemDT=rows[0]["DissemDT"]),
                           lambda rows: rows.reverse()):
                with self.subTest(counts=counts, edit=change):
                    with self.assertRaises(ValueError):
                        self.run_case(counts, change_source=change)
                    self.assertNotIn("status", self.state)

    def test_persistent_or_unverified_change_still_held(self):
        for counts in ([217, 218, 217, 217, 217, 217, 217, 217, 217],
                       [217, 218, 217, 218, 218, 219, 219, 219, 219],
                       [217, 219, 218, 219, 219, 219, 219, 219, 219],
                       [217, 218, 218, 218, 218, 218, 218, 218, 219],
                       [217, 218, 218, 218, 218, 219, 220, 220, 220],
                       [248, 249, 249, 249, 249, 251, 251, 251, 251]):
            with self.subTest(counts=counts):
                with self.assertRaises(ValueError):
                    self.run_case(counts)
                self.assertNotIn("status", self.state)
                self.assertLessEqual(len(self.visited), len(counts))

    def test_display_only_changes_keep_facts_and_do_not_mask_edits(self):
        def display(n, backward, batch):
            for row in batch:
                row.update(RN=n, TimeDiff="00:00:01" if backward else "00:00:00", OLD=int(backward))

        def changed(n, backward, rows):
            display(n, backward, rows)
            if n == 2 and backward:
                rows[4]["ATTACHMENTNAME"] = "replaced.pdf"

        cases = (RISING, REVERSAL, [218] * 9, [217] + [218] * 8,
                 [217] * 6 + [218] * 3, [218, 217] + [218] * 7)
        for counts in cases:
            with self.subTest(counts=counts):
                verified = self.run_case(counts, edit=display)
                self.assertEqual(len(verified), 218)
                self.assertTrue(all("RN" in r and "TimeDiff" in r for r in verified))
                self.assertEqual([{k: r[k] for k in self.rows[0]} for r in verified], self.rows)
                with self.assertRaises(ValueError):
                    self.run_case(counts, edit=changed)
                self.assertNotIn("status", self.state)

    def test_same_total_does_not_hide_new_fields(self):
        def edit(n, backward, rows):
            if n == 2 and backward:
                rows[0]["AMENDMENT"] = "changed"
        with self.assertRaises(ValueError):
            self.run_case([218] * 9, edit=edit)

    def test_retain_raw_count_including_when_withheld(self):
        state = {"requests": [], "expected_rows": 215, "first_page_rows": 50}
        browser, response, event = Mock(), Mock(), Mock()
        response.body.return_value = b'{"Table":[],"Table1":[{"ROWCNT":210}]}'
        response.url = "https://api.bseindia.com/"
        response.status = 200
        event.value = response
        browser.expect_response.return_value = event
        event.__enter__ = Mock(return_value=event)
        event.__exit__ = Mock(return_value=False)
        with TemporaryDirectory() as tmp, patch.object(bse, "snapshot_page", return_value={}):
            with self.assertRaisesRegex(ValueError, "ROWCNT"):
                bse.announcement_ui_response(browser, DAY, DAY, Path(tmp), state, 2, "test")
        receipt, = state["requests"]
        self.assertEqual((receipt["official_rows"], receipt["page_number"], receipt["backward"]), (210, 2, False))
        self.assertEqual(state["expected_rows"], 215)
