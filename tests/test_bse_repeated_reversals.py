"""Synthetic announcement pages only. No requests or browser use."""
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, call, patch

from titan.ingest import bse_data as bse


DAY = "2025-04-15"
START = [624, 625, 624, 625, 623]
COUNTS = START + [625] * 20


class RepeatedReversals(TestCase):
    def run_case(self, counts, *, edit=None, rows_edit=None):
        self.visited, self.state, self.browser = [], {}, Mock()
        stamp = datetime.fromisoformat(DAY + "T16:15:00")
        self.rows = [
            dict(NEWSID=f"fixture-{i}", NEWS_DT=DAY, SCRIP_CD="123456",
                 DissemDT=(stamp - timedelta(seconds=i)).isoformat(),
                 ATTACHMENTNAME=f"fixture-{i}.pdf")
            for i in range(max(counts))
        ]
        if rows_edit:
            rows_edit(self.rows)

        def read(tab, start, end, dest, state, n, label, *, backward):
            if len(self.visited) == len(counts):
                raise ValueError("No further saved response")
            count = counts[len(self.visited)]
            self.visited.append(n)
            expected = state.setdefault("expected_rows", count)
            bse.observe_announcement_count(state, n, backward, count, expected)
            at = (n - 1) * 50 + len(self.rows) - count
            batch = [r.copy() for r in self.rows[at:at + 50]]
            if edit:
                edit(n, backward, batch)
            return {"Table": batch}

        with TemporaryDirectory() as tmp, patch.object(bse, "announcement_ui_response", side_effect=read):
            return bse.announcement_day(self.browser, DAY, Path(tmp), self.state)

    def test_complete_sequence_exact_visits_and_pacing(self):
        for counts in (COUNTS, START + [625, 623] + [625] * 18,
                       START + [625] * 12 + [624] + [625] * 7,
                       START + [625] * 8 + [626] * 12,
                       START + [626] * 20):
            with self.subTest(counts=counts):
                actual = self.run_case(counts)
                self.assertEqual(actual, self.rows)
                self.assertEqual(self.visited, list(range(1, 14)) + list(range(12, 0, -1)))
                self.assertEqual(self.browser.wait_for_timeout.call_args_list,
                                 [call(bse.BSE_PACING_MS)] * 24)
                self.assertEqual(self.state["expected_rows"], max(counts))
                self.assertEqual(self.state["captured_unique_rows"], max(counts))
                self.assertEqual(self.state["additional_reversals"][0],
                                 dict(page=5, backward=False, before=625, observed=623))
                self.assertEqual(self.state["status"], "VALIDATED_DATED_RECORDS")
                self.assertFalse(self.state["pagination_stable"])
                self.assertTrue(self.state["mixed_count_verified"])

    def test_five_saved_pages_cannot_establish_coverage(self):
        with self.assertRaisesRegex(ValueError, "No further saved response"):
            self.run_case(START)
        self.assertEqual(self.visited, [1, 2, 3, 4, 5])
        self.assertEqual(self.state["captured_unique_rows"], 248)
        self.assertEqual(self.state["duplicate_records"], 2)
        self.assertEqual(self.state["expected_rows"], 625)
        self.assertNotIn("status", self.state)

    def test_missing_pages_and_conflicting_facts_never_pass(self):
        for page, back in ((2, False), (3, True), (5, False), (5, True), (1, True)):
            for mutate in (lambda v: v.pop(), lambda v: v.reverse(),
                           lambda v: v[5].update(ATTACHMENTNAME="edited.pdf"),
                           lambda v: v[5].update(UNRECOGNIZED_FIELD="changed"),
                           lambda v: v[5].update(NEWSID="edited")):
                def edit(n, backward, batch):
                    if n == page and backward == back:
                        mutate(batch)
                with self.subTest(page=page, back=back, mutate=mutate):
                    with self.assertRaises(ValueError):
                        self.run_case(COUNTS, edit=edit)
                    self.assertNotIn("status", self.state)

    def test_equal_position_gap_across_both_directions_is_held(self):
        # The same displaced fifth page on the outward and return legs
        # leaves two unobserved positions, even with a confirmed final total.
        counts = COUNTS.copy()
        counts[-5] = 623
        with self.assertRaisesRegex(ValueError, "Unobserved announcement position"):
            self.run_case(counts)
        self.assertNotIn("status", self.state)

    def test_unsafe_shifts_and_incomplete_turn_are_held(self):
        for index, count in ((4, 622), (5, 624), (6, 651), (12, 624),
                             (-2, 624), (-2, 626), (-1, 626), (-1, 623)):
            with self.subTest(index=index, count=count):
                counts = COUNTS.copy()
                counts[index] = count
                with self.assertRaises(ValueError):
                    self.run_case(counts)
                self.assertNotIn("status", self.state)
        for index in (0, 1):
            def tie(rows):
                rows[index]["DissemDT"] = rows[index + 1]["DissemDT"]
            with self.assertRaises(ValueError):
                self.run_case(COUNTS, rows_edit=tie)
        with self.assertRaises(ValueError):
            self.run_case(COUNTS, edit=lambda n, back, rows: rows.pop() if n == 13 else None)

    def test_duplicate_id_date_time_and_code_at_pivot_are_held(self):
        for key, value in (("NEWSID", " FIXTURE-3 "), ("SCRIP_CD", "abcd"),
                           ("NEWS_DT", "2025-04-14"), ("DissemDT", None),
                           ("DissemDT", DAY + "T16:20:00")):
            with self.subTest(key=key, value=value):
                with self.assertRaises(ValueError):
                    self.run_case(COUNTS, rows_edit=lambda rows: rows[-1].update({key:value}))
                self.assertNotIn("status", self.state)
