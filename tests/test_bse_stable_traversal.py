"""Offline regression tests. No exchange traffic, schedules or real filings."""
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

from titan.ingest import bse_data as bse


class StableTraversal(TestCase):
    def run_example(self, size=125, edit=None):
        date = "2025-03-17"
        rows = [dict(NEWSID=f"sample-{i}", SCRIP_CD=123456, NEWS_DT=date, NEWSSUB="Notice",
                     ATTACHMENTNAME=f"sample-{i}.pdf", RN=1, TotalPageCnt=(size + 49)//50)
                for i in range(size)]
        self.visited, self.state = [], {}
        def visit(tab, begin, end, dest, record, n, label, *, backward):
            self.visited.append(n)
            record.setdefault("expected_rows", size)
            batch = [row.copy() for row in rows[(n-1)*50:n*50]]
            if edit:
                edit(n, "recheck" in label, batch)
            return {"Table": batch}
        with TemporaryDirectory() as tmp, patch.object(bse, "announcement_ui_response", side_effect=visit):
            return bse.announcement_day(Mock(), date, Path(tmp), self.state)

    def test_same_first_page_ids_cannot_conceal_material_edits(self):
        for field in ("ATTACHMENTNAME", "SCRIP_CD", "NEWS_DT", "DissemDT", "CRITICALNEWS",
                      "NEWSSUB", "HEADLINE", "MORE", "News_submission_dt", "CATEGORYNAME"):
            for n, size in ((1, 2), (1, 125), (2, 125)):
                with self.subTest(field=field, page=n, size=size):
                    def edit(page, backward, rows):
                        if page == n and backward:
                            rows[0][field] = "changed"
                    with self.assertRaises(ValueError):
                        self.run_example(size, edit)
                    self.assertNotIn("status", self.state)
                    self.assertEqual(self.visited, [1, 1] if size == 2 else [1, 2, 3, 2, 1])

    def test_missing_replaced_and_reordered_interior_rows_are_held(self):
        for mutate in (lambda rows: rows.pop(), lambda rows: rows.reverse(),
                       lambda rows: rows[0].update(NEWSID="replacement")):
            def edit(page, backward, rows):
                if page == 2 and backward:
                    mutate(rows)
            with self.assertRaises(ValueError):
                self.run_example(125, edit)
            self.assertEqual(self.visited, [1, 2, 3, 2, 1])

    def test_duplicate_id_case_alias_held(self):
        def edit(page, backward, rows):
            if page == 2:
                rows[0]["NEWSID"] = " SAMPLE-0 "
        with self.assertRaises(ValueError):
            self.run_example(125, edit)

    def test_nonmaterial_display_changes_and_zero_use_existing_traversal(self):
        def edit(page, backward, rows):
            if backward and rows:
                rows[0].update(RN=7, TotalPageCnt=99, OLD=0, TimeDiff="00:01:00")
        for size, visited in ((0, [1, 1]), (1, [1, 1]), (50, [1, 1]), (100, [1, 2, 1]),
                              (125, [1, 2, 3, 2, 1]), (150, [1, 2, 3, 2, 1])):
            with self.subTest(size=size):
                self.assertEqual(len(self.run_example(size, edit)), size)
                self.assertEqual(self.visited, visited)
                self.assertTrue(self.state["pagination_stable"])
