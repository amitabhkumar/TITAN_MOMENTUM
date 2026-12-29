"""Offline tests. Every announcement, timestamp and page is synthetic."""
from datetime import datetime, timedelta
from pathlib import Path
from unittest import TestCase
from unittest.mock import call, Mock, patch

from titan.ingest import bse_data as bse

DAY = "2025-06-05"
FORWARD = [413, 414, 414] + [415]*6
RETURN = [415, 416, 416, 417, 417, 418, 418, 418]
ROLLING = FORWARD + RETURN
LAG = [419, 418, 418, 419, 418] + [419]*12


class ChangingPrefix(TestCase):
    def collect(self, counts, *, edit=None, source=None, mutate=None):
        self.state, self.steps, self.browser = {}, [], Mock()
        origin = datetime.fromisoformat(DAY + "T15:15:00")
        retrieved = datetime.fromisoformat(DAY + "T16:30:00+05:30")
        self.rows = [
            dict(NEWSID=f"fixture-{i}", NEWS_DT=DAY, SCRIP_CD=123456,
                 DissemDT=(origin-timedelta(seconds=i)).isoformat(),
                 ATTACHMENTNAME=f"fictional-{i}.pdf")
            for i in range(max(counts))
        ]
        if source:
            source(self.rows)

        def read(tab, first, end, dest, state, n, label, *, backward):
            i = len(self.steps)
            if i == len(counts):
                raise ValueError("No further page available")
            self.steps.append((n, backward))
            count = counts[i]
            meta = dict(page_number=n, backward=backward, http_status=200, official_rows=count,
                        retrieved_at=(retrieved + timedelta(seconds=3*i)).isoformat())
            state["requests"].append(meta)
            bse.observe_announcement_count(state, n, backward, count, state.setdefault("expected_rows", count))
            start = 50*(n-1) + len(self.rows)-count
            rows = [v.copy() for v in self.rows[start:start+50]]
            if edit:
                edit(n, backward, rows)
            if mutate:
                mutate(i, state["requests"])
            return {"Table": rows}

        with patch.object(bse, "announcement_ui_response", side_effect=read), patch.object(bse, "write_blob"):
            return bse.announcement_day(self.browser, DAY, Path("unused"), self.state)

    def held(self, counts, **kwargs):
        with self.assertRaises(ValueError):
            self.collect(counts, **kwargs)
        self.assertNotIn("status", self.state)
        self.assertLessEqual(len(self.steps), len(counts))

    def test_intact_forward_and_return_all_facts_with_original_pacing(self):
        for counts in [ROLLING, [415]*9 + RETURN, LAG, [437, 436, 436] + [437]*14]:
            with self.subTest(counts=counts):
                self.assertEqual(self.collect(counts), self.rows)
                self.assertEqual(self.steps, [(n, False) for n in range(1, 10)] +
                                 [(n, True) for n in range(8, 0, -1)])
                self.assertEqual(self.browser.wait_for_timeout.call_args_list, [call(bse.BSE_PACING_MS)]*16)
                self.assertEqual([r["official_rows"] for r in self.state["requests"]], counts)
                self.assertEqual(self.state["status"], "VALIDATED_DATED_RECORDS")
                self.assertEqual(self.state["expected_rows"], max(counts))
                self.assertEqual(self.state["captured_unique_rows"], max(counts))
                self.assertTrue(self.state["mixed_count_verified"])
                self.assertFalse(self.state["pagination_stable"])

    def test_uncorroborated_or_truncated_movement_cannot_certify_a_day(self):
        for counts in (FORWARD + [415, 416, 417, 417, 418, 418, 418, 418],
                       FORWARD + [415, 416, 416, 417, 417, 417, 418, 418],
                       FORWARD + [415, 416, 416, 417, 417, 418, 418, 419],
                       FORWARD + [415, 416, 416, 415, 415, 418, 418, 418],
                       FORWARD + [416]*4 + [451]*4, ROLLING[:-1], ROLLING[:-5],
                       LAG[:8] + [418] + LAG[9:], LAG[:12] + [418] + LAG[13:],
                       LAG[:4] + [417] + LAG[5:], LAG[:-1]):
            with self.subTest(counts=counts):
                self.held(counts)

    def test_exact_source_and_position_required_in_both_directions(self):
        for counts in (LAG, ROLLING):
            for page, back in [(2, False), (3, False), (5, True), (1, True)]:
                for change in [lambda x: x.pop(), lambda x: x.reverse(),
                               lambda x: x[14].update(ATTACHMENTNAME="replaced.pdf"),
                               lambda x: x[11].update(UNEXPECTED="tampered")]:
                    def edit(n, direction, rows):
                        if (n, direction) == (page, back):
                            change(rows)
                    with self.subTest(page=page, back=back, counts=counts, change=change):
                        self.held(counts, edit=edit)

    def test_identity_time_order_and_boundary_ties_held(self):
        for counts in (LAG, ROLLING):
            for change in [lambda x: x[-1].update(NEWSID=" FIXTURE-2 "),
                           lambda x: x[-1].update(NEWSID="a/b"),
                           lambda x: x[-1].update(SCRIP_CD="invalid"),
                           lambda x: x[0].update(DissemDT=DAY + "T16:31:00"),
                           lambda x: x[-1].update(NEWS_DT="2025-06-04"),
                           lambda x: x[0].update(DissemDT=x[1]["DissemDT"]),
                           lambda x: x[24].update(DissemDT=x[1]["DissemDT"])]:
                with self.subTest(counts=counts, change=change):
                    self.held(counts, source=change)

    def test_each_observation_requires_its_own_valid_receipt(self):
        for counts in (LAG, ROLLING):
            for change in [lambda r: r.pop(), lambda r: r[-1].update(page_number=3),
                           lambda r: r[-1].update(backward=False),
                           lambda r: r[-1].update(official_rows=410),
                           lambda r: r[-1].update(http_status=403),
                           lambda r: r[-1].update(retrieved_at=r[-2]["retrieved_at"]),
                           lambda r: r[-1].update(retrieved_at=DAY+"T16:40:00")]:
                with self.subTest(counts=counts, change=change):
                    self.held(counts, mutate=lambda i, receipts: change(receipts) if i == 12 else None)
