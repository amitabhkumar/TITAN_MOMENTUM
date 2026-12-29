"""Generated browser receipts. The tests use no live pages or private records."""
from datetime import datetime, timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import MagicMock, Mock, call, patch

from titan.ingest import bse_data as bse


DAY = "2025-01-14"
UI = "https://www.bseindia.com/corporates/ann"
API = ("https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w?pageno={}"
       "&strCat=-1&strPrevDate=20250114&strScrip=&strSearch=P&strToDate=20250114&strType=C&subcategory=-1")
PATH = [463]*10 + [464]*4 + [465] + [464]*2 + [465]*2


class ReturnLag(TestCase):
    def replay(self, counts=PATH, *, edit=None, tweak=None, denial=None, tamper=False):
        self.tab, self.state, self.visits = Mock(), {}, []
        start = datetime.fromisoformat(DAY+"T12:00:00")
        self.rows = []
        for i in range(max(counts)):
            when = start+timedelta(seconds={0:41, 1:29}.get(i, -i))
            self.rows.append(dict(NEWSID=f"fixture-{i}", SCRIP_CD=123456,
                                  NEWS_DT=when.isoformat(), DissemDT=when.isoformat(),
                                  ATTACHMENTNAME=f"fictional-{i}.pdf"))
        if tweak:
            tweak(self.rows)

        def receive(matches, timeout):
            i = len(self.visits)
            if i >= len(counts):
                raise ValueError("End of input")
            page = i+1 if i < 10 else 19-i
            self.visits.append(page)
            count = counts[i]
            offset = 50*(page-1)+len(self.rows)-count
            batch = [row.copy() for row in self.rows[offset:offset+50]]
            if edit:
                edit(i, batch)
            doc = dict(Table=batch, Table1=[dict(ROWCNT=count)])
            response = Mock(status=403 if i == denial else 200, url=API.format(page))
            response.body.return_value = json.dumps(doc).encode()
            self.assertTrue(matches(response))
            ctx = MagicMock()
            ctx.__enter__.return_value.value = response
            return ctx

        def now():
            return (start + timedelta(seconds=3*(len(self.visits)-1))).replace(tzinfo=bse.IST).isoformat()

        original = bse._verify_deferred_pages

        def check(folder, target, state, batches):
            if tamper:
                (folder / state["requests"][15]["file"]).write_bytes(b"changed")
            return original(folder, target, state, batches)

        self.tab.expect_response.side_effect = receive
        dom = dict(url=UI, text="Announcements")
        with TemporaryDirectory() as tmp, patch.object(bse, "now", side_effect=now), \
             patch.object(bse, "snapshot_page", return_value=dom), \
             patch.object(bse, "_verify_deferred_pages", side_effect=check):
            return bse.announcement_day(self.tab, DAY, Path(tmp), self.state)

    def held(self, *args, **kwargs):
        with self.assertRaises(ValueError):
            self.replay(*args, **kwargs)
        self.assertNotIn("status", self.state)
        self.assertNotIn("return_lag_evidence", self.state)
        self.assertLessEqual(len(self.visits), 19)

    def test_exact_lag_with_independent_witnesses(self):
        for counts in (PATH, PATH[:15]+[465,464,465,465]):
            with self.subTest(counts=counts):
                self.assertEqual(self.replay(counts), self.rows)
                self.assertEqual(self.visits, list(range(1,11)) + list(range(9,0,-1)))
                self.assertEqual(self.tab.wait_for_timeout.call_args_list, [call(bse.BSE_PACING_MS)]*18)
                self.assertEqual(self.state["observed_counts"], counts)
                self.assertEqual(self.state["status"], "VALIDATED_DATED_RECORDS")
                self.assertFalse(self.state["pagination_stable"])
                self.assertFalse(self.state["complete_stable_return"])
                proof = self.state["return_lag_evidence"]
                self.assertEqual(proof["announcement"], self.rows[0]["NEWSID"])
                self.assertEqual(proof["high_pages"], [19-i for i in range(14,19) if counts[i]==465])
                self.assertEqual(proof["lag_pages"], [19-i for i in range(14,19) if counts[i]==464])
                self.assertEqual(proof["outward_positions_checked"], 299)

    def test_missing_anchor_multiple_shifts_or_inconsistent_clocks_hold(self):
        for values in (PATH[:-1], PATH[:-2]+[464,465], PATH[:-1]+[464],
                       PATH[:14]+[464]*3+[465]*2,
                       PATH[:12]+[463]+PATH[13:], PATH[:15]+[463]+PATH[16:],
                       PATH[:13]+[465,464,465,464,465,465]):
            with self.subTest(values=values):
                self.held(values)
        for i, when in [(0,"12:00:39"), (0,"12:00:43"), (1,"12:00:31"), (2,"12:00:01")]:
            with self.subTest(i=i, when=when):
                self.held(tweak=lambda x: x[i].update(DissemDT=DAY+"T"+when, NEWS_DT=DAY+"T"+when))
        for wrong in (DAY, DAY+"T12:00:45", DAY+"T12:00:42+05:30"):
            self.held(tweak=lambda x: x[0].update(NEWS_DT=wrong))

    def test_no_access_error_edit_or_missing_witness_can_pass(self):
        self.held(denial=15)
        self.assertEqual(len(self.visits),16)
        self.held(tamper=True)
        for k in (0, 12, 14, 15, 16, 17, 18):
            for mutator in (lambda b: b.pop(), lambda b: b.reverse(),
                            lambda b: b[25].update(UNKNOWN="changed")):
                with self.subTest(k=k, mutator=mutator):
                    self.held(edit=lambda i,b: mutator(b) if i==k else None)
        # A drop on outward page 4 leaves one position supported only on
        # the backward leg. The total and every other fact still reconcile.
        self.held(PATH[:3]+[462]+PATH[4:])
