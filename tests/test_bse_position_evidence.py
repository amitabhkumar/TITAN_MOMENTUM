"""Generated announcement evidence only. No exchange or browser access."""
from datetime import datetime, timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import call, MagicMock, Mock, patch

from titan.ingest import bse_data as bse


DAY = "2025-02-11"
FORWARD = [411, 410, 413, 412, 413, 411, 414, 414, 415]
STABLE = FORWARD + [415]*8
MIXED = FORWARD + [416, 416, 415, 415, 416, 417, 417, 417]
UI = "https://www.bseindia.com/corporates/ann"
API = ("https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w?pageno={}"
       "&strCat=-1&strPrevDate=20250211&strScrip=&strSearch=P&strToDate=20250211&strType=C&subcategory=-1")


class PositionEvidence(TestCase):
    def replay(self, counts, *, change=None, source=None, corrupt=None, blocked=False):
        self.page, self.state, self.visits = Mock(), {}, []
        opened = datetime.fromisoformat(DAY+"T16:15:00+05:30")
        release = datetime.fromisoformat(DAY+"T16:00:00")
        self.rows = [dict(NEWSID=f"synthetic-{i}", SCRIP_CD=123456, NEWS_DT=DAY,
                          ATTACHMENTNAME=f"synthetic-{i}.pdf",
                          DissemDT=(release-timedelta(seconds=i)).isoformat()) for i in range(max(counts))]
        if source:
            source(self.rows)
        pages = (counts[0]+49)//50

        def receive(matches, timeout):
            i = len(self.visits)
            if i >= len(counts):
                raise ValueError("End of retained evidence")
            n = i+1 if i<pages else 2*pages-i-1
            self.visits.append(n)
            count = counts[i]
            offset = (n-1)*50 + len(self.rows)-count
            batch = [x.copy() for x in self.rows[offset:offset+50]]
            if change:
                change(i, batch)
            response = Mock(status=200, url=API.format(n))
            response.body.return_value = json.dumps(dict(Table=batch, Table1=[dict(ROWCNT=count)])).encode()
            self.assertTrue(matches(response))
            ctx = MagicMock()
            ctx.__enter__.return_value.value = response
            return ctx

        self.page.expect_response.side_effect = receive
        def clock():
            return (opened+timedelta(seconds=len(self.visits)*3)).isoformat()
        with TemporaryDirectory() as tmp:
            dest = Path(tmp)
            original = bse._verify_deferred_pages
            def review(folder, target, state, batches):
                if corrupt:
                    corrupt(folder, state["requests"])
                return original(folder,target,state,batches)
            dom = dict(url=UI, text="Access denied" if blocked else "Announcements")
            with patch.object(bse, "now", side_effect=clock), patch.object(bse, "snapshot_page", return_value=dom), \
                 patch.object(bse, "_verify_deferred_pages", side_effect=review):
                return bse.announcement_day(self.page, DAY, dest, self.state)

    def held(self, *args, **kwargs):
        with self.assertRaises(ValueError):
            self.replay(*args, **kwargs)
        self.assertNotIn("status", self.state)

    def test_single_traversal_after_dip_then_growth_and_shifting_return(self):
        for counts in (STABLE, MIXED, FORWARD+[415,416,415,416,417,417,417,417]):
            with self.subTest(counts=counts):
                self.assertEqual(self.replay(counts), self.rows)
                self.assertEqual(self.visits, list(range(1,10))+list(range(8,0,-1)))
                self.assertEqual(self.page.wait_for_timeout.call_args_list,[call(bse.BSE_PACING_MS)]*16)
                self.assertEqual(self.state["observed_counts"], counts)
                self.assertEqual(self.state["complete_stable_return"], counts==STABLE)
                self.assertFalse(self.state["pagination_stable"])
                self.assertEqual(self.state["expected_rows"],max(counts))
                self.assertEqual(self.state["captured_unique_rows"],max(counts))
                self.assertEqual(self.state["status"],"VALIDATED_DATED_RECORDS")

    def test_truncated_growth_keeps_partial_checkpoint_only(self):
        with self.assertRaisesRegex(ValueError,"End of retained evidence"):
            self.replay(FORWARD[:3])
        self.assertEqual(self.visits,[1,2,3])
        self.assertEqual(self.state["captured_unique_rows"],147)
        self.assertEqual(self.state["duplicate_records"],3)
        self.assertEqual(self.state["expected_rows"],413)
        self.assertNotIn("status", self.state)

    def test_no_unseen_positions_uncorroborated_counts_or_extra_pages(self):
        for values in (MIXED[:-1], MIXED[:-1]+[418], FORWARD+[416]+[417]*7,
                       FORWARD[:-1]+[413]+[415]*8, FORWARD+[415]*4+[412]+[415]*3,
                       FORWARD[:4]+[451]+STABLE[5:], FORWARD[:4]+[400]+STABLE[5:]):
            with self.subTest(values=values):
                self.held(values)
                self.assertLessEqual(len(self.visits),17)

    def test_identity_time_and_original_source_content(self):
        for counts in (STABLE, MIXED):
            for change in (lambda x: x[-1].update(NEWSID=" SYNTHETIC-13 "),
                           lambda x: x[0].update(DissemDT=x[1]["DissemDT"]),
                           lambda x: x[0].update(DissemDT=DAY+"T16:17:00"),
                           lambda x: x[-1].update(NEWS_DT="2025-02-10"),
                           lambda x: x[1].update(SCRIP_CD="0000")):
                with self.subTest(counts=counts, change=change):
                    self.held(counts,source=change)
            for i in (1, 2, 11, 16):
                for action in (lambda b:b.pop(),lambda b:b.reverse(),
                               lambda b:b[11].update(UNKNOWN="altered")):
                    with self.subTest(counts=counts,i=i,action=action):
                        self.held(counts,change=lambda j,b: action(b) if i==j else None)

    def test_bad_byte_binding_permission_clock_or_location_never_passes(self):
        for incomplete in ({}, {"url": UI}, {"text": "Announcements"}, {"url": UI, "text": " "}):
            def missing_dom(folder, receipts):
                ref = receipts[0]["after_dom"]
                ref.update(bse.write_blob(folder, ref["file"], json.dumps(incomplete).encode()))
            with self.subTest(incomplete=incomplete):
                self.held(STABLE, corrupt=missing_dom)
        for action in (lambda f,r: (f/r[0]["file"]).write_bytes(b"changed"),
                       lambda f,r: (f/r[3]["after_dom"]["file"]).unlink(),
                       lambda f,r: r.pop(),
                       lambda f,r: r[2].update(official_rows=412),
                       lambda f,r: r[0].update(http_status=403),
                       lambda f,r: r[1].update(retrieved_at=r[0]["retrieved_at"]),
                       lambda f,r: r[7].update(url=API.format(8).replace("20250211","20250210")),
                       lambda f,r: r[3].update(url=API.format(4).replace("bseindia.com","example.org"))):
            with self.subTest(action=action):
                self.held(STABLE,corrupt=action)
        self.held(STABLE,blocked=True)
