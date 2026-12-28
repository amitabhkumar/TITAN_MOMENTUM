"""Synthetic saved-page fixtures only. Never invoke a browser or request an exchange URL."""
from copy import deepcopy
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, mock

from titan.ingest import bse_data as bse

DAY = "2025-09-04"


class Announcements(TestCase):
    def setUp(self):
        start = datetime.fromisoformat(DAY+"T17:30:00")
        self.rows = [dict(NEWSID=str(i), SCRIP_CD="123456", NEWS_DT=DAY,
                          DissemDT=(start-timedelta(seconds=i)).isoformat()) for i in range(163)]
        self.pages = [(163, self.rows[i:i+50]) for i in range(0, 163, 50)]

    def test_single_observation_with_complete_return(self):
        for shifted in (False, True):
            with self.subTest(shifted=shifted), TemporaryDirectory() as path:
                visited = []
                page = mock.Mock()
                def observe(page, start, end, dest, result, n, label, *, backward):
                    visited.append(n)
                    second = not backward and n == 2
                    total = 162 if second else 163
                    goal = result.setdefault("expected_rows", total)
                    bse.observe_announcement_count(result, n, backward, total, goal)
                    return {"Table":self.rows[51:101] if shifted and second else self.pages[n-1][1]}
                status = {}
                with mock.patch.object(bse, "announcement_ui_response", side_effect=observe):
                    result = bse.announcement_day(page, DAY, Path(path), status)
                self.assertEqual(result, self.rows)
                self.assertEqual(status["expected_rows"], 163)
                self.assertEqual(status["captured_unique_rows"], 163)
                self.assertFalse(status["pagination_stable"])
                self.assertEqual(visited, [1,2,3,4,3,2,1])
                self.assertEqual(page.wait_for_timeout.call_args_list, [mock.call(bse.BSE_PACING_MS)]*6)

    def test_incomplete_capture_never_reaches_publication(self):
        from titan.pipeline.filing_publication import scope
        for state in ("FAILED", "PARTIAL", "UNVERIFIED"):
            with self.subTest(state=state):
                # Missing acquisition must never have the effect of an official zero.
                data = dict(status=state, source_rows=0, excluded_unknown_time=0,
                            excluded_after_cutoff=0, public_by_cutoff=0)
                doc = dict(incoming_evidence=dict(bse_announcements=dict(
                    acquisition=data, rows=[], total_raw=0, total_unique=0)))
                with self.assertRaisesRegex(ValueError, "unverified announcement coverage"):
                    scope(doc)
                data["status"] = "VERIFIED_ZERO"
                self.assertEqual(scope(doc), {})

    def test_persistent_or_repeated_change(self):
        for n, total, backwards in [(3,162,False), (3,164,False), (2,162,True), (1,162,True)]:
            state = dict(expected_rows=163,first_page_rows=50)
            bse.observe_announcement_count(state,2,False,162,163)
            with self.assertRaises(ValueError):
                bse.observe_announcement_count(state,n,backwards,total,163)

    def test_unsupported_boundary(self):
        for count, expected in [(100,101),(150,151),(160,163)]:
            with self.assertRaises(ValueError):
                bse.observe_announcement_count(dict(first_page_rows=50),2,False,count,expected)

    def test_no_inferred_records(self):
        for variant in ("changed","missing","duplicate","date","order","turn","wrong_total","partial","lost"):
            with self.subTest(variant=variant), self.assertRaises(ValueError):
                back = deepcopy(self.pages)
                fwd = deepcopy(self.pages)
                if variant == "changed":
                    back[1][1][1]["title"] = "amended"
                elif variant == "missing":
                    back[0][1].pop()
                elif variant == "duplicate":
                    back[1][1][0]["NEWSID"] = "0"
                elif variant == "date":
                    back[2][1][2]["NEWS_DT"] = "2025-09-03"
                elif variant == "order":
                    back[0][1].reverse()
                elif variant == "turn":
                    back[-1][1][0]["title"] = "amended"
                elif variant == "wrong_total":
                    back[2] = (162, back[2][1])
                elif variant == "partial":
                    back.pop()
                else:
                    fwd[1][1][17]["NEWSID"] = "missing-on-return"
                bse.verify_lower_count(fwd,back,DAY)

    def test_unchanged_growth_path(self):
        state = dict(first_page_rows=50)
        bse.observe_announcement_count(state,2,False,163,162)
        self.assertEqual(state["expected_rows"],163)
        original = [(162,self.rows[1:51])] + self.pages[1:]
        self.assertEqual(bse.verify_announcement_growth(original,self.pages,DAY),self.rows)


class DealSelection(TestCase):
    def test_select_before_dates(self):
        for resets in (False,True):
            page = mock.Mock()
            items = {k:mock.Mock() for k in ("#SelectDeal","#checkId","#from","#to")}
            page.locator.side_effect = items.__getitem__
            selected = items["#SelectDeal"]
            selected.input_value.side_effect = ["1","2"]
            items["#checkId"].is_checked.side_effect = [True, not resets]
            for key in ("#from","#to"):
                items[key].input_value.return_value="04/09/2025"
            steps = []
            selected.select_option.side_effect = lambda x:steps.append(x)
            def fill(page,target):
                steps.append("fill")
                return ["from","to"]
            with mock.patch.object(bse,"fill_dates",side_effect=fill), mock.patch.object(
                    bse,"submit",side_effect=lambda page:steps.append("submit")):
                if resets:
                    with self.assertRaisesRegex(ValueError,"Unverified"):
                        bse.select_deals(page,DAY,{})
                else:
                    bse.select_deals(page,DAY,{})
            self.assertEqual(steps, ["1","fill","submit","2","fill"] + ([] if resets else ["submit"]))
