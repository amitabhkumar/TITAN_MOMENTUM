from datetime import datetime
from types import SimpleNamespace as NS
import copy
import unittest

from titan.pipeline.coverage_window import research_window
from titan.pipeline.market_coverage import screened
from titan.pipeline.exchange_table import displayed, compare_table
from titan.pipeline.research_digest import coverage
from titan.schemas.sop_v3_models import RouteStatus


class SourceReview(unittest.TestCase):
    def test_tables_require_terminal_page_and_unique_codes(self):
        hdr = ["Code","Name","ISIN No"]
        pages = [dict(current=[str(n)], next=[n == 1], rows=[hdr, [str(n+500000),"ABC","1"]]) for n in (1,2)]
        self.assertEqual(len(displayed(pages, hdr, 1)), 2)
        for wrong in [pages[:1], pages[1:], pages[::-1], [pages[0],dict(pages[1], rows=pages[0]["rows"])],
                      [pages[0], dict(pages[1],rows=[hdr,["900999"]])]]:
            with self.assertRaises(ValueError):
                displayed(wrong, hdr, 1)

    def test_actions_are_not_deduplicated_by_date(self):
        a = ("500530","XYZ","23 Dec 2026","Stock  Split")
        b = (*a[:3],"Bonus")
        report = compare_table([a,b], [(*a[:3],"Stock Split"), b, b])
        self.assertEqual(report, dict(matched=2, current_only=[], prior_only=[b]))

    def test_incomplete_measurements_do_not_inflate_coverage(self):
        r = NS(adjustment_verified=True, rvol20=2., delivery_pct=35., ma20=1.)
        t = copy.copy(r)
        t.delivery_vs_20d_mean_ratio=1.1
        for k in ("ma50","prior_high_20d","prior_low_20d","prior_high_50d","prior_low_50d"):
            setattr(t, k, 1.)
        self.assertEqual(screened(NS(), NS(listings=[r,t])), {1:0, 2:2, 3:1, 4:1})
        t.adjustment_verified=False
        self.assertEqual(screened(NS(), NS(listings=[r,t])), {1:0, 2:1, 3:0, 4:0})

    def test_reference_only_cannot_create_complete_mover_route(self):
        day="2026-12-18"
        at=datetime.fromisoformat(day+"T20:55:00+05:30")
        proof={x:{"available_at":at.isoformat()} for x in ("NSE","BSE")}
        gate=NS(cutoff_time_ist=at.isoformat())
        data=NS(bse_announcement_evidence={}, momentum_by_listing={"one":1,"two":2},
                history_health=dict(signal_session=day, core_files_verified=True, receipts={day:proof}),
                build_market_mover_entries=lambda:[NS(isin="one")], universe=NS(unique_issuer_count=lambda:1),
                checked_routes={1}, nse_announcement_evidence={}, classification_gaps=[], classifications={},
                bse_announcements=[], nse_announcements=[], nse_deals=[], ca_events=[], price_load_errors=[])
        route=NS(route_id=1,route_name="Movers",scope="Two",status=RouteStatus.DONE)
        window=research_window(gate,data,[route],at,at)
        self.assertEqual(route.status,RouteStatus.PARTIAL)
        self.assertIn("1 of 2",route.source)
        route.status=RouteStatus.DONE
        scan=NS(listing_count=2, gaps=[],listings=[NS(isin=i, adjustment_verified=True) for i in ("one","two")])
        doc,marks=coverage(NS(momentum_scan=scan,routes_coverage=[route],scan_window=window),
                           data,{"from":at.isoformat()},None,None)
        self.assertIsNone(doc["eligible"])
        self.assertEqual(doc["routes"]["price_movers"]["screened"],1)
        self.assertEqual(marks[0]["observations"],1)
        self.assertEqual(marks[0]["status"],"Partial")
