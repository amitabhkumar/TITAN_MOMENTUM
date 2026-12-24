"""Synthetic fixtures only."""
from unittest import TestCase
from datetime import date, datetime, timedelta
from types import SimpleNamespace as Obj
from copy import deepcopy
from titan.pipeline.assessment_workflow import technical_queue
from titan.pipeline.route_audit import inspect_listing, valid_price
from titan.pipeline.scan_validation import Quote, reference
from titan.pipeline.evidence_intake import discovery_floor

DAY = "2024-04-04"
KEY = "IN0000000001"


class TechnicalTests(TestCase):
    def setUp(self):
        sec = dict(exchange="BSE", ticker="000001", series="A", isin=KEY)
        item = dict(event_id="x", decision_id="d", source_record_id="x", security=dict(sec),
                    source="BSE official EOD BhavCopy")
        self.v = dict(sec, signal_session=DAY, close=109, previous_close=100,
                      volume=500, rvol20=2.5, rvol20_status="Available", prior_sessions=20,
                      history_end="2024-04-03", adjustment_verified=True,
                      breakout_20d=True, prior_high_20d=104)
        self.obs = dict(signal_id="x", triggers=["breakout_20d"], evidence=self.v)
        self.payload = dict(momentum_scan=dict(signal_session=DAY, observed_at=DAY+"T21:00:00+05:30",
                            observations=[self.obs]), triage_summary=dict(pending_items=[item]),
                            market_context=dict(indices_snapshot={"NIFTY 50":dict(price_session_date=DAY, change_pct=1)}))

    def test_preserve_original_and_show_extension(self):
        before = deepcopy(self.payload)
        result = technical_queue(self.payload)
        self.assertEqual(result["counts"], {"Assessed": 1})
        self.assertTrue(result["rows"][0]["extension_review"])
        self.assertFalse(result["rows"][0]["trade_clearance"])
        self.assertEqual(self.payload, before)

    def test_independent_guards(self):
        for field, bad in (("isin", "IN0000000002"), ("prior_high_20d", 115),
                           ("adjustment_verified", False), ("volume", 0),
                           ("history_end", DAY), ("rvol20", float("nan"))):
            with self.subTest(field=field):
                d = deepcopy(self.payload)
                d["momentum_scan"]["observations"][0]["evidence"][field] = bad
                self.assertEqual(technical_queue(d)["counts"], {"Pending": 1})

    def test_duplicate_and_missing(self):
        self.payload["momentum_scan"]["observations"] = [self.obs]*2
        self.assertEqual(technical_queue(self.payload)["counts"], {"Pending": 1})
        self.payload["momentum_scan"]["observations"] = []
        self.assertEqual(technical_queue(self.payload)["counts"], {"Pending": 1})

    def test_wrong_index_day(self):
        self.payload["market_context"]["indices_snapshot"]["NIFTY 50"]["price_session_date"]="2024-04-03"
        self.assertEqual(technical_queue(self.payload)["counts"], {"Pending": 1})

    def test_wrong_peer(self):
        c = dict(identity=["BSE","000001","A",KEY], move=9, hold=[], session=DAY, peer_set=[dict(isin=KEY)])
        self.assertEqual(technical_queue(self.payload, {"x":c})["counts"], {"Pending": 1})


class RouteTests(TestCase):
    def setUp(self):
        d = date.fromisoformat(DAY)
        self.bars = [Quote(d, 110., 1000, 203, 112., 109., 100.),
                     Quote(d-timedelta(days=1), 100., 500, 100, 102., 95., 99.)]
        self.row = Obj(**reference(self.bars), adjustment_verified=True)

    def test_independent_close(self):
        out = inspect_listing(self.bars, self.row, {}, [])
        self.assertTrue(valid_price(out["1"], self.row))
        self.assertNotIn("4", out)
        out["1"]["change_pct"] = 44
        self.assertFalse(valid_price(out["1"], self.row))

    def test_no_stale_close(self):
        for x in (0, None, 95):
            bars = [self.bars[0]._replace(previous=x), self.bars[1]]
            self.assertNotIn("1", inspect_listing(bars, self.row, {}, []))

    def test_no_debut_reference(self):
        bars = self.bars[:1]
        row = Obj(**reference(bars), adjustment_verified=True)
        self.assertNotIn("1", inspect_listing(bars, row, {}, []))

    def test_floors(self):
        start = datetime.fromisoformat(DAY+"T16:00:00+05:30")
        q = dict(kind="Ownership",source="2024-04-03/bulk_deals/5|2024-04-03/block_deals/1",isin=KEY)
        self.assertEqual(discovery_floor(q, start, []).isoformat(), "2024-04-03T00:00:00+05:30")
        for source in ("2030-01-01/bulk_deals/8", "2024-02-31/block_deals/1", "2024-02-10/name/1"):
            self.assertEqual(discovery_floor(dict(q,source=source), start, []), start)
        issuer = dict(q, kind="Issuer",source="event")
        r = dict(isin=KEY,news="event",public=start-timedelta(days=1))
        self.assertEqual(discovery_floor(issuer, start, [r]), r["public"])
        self.assertEqual(discovery_floor(issuer, start, [dict(r,isin="IN0000000002")]), start)
