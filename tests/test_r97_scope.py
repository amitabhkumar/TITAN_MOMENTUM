"""No real security or case data."""
from datetime import date, timedelta
from unittest import TestCase
from types import SimpleNamespace as Obj
from titan.pipeline.scan_validation import Quote, reference
from titan.pipeline.route_audit import inspect_listing
from titan.pipeline.route_scope import market_scope, issuer_only
from titan.pipeline.reference_refresh import route_controls
from titan.pipeline.research_packet import review_packet


def fixture():
    day = "2025-05-12"
    rows = {"NSE/ABC/EQ/IN0000000001": {"1": dict(close=102, prior_close=100,
            prior_session="2025-05-09", change_pct=2)}}
    proof = dict(status="Measured", universe=2, session=day, all_keys=True, fingerprint="b"*64,
                 measurements=rows, checked={"1":1})
    val = dict(signal_session=day, supplied=2, expected_primary=2, verified=2, route_checks=proof)
    return dict(signal_session=day, listing_count=2, validation=val)


class Measurements(TestCase):
    def setUp(self):
        self.bars = [Quote(date(2025,5,12)-timedelta(days=n),50.,100,30,52.,48.,50.) for n in range(51)]
        self.row = Obj(**reference(self.bars), adjustment_verified=True)
        self.turnover = {b.day:5000. for b in self.bars}

    def observe(self):
        return set(inspect_listing(self.bars,self.row,self.turnover,[]))

    def test_bad_delivery_is_local(self):
        self.row.delivery_pct = 44
        self.assertEqual(self.observe(), {"1", "2", "structure"})

    def test_bad_volume_history_is_local(self):
        self.row.rvol20 = 13
        self.assertEqual(self.observe(), {"1","3","structure"})

    def test_structure_is_independent(self):
        self.row.ma50 = 1.
        self.assertEqual(self.observe(), {"1","2","3"})

    def test_quarantine_underlying_close(self):
        self.row.close = 90.
        self.assertFalse(self.observe())

    def test_adjustment_hold(self):
        self.row.adjustment_verified = False
        self.assertFalse(self.observe())

    def test_short_history_never_annual(self):
        self.assertEqual(self.observe(), {"1","2","3","structure"})

    def test_population_includes_unmeasured(self):
        x = market_scope(fixture())
        self.assertEqual(x["1"]["outstanding"],1)
        self.assertEqual(x["2"]["outstanding"],2)

    def test_count_only_cannot_clear(self):
        src = fixture()
        src["validation"]["route_checks"]["checked"]["1"] = 2
        self.assertIn("count_mismatch",market_scope(src)["1"]["issues"])

    def test_wrong_session(self):
        src = fixture()
        src["signal_session"] = "2025-05-13"
        self.assertIsNone(market_scope(src)["1"]["checked"])

    def test_mismatched_arithmetic_rejected(self):
        src = fixture()
        list(src["validation"]["route_checks"]["measurements"].values())[0]["1"]["change_pct"] = -25
        self.assertEqual(market_scope(src)["1"]["checked"], 0)

    def test_duplicate_identifier_held(self):
        src = fixture()
        rows = src["validation"]["route_checks"]["measurements"]
        rows["BSE/123457/A/IN0000000001"] = list(rows.values())[0]
        self.assertEqual(market_scope(src)["1"]["checked"],0)

    def test_held_issuer_cannot_become_price(self):
        v = issuer_only({"123456":dict(issuer="Demo",isin="IN0000000001",holds=["review_lifecycle"])})
        self.assertFalse(v["123456"]["price_join"])
        self.assertIsNone(v["123456"]["security_isin"])

    def test_separate_case_and_coverage(self):
        doc = dict(routes_coverage=[dict(route_id=5, status="Done", window="a", scope="all", source="b")],
                   disclosure_identity=dict(receipt={"verified":True}),
                   triage_summary=dict(pending_items=[dict(source="BSE_ANNOUNCEMENTS")]))
        g = route_controls(doc)
        self.assertEqual(g["coverage_pending"],8)
        self.assertEqual(g["pending_checks"],9)
        self.assertEqual(g["review_pending"],1)
        self.assertFalse(g["forecast_credit"])

    def test_research_reader_requires_external_pin(self):
        with self.assertRaises(ValueError):
            review_packet(None,session=None,mode=None,as_of=None,expected_run="t",
                          expected_hash=None,frozen_sha256=None)
