"""Synthetic windows only. No exchange fixtures or external access."""
from datetime import date, timedelta
from types import SimpleNamespace as Obj
from unittest import TestCase
import json

from titan.pipeline.route_audit import measure
from titan.pipeline.route_scope import market_scope
from titan.pipeline.scan_validation import Quote, reference, identity
from titan.pipeline.window_evidence import seal


def fixture(n=51, annual=False, **changes):
    day = date(2025, 5, 12)
    bars = [Quote(day-timedelta(days=i), 10., 100, 30, 11., 9., 10.) for i in range(n)]
    bars[0] = Quote(day, 15., 400, 60, 17., 14., 10.)
    data = dict(reference(bars), exchange="NSE", ticker="DEMO", series="EQ",
                isin="IN0000000001", adjustment_verified=True)
    data.update(changes)
    obj = Obj(**data, model_dump=lambda: data)
    key = identity(obj)
    dates = [b.day for b in bars]
    book = Obj(series={key: bars}, verified={key}, dates=dates, window=lambda k: bars)
    history = Obj(reference=book, reported_values={}, signal_session=str(day),
                  annual_dates=dates if annual else [])
    proof = measure(history, [obj])
    val = dict(signal_session=str(day), supplied=1, expected_primary=1,
               verified=1, route_checks=proof)
    return json.loads(json.dumps(dict(signal_session=str(day), listing_count=1, validation=val)))


def record(scan):
    return scan["validation"]["route_checks"]


class Windows(TestCase):
    def test_first_session(self):
        view = market_scope(fixture(1))
        self.assertEqual(view["1"]["checked"], 0)
        self.assertEqual(view["3"]["delivery_pct"]["checked"], 1)
        self.assertEqual(view["3"]["checked"], 0)
        self.assertEqual(view["4"]["ma20"]["checked"], 0)

    def test_no_turnover_fabricated(self):
        view = market_scope(fixture(21))["2"]
        self.assertEqual(view["checked"], 0)
        self.assertEqual(view["rvol20"]["by_exchange"], {"NSE": 1})

    def test_prior_excludes_signal_and_ma_includes_it(self):
        row = next(iter(record(fixture())["components"].values()))
        self.assertEqual(row, dict(rvol20=4, delivery_pct=15, ma20=10.25,
                                   ma50=10.1, range20=[9, 11], range50=[9, 11]))

    def test_boundaries(self):
        for n in (19, 20, 21, 49, 50, 51):
            view = market_scope(fixture(n))["4"]
            for width in (20, 50):
                self.assertEqual(view[f"ma{width}"]["checked"], int(n >= width))
                self.assertEqual(view[f"range{width}"]["checked"], int(n > width))
            self.assertEqual(view["checked"], 0)
            self.assertEqual(view["windows_20_50"]["checked"], int(n >= 51))

    def test_short_never_equates_to_annual(self):
        view = market_scope(fixture(51, annual=True))["4"]
        self.assertEqual(view["windows_20_50"]["by_exchange"], {"NSE": 1})
        self.assertEqual(view["shorter_window_checked"], 1)
        self.assertIn("unverified_annual_history", view["issues"])
        self.assertEqual(view["outstanding"], 1)

    def test_annual_requires_separate_proof(self):
        view = market_scope(fixture(365, annual=True))["4"]
        self.assertEqual(view["checked"], 1)
        self.assertEqual(view["required_window"], "52 weeks")

    def test_no_promotion_on_partial_match(self):
        view = market_scope(fixture(prior_high_50d=500., delivery_pct=99., rvol20=0.))
        self.assertEqual(view["4"]["range20"]["checked"], 1)
        self.assertEqual(view["4"]["range50"]["checked"], 0)
        self.assertEqual(view["4"]["shorter_window_checked"], 0)
        self.assertEqual(view["3"]["delivery_pct"]["checked"], 0)
        self.assertEqual(view["2"]["rvol20"]["checked"], 0)

    def test_adjustment_quarantine(self):
        self.assertEqual(record(fixture(adjustment_verified=False))["components"], {})

    def test_held_never_counted(self):
        scan = fixture()
        scan["validation"]["held"] = {next(iter(record(scan)["components"])): ["gap"]}
        self.assertEqual(market_scope(scan)["4"]["range20"]["checked"], 0)

    def test_corruption_or_stale_population(self):
        for field in ("components_sha256", "fingerprint"):
            scan = fixture()
            record(scan)[field] = "f"*64
            view = market_scope(scan)["4"]
            self.assertIn("unverified_components", view["issues"])
            self.assertNotIn("range20", view)

    def test_invalid_number_and_count(self):
        scan = fixture()
        proof = record(scan)
        next(iter(proof["components"].values()))["rvol20"] = True
        proof["components_sha256"] = seal(proof["session"], proof["fingerprint"], proof["components"])
        scan["metric_counts"] = {"rvol20": 1}
        view = market_scope(scan)["2"]["rvol20"]
        self.assertEqual(view["checked"], 0)
        self.assertIn("component_count_mismatch", view["issues"])

    def test_saved_record_and_missing_detail(self):
        scan = fixture()
        proof = record(scan)
        del proof["components"], proof["components_sha256"]
        scan["metric_counts"] = {"range20": 1}
        self.assertNotIn("range20", market_scope(scan)["4"])
        scan["verified_rvol20_by_listing"] = {next(iter(proof["measurements"])): 4.0}
        self.assertEqual(market_scope(scan)["2"]["rvol20"]["checked"], 1)
        self.assertEqual(market_scope(scan)["4"]["windows_20_50"]["checked"], 1)
        scan["verified_rvol20_by_listing"] = {"BSE/123456/A/IN0000000001": 4.0}
        self.assertIn("ambiguous_component_keys", market_scope(scan)["2"]["issues"])
