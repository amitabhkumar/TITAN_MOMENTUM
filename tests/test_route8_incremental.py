"""Synthetic exchange and review receipts. No credentials, trading instructions or network calls."""
from datetime import date, timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from titan.features.market_metrics import DailyOhlcvBar
from titan.ingest.coverage import determine_report_completeness
from titan.pipeline import momentum, route8 as r, route8_state as state
from titan.pipeline.momentum_history import MomentumHistory, MomentumListing
from titan.pipeline.staged_loader import StagedSessionData
from titan.schemas.sop_v3_models import RouteCoverage, SecurityIdentifier
from titan.storage.eod_history import session_window

DAY = "2026-12-21"
IDS = ("INE001A01001", "INE002A01001", "INE003A01001", "INE004A01001")
PATH = ["A", "Example", "AA", "Chemicals", "AA1", "Chemicals", "AA11", "Example industry"]


def sessions(day):
    return [str(d) for d in session_window(date.fromisoformat(day))]


def listing(i, day):
    days = sessions(day)
    security = SecurityIdentifier(issuer_name="Sample "+i, ticker="T"+i[3:6], series="EQ", exchange="NSE", isin=i)
    def bar(d, c, v):
        return DailyOhlcvBar(session_date=d, open=c, high=c+1, low=c-1, close=c, volume=v, deliverable_qty=v//2)
    return MomentumListing(security, bar(day, 120+int(i[5]), 500), [bar(d, 100, 100) for d in days[50:0:-1]], 100, True)


class Integration(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.base = Path(folder.name)
        self.dir = self.base/"processed"
        self.dir.mkdir()
        doc = dict(snapshot="2026-12-18", scope="Retrospective research only",
                   evidence_recorded_IST="2026-12-18T23:32:45+05:30", paths={"AA11": PATH},
                   rows={i: dict(accepted_for_research=True, basic_code="AA11") for i in IDS})
        body = state.encode(doc)
        (self.dir/state.REFERENCE).write_bytes(body)
        for module in (state, r):
            p = patch.object(module, "REFERENCE_SHA", state.digest(body))
            p.start()
            self.addCleanup(p.stop)
        self.start(DAY)

    def start(self, day):
        self.day = day
        self.at = state.stamp(day+"T22:00:00+05:30")
        self.data = StagedSessionData(day, self.base/"staging"/"ingest-eod"/day)
        self.history = MomentumHistory(day, [listing(i,day) for i in IDS])
        self.routes = [RouteCoverage(route_id=k, route_name=str(k), workstream="SectorStructural", status="Done",
                                     scope="fixture", source="fixture", window=day) for k in range(1,10)]
        for offset in (0,1,3,5,20):
            d = sessions(day)[offset]
            dt = date.fromisoformat(d)
            folder = self.data.staging_dir.parent.parent/"ingest-eod"/d/"nse_market_data"
            folder.mkdir(parents=True, exist_ok=True)
            name = dt.strftime("ind_close_all_%d%m%Y.csv")
            raw = ("Index Name,Index Date,Closing Index Value\n" + "".join(
                f"{k},{dt:%d-%m-%Y},{1000+dt.toordinal()%100}\n" for k in (*r.BROAD, "NIFTY CHEMICALS"))).encode()
            (folder/name).write_bytes(raw)
            manifest = dict(finished_at=d+"T18:00:00+05:30", report_date=d, datasets=[
                dict(dataset="indices", file=name, status="VALIDATED_DATED_CSV", sha256=state.digest(raw))])
            (folder/"manifest.json").write_text(json.dumps(manifest))

    def run_scan(self, at=None, scheduled=None, extra=None):
        at = at or self.at
        with patch.object(momentum, "read_momentum_history", return_value=self.history), \
                patch.object(momentum, "compute_signal_day_metrics", wraps=momentum.compute_signal_day_metrics) as estimator:
            self.scan, pending = momentum.scan_momentum(self.data, cutoff=at, observed_at=at)
            self.assertEqual(estimator.call_count, len(self.history.listings))
        triage = SimpleNamespace(momentum_scan=self.scan, pending_items=pending+(extra or []))
        out = r.integrate(self.data, triage, self.routes, scheduled or at, at)
        self.assertTrue(all(t.status.value == "Done" for t in self.routes if t.route_id != 8))
        if "sha256" in out:
            path = self.dir/out["context_file"]
            self.assertEqual(state.digest(path.read_bytes()), out["sha256"])
            self.assertEqual(state.read(path), self.data.route8_packet)
        return out

    def review(self):
        self.assertEqual(self.run_scan()["status"],"Partial")
        end = self.at.isoformat()
        def receipt(k):
            return dict(url="https://example.org/"+k, sha256=state.digest(k.encode()), published=end, available=end)
        cues = {k: dict(receipt(k), scope=k, finding="Example assessment", continuous=True,
                        through=end, **{"from":self.day+"T00:00:00+05:30"}) for k in r.CUES}
        classifications = {i: dict(receipt(i), url="https://www.nseindia.com/fixture/"+i,
                                   isin=i, day=self.day, path=PATH, verified=True, exchange="NSE") for i in IDS}
        reviews = {i: dict(receipt("report"+i), key=row["key"], isin=i, day=self.day, decision="withhold",
                           reason="No comparable operating business", reopen_on="Next report")
                   for i,row in self.data.route8_packet["rows"].items()}
        return dict(day=self.day, as_of=end, retrospective_only=False, cues=cues, reviews=reviews,
                    classifications=classifications)

    def test_control_and_withholding(self):
        feed = self.review()
        state.write(self.dir/state.FEED, feed)
        s = self.run_scan()
        self.assertEqual(s["gaps"], [])
        self.assertEqual(s["status"],"Done")
        self.assertEqual(determine_report_completeness(self.routes,[SimpleNamespace(is_consequential=True)]).value,
                         "PRELIMINARY")

    def test_python_current_session_only(self):
        s = self.run_scan()
        self.assertEqual(s["status"],"Partial",s)
        self.assertEqual((s["missing"],s["operating_pending"]),(0,4))
        self.assertEqual(self.scan.metric_counts["ma50"],4)
        self.assertEqual(self.scan.listings[0].rvol20,5)
        self.assertEqual(self.scan.max_history,50)
        first = self.data.route8_packet["rows"]
        self.assertEqual(len(first),4)
        self.assertAlmostEqual(first[IDS[0]]["stock"]["20"],21)
        self.assertEqual(len(first[IDS[0]]["peers"]),3)
        self.assertAlmostEqual(first[IDS[0]]["peers"][IDS[1]]["excess_pp"]["1"],-1)
        self.assertEqual(self.run_scan()["sha256"],s["sha256"])
        self.data.session_date = "2026-12-22"
        self.data.staging_dir = self.base/"staging"/"ingest-morning"/"2026-12-22"
        self.assertEqual(self.run_scan(at=self.at+timedelta(hours=10))["day"],DAY)
        self.assertEqual(first,self.data.route8_packet["rows"])

    def test_roll_and_no_carry(self):
        feed = self.review()
        state.write(self.dir/state.FEED, feed)
        self.start("2026-12-22")
        self.assertEqual(sessions(self.day)[1:],sessions(DAY)[:-1])
        s = self.run_scan()
        self.assertEqual(s["work"]["price_date"],self.day)
        self.assertEqual(s["operating_pending"],4)
        self.assertEqual(self.data.route8_packet["reviews"],{})

    def test_review_invalidated_by_peer_correction(self):
        state.write(self.dir/state.FEED,self.review())
        self.history.listings[0].prior[-1].close = 100.5
        self.assertEqual(self.run_scan()["operating_pending"],4)

    def test_late_feed_and_regressive_clock(self):
        state.write(self.dir/state.FEED,self.review())
        full = self.run_scan()
        s = self.run_scan(self.at-timedelta(minutes=1),self.at)
        self.assertEqual(s["status"],"Partial")
        self.assertEqual(s["operating_pending"],4)
        self.assertNotEqual(s["context_file"],full["context_file"])
        self.assertEqual(state.digest((self.dir/state.CONTEXT).read_bytes()),full["sha256"])

    def test_no_self_or_dual_listing(self):
        self.history.listings.append(listing(IDS[0], DAY))
        self.assertEqual(self.run_scan()["missing"],1)
        for i, row in self.data.route8_packet["rows"].items():
            self.assertNotIn(i,row["peers"])
            self.assertNotIn(IDS[0],row["peers"])

    def test_quarantine_and_short_history(self):
        self.history.listings[0].adjustment_verified=False
        self.history.listings[1].prior=self.history.listings[1].prior[-6:]
        self.run_scan()
        packet=self.data.route8_packet
        self.assertNotIn(IDS[0],packet["rows"])
        self.assertNotIn("20",packet["rows"][IDS[1]]["stock"])
        self.assertTrue(packet["short_20"])

    def test_calendar_misalignment(self):
        self.history.listings[0].prior[-2].session_date = "2026-12-01"
        self.assertEqual(self.run_scan()["missing"],1)

    def test_corrupt_master(self):
        (self.dir/state.REFERENCE).write_bytes(b"{}")
        self.assertEqual(self.run_scan()["status"],"Unavailable")
        self.assertIsNone(self.data.route8_packet)

    def test_absent_master(self):
        (self.dir/state.REFERENCE).unlink()
        self.assertEqual(self.run_scan()["status"],"Unavailable")
        self.assertEqual(len(self.scan.listings),4)

    def test_future_reference(self):
        self.start("2026-12-18")
        self.assertEqual(self.run_scan()["status"],"Unavailable")

    def test_tampered_index(self):
        path = next((self.data.staging_dir/"nse_market_data").glob("*.csv"))
        path.write_bytes(b"changed")
        self.assertEqual(self.run_scan()["missing"],4)

    def test_no_lookup_for_changed_path(self):
        feed=self.review()
        feed["classifications"][IDS[0]]["path"] = ["changed"]
        state.write(self.dir/state.FEED,feed)
        self.assertEqual(self.run_scan()["mapped"],3)

    def test_cues_must_cover_cutoff(self):
        feed=self.review()
        feed["cues"]["fx"]["through"] = (self.at-timedelta(minutes=2)).isoformat()
        state.write(self.dir/state.FEED, feed)
        s = self.run_scan()
        self.assertEqual(s["status"],"Partial")
        self.assertEqual(s["verified_through"],feed["cues"]["fx"]["through"])

    def test_no_unverified_identities(self):
        state.write(self.dir/state.FEED,self.review())
        p = SimpleNamespace(is_consequential=True,security=SimpleNamespace(isin=None))
        self.assertEqual(self.run_scan(extra=[p])["unknown_identities"],1)

    def test_corrupt_feed(self):
        state.write(self.dir/state.FEED,self.review())
        (self.dir/state.FEED).write_bytes(b"{}")
        self.assertEqual(self.run_scan()["operating_pending"],4)

    def test_peer_result_scope(self):
        feed = self.review()
        x = feed["reviews"][IDS[0]]
        q = "2026-09-30"
        x.update(decision="reviewed", company_vs_sector="Evidence is mixed", period_confirmed=True, quarter_end=q,
                 results={i: dict(feed["classifications"][i], quarter_end=q, currency_unit="INR crore",
                                  quarter_start="2026-07-01", income_measure="operating_revenue", profit_measure="period_total",
                                  sales=2.6, net=-0.5, basis="Standalone", fit="Common product") for i in IDS})
        state.write(self.dir/state.FEED,feed)
        self.assertEqual(self.run_scan()["operating_pending"],0)
        x["results"][IDS[1]]["quarter_end"]="2026-06-30"
        state.write(self.dir/state.FEED,feed)
        self.assertEqual(self.run_scan()["operating_pending"],1)

    def test_benchmark_restrictions(self):
        self.assertEqual(r.sector([0,1,2,"Construction Materials",4,"Other","X","Other"],
                                  {"NIFTY CEMENT":{}}),"BSE 500 Construction Materials")
        self.assertEqual(r.sector([0,1,2,"Financial Services",4,"Banks","X","Other"],{}),"Nifty Bank")
        self.assertEqual(r.issuer("INE001A01001"),r.issuer("INE001A01002"))


    def test_false_exchange_host_cannot_verify_current_sector(self):
        feed=self.review()
        feed["classifications"][IDS[1]]["url"]="https://nseindia.com.example.org/fake"
        state.write(self.dir/state.FEED,feed)
        self.assertEqual(self.run_scan()["current_paths"],3)

    def test_wrong_price_session(self):
        self.data.session_date="2026-12-22"
        self.assertEqual(self.run_scan()["status"],"Unavailable")

    def test_results_bound_to_issuer(self):
        feed=self.review()
        x=feed["reviews"][IDS[0]]
        q="2026-09-30"
        x.update(decision="reviewed", company_vs_sector="Mixed", period_confirmed=True, quarter_end=q,
                 results={i: dict(feed["classifications"][i], isin=IDS[0], quarter_end=q, currency_unit="INR crore",
                                  quarter_start="2026-07-01", income_measure="operating_revenue", profit_measure="period_total",
                                  sales=1, net=0, basis="Standalone", fit="Example") for i in IDS})
        state.write(self.dir/state.FEED,feed)
        self.assertEqual(self.run_scan()["operating_pending"],1)

    def test_unusable_retrospective_feed(self):
        feed=self.review()
        feed["retrospective_only"]=True
        state.write(self.dir/state.FEED,feed)
        self.assertEqual(self.run_scan()["operating_pending"],4)
