"""Offline synthetic examples only. No provider, Drive, or exchange traffic."""
from copy import deepcopy
from datetime import datetime, timedelta
from hashlib import sha256
from types import SimpleNamespace as Obj
from unittest import TestCase
from unittest.mock import patch
from zoneinfo import ZoneInfo
import gzip
import json
import tempfile
from pathlib import Path

from titan.pipeline import four_levels as lv, upstox
from titan.ingest import filing_archive as ar
from titan.ingest.reference_browser import _table
from titan.ingest import reference_data as rd

ZONE = ZoneInfo("Asia/Kolkata")
AT = datetime(2026, 8, 11, 7, 25, tzinfo=ZONE)
DAY = AT.date().isoformat()
LAST = "2026-08-10"
ID = "INE000001002"
S = Obj(exchange="NSE", ticker="FICTION", series="EQ", isin=ID)
ROWS = ["FUND\tSynthetic\tClass\tCategory", "TOTAL\t\t\t"]
COL = ["Symbol", "Underlying Asset", "Category", "Sub-Category"]


class Continuity(TestCase):
    def setUp(self):
        self.report = Obj(pending_items=[Obj(pending_id="now", security=S)])
        self.index = dict(status="INDEXED", technical={"sig": {}})
        self.reg = dict(status="INDEXED", records=[
            dict(id="sig", current="now"), dict(id="held", group="Parent only", parent="old")])

    def plan(self):
        self.index["register_sha"] = upstox.digest(self.reg)
        return upstox.plan(self.report, self.reg, self.index)

    def test_parent_only_no_quotes(self):
        self.assertEqual(self.plan(), {"sig": ("NSE", ID, "FICTION", "EQ")})

    def test_parent_as_quote_blocked(self):
        self.index["technical"]["held"] = {}
        with self.assertRaises(upstox.Stop):
            self.plan()

    def test_duplicate_reference(self):
        self.reg["records"].append(dict(id="another", current="now"))
        with self.assertRaises(upstox.Stop):
            self.plan()

    def test_missing_unclassified_reference(self):
        self.reg["records"][1].pop("group")
        with self.assertRaises(upstox.Stop):
            self.plan()

    def test_wrong_pending(self):
        self.reg["records"][0]["current"] = "missing"
        with self.assertRaises(upstox.Stop):
            self.plan()


class Editions(TestCase):
    def setUp(self):
        self.asof = (AT - timedelta(days=1)).replace(hour=16, minute=0)

    def test_date_preserved(self):
        res = _table(COL, ROWS, self.asof, AT, morning_session=DAY)
        self.assertEqual(res["edition_scope"], "PRIOR_CLOSE_EXCLUSIONS_ONLY")
        self.assertEqual(res["as_of"], self.asof.isoformat())

    def test_stale_or_future_rejected(self):
        for stamp in (AT + timedelta(minutes=1), self.asof - timedelta(days=1),
                      self.asof.replace(hour=13), self.asof.replace(tzinfo=None)):
            with self.assertRaises(ValueError):
                _table(COL, ROWS, stamp, AT, morning_session=DAY)

    def test_today(self):
        self.assertEqual(_table(COL, ROWS, AT, AT)["edition_scope"], "SAME_DAY")

    def test_other_runs(self):
        for clock, session in ((AT, None), (AT.replace(hour=10), DAY), (AT, LAST)):
            with self.assertRaises(ValueError):
                _table(COL, ROWS, self.asof, clock, morning_session=session)

    def test_missing_calendar(self):
        with patch("titan.common.calendar_gate._load_calendar_year_metadata", return_value=(set(), set())):
            with self.assertRaises(ValueError):
                _table(COL, ROWS, self.asof, AT, morning_session=DAY)

    def test_holiday_and_weekend(self):
        prior = self.asof - timedelta(days=3)
        with patch("titan.common.calendar_gate.load_exchange_calendar", return_value=({LAST:"Holiday"}, set(), ["fixture"])):
            r = _table(COL, ROWS, prior, AT, morning_session=DAY)
            self.assertEqual(r["as_of"], prior.isoformat())
            with self.assertRaises(ValueError):
                _table(COL, ROWS, self.asof, AT, morning_session=DAY)

    def test_prior_filename(self):
        payload = _table(COL, ROWS, self.asof, AT, morning_session=DAY)
        browser = rd._PlaywrightContextSession(None)
        browser.morning_session = DAY
        with tempfile.TemporaryDirectory() as tmp, patch(
                "titan.ingest.reference_browser.visible_response",
                return_value=("https://example.invalid", json.dumps(payload).encode())) as visible:
            r = rd.fetch_etf_list(browser, Path(tmp), "11082026")
            self.assertEqual(r["file"], "etf_list_10082026.csv")
            self.assertEqual(r["as_of"], self.asof.isoformat())
            self.assertEqual(visible.call_args.kwargs["morning_session"], DAY)


class Filings(TestCase):
    def setUp(self):
        self.old = dict(news="synthetic", code="123456", attachment="x.pdf", page_hash="f"*64,
                        url="https://www.bseindia.com/xml-data/corpfiling/AttachLive/x.pdf",
                        public=(AT-timedelta(days=1)).isoformat(), subject="Example filing",
                        tier=1, question="What changed?", state="Listed", collected=AT.isoformat())
        self.new = dict(self.old, page_hash="e"*64, collected=(AT+timedelta(hours=1)).isoformat())

    def test_batch_moves(self):
        self.assertTrue(ar._same_capture_or_relisted(self.old, self.new))

    def test_changed_metadata_held(self):
        for k in ("news","code","attachment","subject","tier","question","url","public","state","page_hash"):
            self.assertFalse(ar._same_capture_or_relisted(self.old, dict(self.new, **{k:"conflict"})))

    def test_changed_time(self):
        before = (AT - timedelta(minutes=1)).isoformat()
        self.assertFalse(ar._same_capture_or_relisted(self.old, dict(self.new, collected=before)))

    def test_conflict_retained_without_aborting_other_work(self):
        def recorded(row):
            if row["news"] == "synthetic":
                raise ar.RelistingConflict()
            return True
        saved = {}
        a = Obj(files={}, previous=lambda: ([], LAST), recorded=recorded,
                put=lambda name, blob: saved.update({name: json.loads(blob)}))
        with patch.object(ar,"finish_text",return_value={}):
            res = ar.process([self.new,dict(self.new, news="other")], {}, DAY, a, None, 0)
        self.assertEqual(res["remaining"], 1)
        self.assertEqual(res["counts"]["reused"], 1)
        self.assertEqual(res["counts"]["receipt_conflict"], 1)
        self.assertEqual(next(v for k,v in saved.items() if k.startswith("plan-"))["pending"], [self.new])

    def test_archive_integrity_is_mandatory(self):
        def corrupted(row):
            raise ValueError("Archive hash mismatch")
        a = Obj(files={}, previous=lambda: ([], LAST), recorded=corrupted)
        with self.assertRaisesRegex(ValueError, "Archive hash"):
            ar.process([self.new], {}, DAY, a, None, 0)


class Levels(TestCase):
    def setUp(self):
        self.entry = dict(nse=["FICTION"], bse="123456", sector="Sector", industry="Industry",
                          basic_industry="Basic", macro_economic_sector="Macro",
                          macro_code="IN01", sector_code="IN0102", industry_code="IN010203",
                          basic_code="IN010203001", recorded=(AT-timedelta(days=2)).isoformat(),
                          evidence_sha256="a"*64, source="https://example.invalid/original")
        bar = Obj(session_date=LAST, volume=500, close=22.5)
        self.row = Obj(isin=ID, symbol=S.ticker, scrip_code="123456", series="EQ",
                       bar=bar, validation=Obj(is_valid=True), session_date=LAST)
        self.staged = Obj(session_date=DAY, industry_context={}, nse_equity_rows=[self.row],
                          bse_equity_rows=[], deal_listing_isins={(LAST,S.ticker,"EQ"):{ID}}, etf_symbols=set())
        self.obs = dict(signal_id="signal", evidence=dict(vars(S), signal_session=LAST, close=22.5))
        self.payload = dict(momentum_scan=dict(signal_session=LAST, observations=[self.obs]),
                            research_follow_up=dict(review=dict(history=dict(items=[
                                dict(id="example", ticker=S.ticker, isin=ID)]))))

    def load(self, bad=False, available=AT):
        raw = json.dumps(dict(schema="TITAN_FOUR_LEVELS_1",source_sha256="1"*64,
                              by_isin={ID:self.entry})).encode()
        key = sha256(raw).hexdigest() if not bad else "0"*64
        f = dict(name=lv.PREFIX+key+".json.gz", id="fixture", modifiedTime=available.isoformat())
        client = Obj(ensure_folder=lambda p:None, list_files=lambda _:[f], download_bytes=lambda _: gzip.compress(raw))
        self.staged.four_levels = lv.load(client, self.staged, AT)
        return self.staged.four_levels["status"]

    def test_exact_four(self):
        self.assertEqual(self.load(), "HISTORICAL_ONLY")
        prior = deepcopy(self.payload)
        r = lv.context(self.staged, self.payload)
        self.assertEqual([r["by_isin"][ID][k] for k in lv.LABELS], ["Macro","Sector","Industry","Basic"])
        self.assertEqual(r["signals"]["signal"],ID)
        self.assertFalse(r["access_clearance"] or r["forecast_credit"])
        self.assertEqual(prior, self.payload)

    def test_reference_mismatch(self):
        self.staged.industry_context=dict(source_sha256="2"*64)
        self.assertEqual(self.load(),"REJECTED")

    def test_not_yet_available(self):
        self.assertEqual(self.load(available=AT+timedelta(minutes=1)),"REJECTED")

    def test_invalid_bytes(self):
        self.assertEqual(self.load(bad=True),"REJECTED")

    def test_code_conflict(self):
        self.entry["sector_code"]="IN0304"
        self.assertEqual(self.load(),"REJECTED")

    def test_wrong_series(self):
        self.load()
        self.obs["evidence"]["series"]="SM"
        self.assertIsNone(lv.context(self.staged,self.payload)["signals"]["signal"])

    def test_two_exchanges(self):
        self.load()
        other=deepcopy(self.row)
        other.series="B"
        other.bar.close=32
        self.staged.bse_equity_rows.append(other)
        out=lv.context(self.staged,self.payload)
        self.assertEqual(len(out["listings"]),2)
        self.assertEqual(out["signals"]["signal"],ID)
        self.assertEqual(len(out["by_isin"]),1)

    def test_changed_price(self):
        self.load()
        self.row.bar.close=22.6
        self.assertIsNone(lv.context(self.staged,self.payload)["signals"]["signal"])

    def test_same_symbol_other_isin(self):
        self.load()
        self.staged.deal_listing_isins[LAST, S.ticker,"EQ"]={"INE000001003"}
        self.assertIsNone(lv.context(self.staged,self.payload)["signals"]["signal"])

    def test_duplicate(self):
        self.load()
        self.staged.nse_equity_rows.append(self.row)
        self.assertEqual(lv.context(self.staged,self.payload)["listings"],[])

    def test_unavailable_does_not_forge_context(self):
        self.assertEqual(lv.context(None, {})["status"], "UNAVAILABLE")
