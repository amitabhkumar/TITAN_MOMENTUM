"""Synthetic offline source receipts only. No downloads or publication."""
import gzip
from datetime import date, datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from titan.pipeline.momentum_history import _daily, _Evidence
from titan.storage import nse_dated_history as history


DAY = date(2026, 12, 15)
NEXT = date(2026, 12, 16)
WHEN = datetime.fromisoformat("2026-12-16T09:00:00+05:30")
T = "2026-12-16T07:55:00+05:30"


def dumps(data):
    return json.dumps(data).encode()


def digest(data):
    return sha256(data).hexdigest()


class DatedRecovery(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.local, self.shadow = self.root / "local", self.root / "shadow"
        self.base = self.root / "history" / str(DAY)
        self.base.mkdir(parents=True)
        replacement = patch.object(history, "CALENDARS", self.root)
        replacement.start()
        self.addCleanup(replacement.stop)

    def fixture(self, *, second="", deleted="N", series="EQ", host="nsearchives.nseindia.in",
                price_changes=None, master_changes=None, inconsistent=False, date1="15-Dec-2026"):
        csv = ("SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,"
               "TTL_TRD_QNTY,DELIV_QTY\n" +
               f"EXAMPLE,EQ,{date1},100,101,110,98,105,500,200\n" + second).encode()
        master = ("FinInstrmId,TckrSymb,SctySrs,FinInstrmNm,ISIN,DelFlg\n"
                  f"1,EXAMPLE,{series},Example,INE000001001,{deleted}\n"
                  "2,FUND,EQ,Fund,INF000001001,N\n").encode()
        zipped = gzip.compress(master)
        m = f"NSE_CM_security_{DAY:%d%m%Y}.csv.gz"
        item = dict(filename=m, file_date=str(DAY), status="VALIDATED_DOWNLOAD",
                    source_url="https://nsearchives.nseindia.com/content/cm/" + m, retrieved_at=T,
                    bytes=len(zipped), sha256=digest(zipped), csv_bytes=len(master), csv_sha256=digest(master), rows=2)
        item.update(master_changes or {})
        manifest = dict(requested_date=str(DAY), report_date=str(DAY), started_at=T, finished_at=T, datasets=[item])
        summary = dict(job="ingest-morning", date_tag=str(NEXT), finished_at_ist=T,
                       steps={"nse_reports":{"manifest": {} if inconsistent else manifest}})
        n = f"sec_bhavdata_full_{DAY:%d%m%Y}.csv"
        url = f"https://{host}/products/content/{n}"
        rec = dict(dataset="equity_delivery", file=n, status="VALIDATED_DATED_CSV", required_date=str(DAY),
                   source_date=str(DAY), rows=2 if second else 1, bytes=len(csv), sha256=digest(csv),
                   source=url, planned_source="https://nsearchives.nseindia.com/products/content/" + n,
                   retrieval_utc=T, observation=dict(state="RECEIVED", exact_filename=True, exact_url=True,
                   download_url=url, archive_host=host, clicked_at_utc=T, received_at_utc=T))
        rec.update(price_changes or {})
        receipts = dict(report_date=str(DAY), started_at=T, finished_at=T, datasets=[rec])
        prefix = f"ingest-morning/{NEXT}/"
        files = {"nse_market_data/"+n: csv, "nse_market_data/manifest.json": dumps(receipts),
                 prefix+"ingest_summary.json": dumps(summary), prefix+"nse_reports/"+m: zipped,
                 prefix+"nse_reports/manifest.json": dumps(manifest)}
        files["recovery.json"] = dumps(dict(session=str(DAY), scope="PRIOR_NORMAL_SESSION_ONLY",
            prepared_at=WHEN.isoformat(), sha256={k:digest(v) for k,v in files.items()}))
        for key, value in files.items():
            path = self.base/key
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(value)

    def test_real_validators_and_existing_bar_parser_both_archive_domains(self):
        for host in ("nsearchives.nseindia.in", "nsearchives.nseindia.com"):
            self.fixture(host=host, second="FUND,EQ,15-Dec-2026,10,11,12,9,11,10,5\n")
            evidence = _Evidence()
            rows, ids = _daily(self.local, DAY, "NSE", WHEN, self.root, evidence, set(), prior_recovery=True)
            self.assertEqual(ids, {"INE000001001"})
            self.assertEqual(len(rows), 1)
            _, bar, previous = rows["NSE", "EXAMPLE", "EQ", "INE000001001"]
            self.assertEqual((bar.close, bar.volume, bar.deliverable_qty, previous), (105, 500, 200, 100))
            self.assertEqual((evidence.received, len(evidence.sources)), (WHEN, 6))

    def mark_absent(self, keys):
        path = self.base / "recovery.json"
        info = json.loads(path.read_bytes())
        info["quarantined_absent_keys"] = keys
        path.write_bytes(dumps(info))

    def test_exact_missing_ticker_preserved_in_gaps_and_never_mapped(self):
        self.fixture(second="OLD,EQ,15-Dec-2026,10,11,12,9,11,10,5\n")
        self.mark_absent([["OLD", "EQ"]])
        with self.assertRaises(ValueError):
            history.recover(DAY, WHEN)
        evidence = _Evidence()
        rows, ids = _daily(self.local, DAY, "NSE", WHEN, self.root, evidence, set(), prior_recovery=True)
        self.assertEqual(set(rows), {("NSE", "EXAMPLE", "EQ", "INE000001001")})
        self.assertEqual(ids, {"INE000001001"})
        self.assertEqual(len(evidence.gaps), 1)
        self.assertEqual(evidence.unmatched, {("OLD", "EQ")})
        self.assertIn("OLD EQ excluded", evidence.gaps[0])
        self.assertEqual(len(evidence.sources), 6)

    def test_quarantine_must_be_exact_and_explicit(self):
        self.fixture(second="OLD,EQ,15-Dec-2026,10,11,12,9,11,10,5\n")
        for keys in ([], None, "OLD", [["OLD","BE"]], [["EXAMPLE","EQ"]],
                     [["OLD","EQ"],["OLD","EQ"]], [["OLD","EQ"],["EXTRA","EQ"]]):
            self.mark_absent(keys)
            held = []
            with self.subTest(keys=keys), self.assertRaises(ValueError):
                history.recover(DAY, WHEN, quarantined=held)
            self.assertEqual(held, [])

    def test_never_quarantine_a_mismatched_series_or_deleted_listing(self):
        for change in (dict(deleted="Y"), dict(series="BE")):
            self.fixture(**change, second="FUND,EQ,15-Dec-2026,10,11,12,9,11,10,5\n")
            self.mark_absent([["EXAMPLE","EQ"]])
            with self.subTest(change=change), self.assertRaises(ValueError):
                history.recover(DAY, WHEN, quarantined=[])

    def test_quarantine_does_not_waive_source_or_cutoff(self):
        for change in (dict(master_changes={"csv_sha256":"0"*64}), dict(inconsistent=True),
                       dict(price_changes={"sha256":"0"*64}), {}):
            self.fixture(**change, second="OLD,EQ,15-Dec-2026,10,11,12,9,11,10,5\n")
            self.mark_absent([["OLD","EQ"]])
            with self.subTest(change=change), self.assertRaises(ValueError):
                history.recover(DAY, WHEN if change else WHEN-timedelta(seconds=1), quarantined=[])

    def test_prior_only_no_competing_or_conflicting_sources(self):
        self.fixture()
        def check(signal=NEXT, venue="NSE", conflict=None):
            return history.eligible(DAY, signal, venue, self.local, self.shadow, conflict)
        self.assertTrue(check())
        self.assertFalse(check(signal=DAY))
        self.assertFalse(check(venue="BSE"))
        self.assertFalse(check(conflict=WHEN))
        self.shadow.mkdir()
        self.assertFalse(check())
        self.shadow.rmdir()
        for name in ["reference_data/EQUITY_L.csv", "nse_market_data/" + history.udiff_name(DAY)]:
            path = self.local/name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
            self.assertFalse(check())
            path.unlink()

    def test_never_apply_to_frozen_cutoff_or_contradict_local_file(self):
        self.fixture()
        with self.assertRaisesRegex(ValueError, "cutoff"):
            history.recover(DAY, WHEN - timedelta(microseconds=1))
        market = self.local / "nse_market_data"
        market.mkdir(parents=True)
        (market / f"sec_bhavdata_full_{DAY:%d%m%Y}.csv").write_bytes(b"contradiction")
        with self.assertRaisesRegex(ValueError, "conflicting"):
            history.recover(DAY, WHEN, self.local)

    def test_reject_cross_session_ambiguous_deleted_or_forged_sources(self):
        for change in [dict(deleted="Y"), dict(series="BE"), dict(host="nsearchives.nseindia.in.invalid"),
                       dict(inconsistent=True), dict(date1="14-Dec-2026"),
                       dict(master_changes={"csv_sha256": "0"*64}), dict(master_changes={"rows": 1}),
                       dict(master_changes={"file_date": str(NEXT)}),
                       dict(master_changes={"source_url": "https://untrusted.invalid/report"}),
                       dict(price_changes={"sha256": "0"*64}), dict(price_changes={"rows": 10}),
                       dict(price_changes={"retrieval_utc": "2026-12-16T07:55:00"}),
                       dict(second="EXAMPLE,EQ,15-Dec-2026,10,11,12,9,11,10,5\n")]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.fixture(**change)
                history.recover(DAY, WHEN)

    def test_inventory_corruption_and_missing_members(self):
        self.fixture()
        manifest = self.base / "nse_market_data/manifest.json"
        manifest.write_bytes(b"{}")
        with self.assertRaisesRegex(ValueError, "digest"):
            history.recover(DAY, WHEN)
        manifest.unlink()
        with self.assertRaisesRegex(ValueError, "missing"):
            history.recover(DAY, WHEN)

    def test_special_session_never_becomes_a_normal_bar_or_silent_build_omission(self):
        special = date(2026, 11, 8)
        self.assertNotIn(special, history.session_window(NEXT, 51))
        with self.assertRaisesRegex(ValueError, "normal session"):
            history.recover(special, WHEN)
        with self.assertRaises(FileNotFoundError):
            history.verify_release(NEXT, [], WHEN)

    def test_complete_reader_with_absent_archive(self):
        from titan.pipeline.momentum_history import read_momentum_history, StagedSessionData
        self.fixture()
        raw=self.root/'staging/ingest-eod'/str(NEXT)
        prices=raw/'nse_market_data'
        references=raw/'reference_data'
        prices.mkdir(parents=True)
        references.mkdir()
        stamp='2026-12-16T18:00:00+05:30'
        data=(b'SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY\n'
              b'EXAMPLE,EQ,16-Dec-2026,105,110,120,103,111,500,200\n')
        master=b'SYMBOL,SERIES,ISIN,NAME OF COMPANY\nEXAMPLE,EQ,INE000001001,Example\n'
        file='sec_bhavdata_full_16122026.csv'
        (prices/file).write_bytes(data)
        (prices/'manifest.json').write_bytes(dumps(dict(report_date=str(NEXT),finished_at=stamp,datasets=[
            dict(file=file,sha256=digest(data),status='VALIDATED_DATED_CSV')])))
        (references/'EQUITY_L.csv').write_bytes(master)
        (references/'fetch_reference_data_summary.json').write_bytes(dumps(dict(generated_at_ist=stamp,fetches={
            'equity_l':dict(filename='EQUITY_L.csv',status='ok',sha256=digest(master))})))
        (raw/'ingest_summary.json').write_bytes(dumps(dict(date_tag=str(NEXT),finished_at_ist=stamp)))
        def load():
            return read_momentum_history(StagedSessionData(str(NEXT),raw),cutoff=datetime.fromisoformat(stamp))
        result=load()
        self.assertEqual(len(result.listings),1,result.gaps)
        [listing]=result.listings
        self.assertEqual([bar.close for bar in listing.prior],[105],result.gaps)
        self.assertEqual(listing.signal.close,111)
        self.assertFalse(listing.adjustment_verified)
        self.assertEqual(sum("prior-only recovery" in s for s in result.sources),6)
        self.assertTrue(any("2/51" in s for s in result.sources))
        self.fixture(series="BE")
        held=load()
        self.assertEqual(len(held.listings),1)
        self.assertEqual(held.listings[0].prior,[])
        self.assertTrue(any("missing, ambiguous" in s for s in held.gaps))
