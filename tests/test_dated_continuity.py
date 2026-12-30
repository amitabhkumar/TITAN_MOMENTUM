"""Synthetic point-in-time listing changes. No market or cloud calls."""
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace as Record
from unittest import TestCase

from titan.pipeline.momentum_history import (
    MomentumHistory, SourceBook, StagedSessionData, _carry_labels,
    _verified_copy,
)
from titan.storage import nse_dated_history
import test_nse_dated_history as fixtures
from test_nse_dated_history import DAY, NEXT, WHEN


ID = "INE000001001"
OLD = ("NSE", "EXAMPLE", "EQ", ID)
NEW = ("NSE", "RENAMED", "EQ", ID)
BSE = ("BSE", "123456", "B", ID)


def quote(day, close, prev):
    return None, Record(close=close, session_date=str(day), high=close+1, low=close-1,
        volume=20, deliverable_qty=10, is_special_session=False, is_suspended=False,
        is_missing=False, corporate_action_adj_factor=1), prev


class Continuity(TestCase):
    def test_signal_plus_two_prior_dates_with_independent_arithmetic(self):
        older = DAY - timedelta(days=1)
        dates = [NEXT, DAY, older]
        book = SourceBook(dates, older, NEXT, [], older, set(), [], {})
        result = MomentumHistory(str(NEXT))
        result.reported_values[OLD] = {DAY: 20000, older: 17000}
        raw = {NEW: quote(NEXT, 102, 101), BSE: quote(NEXT, 72, 71)}
        book.capture(NEXT, raw, {ID})
        labels = {NEW: NEW}
        for d, close in ((DAY, 101), (older, 100)):
            day = {OLD: quote(d, close, close-1), BSE: quote(d, 71, 70)}
            view, labels = _carry_labels(d, d+timedelta(days=1), day, raw, labels, result, {}, ())
            self.assertIs(view[NEW], day[OLD])
            self.assertNotIn(NEW, day)
            self.assertIs(view[BSE], day[BSE])
            book.capture(d, view, {ID})
            raw = day
        self.assertEqual([q.close for q in book.window(NEW)], [102, 101, 100])
        self.assertEqual(result.reported_values[NEW], result.reported_values[OLD])
        self.assertEqual(len(result.sources), 1)

    def test_no_cross_exchange_series_isin_reuse_gap_split_or_price_inference(self):
        newer = {NEW: quote(NEXT, 102, 101)}
        q = quote(DAY, 101, 100)
        other = ("NSE", "RENAMED", "EQ", "INE000001002")
        for bars, actions, specials in (
                ({BSE: q}, {}, ()), ({OLD: q, other: q}, {}, ()),
                ({OLD: q, ("NSE", "SECOND", "EQ", ID): q}, {}, ()),
                ({OLD[:3]+(other[3],): q}, {}, ()),
                ({("NSE", OLD[1], "BE", ID): q}, {}, ()),
                ({OLD: quote(DAY, 900, 100)}, {}, ()),
                ({OLD: q}, {ID: [(NEXT, 1.0)]}, ()),
                ({OLD: q}, {}, (NEXT,)), ({}, {}, ())):
            result = MomentumHistory(str(NEXT))
            view, labels = _carry_labels(DAY, NEXT+timedelta(days=1) if specials else NEXT,
                                         bars, newer, {NEW: NEW}, result, actions, specials)
            self.assertFalse(labels)
            self.assertNotIn(NEW, view)
            self.assertFalse(result.sources)

    def test_automatic_quarantine_only_with_sink(self):
        fx = fixtures.DatedRecovery()
        self.addCleanup(fx.doCleanups)
        fx.setUp()
        fx.fixture(second="UNKNOWN,EQ,15-Dec-2026,10,11,12,9,11,10,5\n")
        with self.assertRaises(ValueError):
            nse_dated_history.recover(DAY, WHEN)
        held = []
        prices, _, _, _ = nse_dated_history.recover(DAY, WHEN, quarantined=held)
        self.assertEqual([p.symbol for p in prices], ["EXAMPLE"])
        self.assertEqual(held, [("UNKNOWN", "EQ")])

    def test_morning_hold_uses_bar_date(self):
        history = MomentumHistory(str(DAY))
        def read(folder, evidence):
            evidence.session = DAY
            evidence.unmatched.add(("UNPROVEN", "EQ"))
            return {}
        _verified_copy(Path(str(NEXT)), None, history, read)
        self.assertEqual(history.unmatched, {("UNPROVEN", "EQ")})

    def test_mover_uses_checked_dated_isin_and_deduplicates_other_venue(self):
        fx = fixtures.DatedRecovery()
        self.addCleanup(fx.doCleanups)
        fx.setUp()
        fx.fixture()
        [row], _, _, _ = nse_dated_history.recover(DAY, WHEN)
        staged = StagedSessionData(str(DAY), fx.base)
        staged.nse_equity_rows = [row]
        staged.bse_equity_rows = [Record(scrip_code=BSE[1], series=BSE[2], isin=ID)]
        basis = Record(isin=ID, close=105, volume=500, previous_close=100)
        staged.price_basis = {OLD[:3]+(str(DAY),): basis}
        [mover] = staged.build_market_mover_entries()
        self.assertEqual((mover.ticker, mover.isin), (OLD[1], ID))
        basis.volume += 1
        staged.bse_equity_rows = []
        self.assertFalse(staged.build_market_mover_entries())

    def test_full_reader_across_rename_uses_both_dates_and_original_labels(self):
        from titan.pipeline.momentum_history import read_momentum_history
        import datetime
        fx = fixtures.DatedRecovery()
        self.addCleanup(fx.doCleanups)
        fx.setUp()
        fx.fixture()
        raw = fx.root / 'staging/ingest-eod' / str(NEXT)
        prices = raw / 'nse_market_data'
        references = raw / 'reference_data'
        prices.mkdir(parents=True)
        references.mkdir()
        stamp = '2026-12-16T18:00:00+05:30'
        price = (b'SYMBOL,SERIES,DATE1,PREV_CLOSE,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY\n'
                 b'RENAMED,EQ,16-Dec-2026,105,110,120,103,111,500,200\n')
        master = b'SYMBOL,SERIES,ISIN,NAME OF COMPANY\nRENAMED,EQ,INE000001001,Example\n'
        name = 'sec_bhavdata_full_16122026.csv'
        (prices/name).write_bytes(price)
        (prices/'manifest.json').write_bytes(fixtures.dumps(dict(report_date=str(NEXT), finished_at=stamp, datasets=[
            dict(file=name, sha256=fixtures.digest(price), status='VALIDATED_DATED_CSV')])))
        (references/'EQUITY_L.csv').write_bytes(master)
        (references/'fetch_reference_data_summary.json').write_bytes(fixtures.dumps(dict(
            generated_at_ist=stamp, fetches={'equity_l': dict(filename='EQUITY_L.csv', status='ok',
                                                               sha256=fixtures.digest(master))})))
        (raw/'ingest_summary.json').write_bytes(fixtures.dumps(dict(date_tag=str(NEXT), finished_at_ist=stamp)))
        staged = StagedSessionData(str(NEXT), raw)
        result = read_momentum_history(staged, cutoff=datetime.datetime.fromisoformat(stamp))
        [listing] = result.listings
        self.assertEqual([b.close for b in listing.prior], [105], result.gaps)
        self.assertEqual([q.close for q in result.reference.series[NEW]], [111, 105])
        self.assertFalse(listing.adjustment_verified)
        self.assertEqual(staged.staging_dir, raw)
        self.assertTrue(any("EXAMPLE on" in s and "RENAMED on" in s for s in result.sources))
        self.assertEqual((prices/name).read_bytes(), price)
