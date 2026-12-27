"""Verify discovery coverage separately from decisions, access and outcomes."""
from collections import Counter
from datetime import date, timedelta
from hashlib import sha256
from math import fsum, isfinite
import json
import re

from titan.pipeline.scan_validation import identity, reference, same
from titan.pipeline.window_evidence import components, seal


def fingerprint(rows):
    # Include the actual metric values, listing date and security identity.
    data = [r.model_dump() for r in sorted(rows, key=identity)]
    return sha256(json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def turnover20(values, bars):
    if len(bars) < 21:
        return None
    amounts = []
    for bar in bars[:21]:
        money = values.get(bar.day)
        if not isinstance(money, (int, float)) or not isfinite(money) or money <= 0 or bar.volume <= 0:
            return None
        # Rupees, allowing exchange field rounding and integer share adjustments.
        margin = 501 + bar.high
        if not bar.low * bar.volume - margin <= money <= bar.high * bar.volume + margin:
            return None
        amounts.append(money)
    return amounts[0] * 20 / fsum(amounts[1:])


def inspect_listing(bars, row, turnover, annual, *, detail=None):
    """SourceBook.window supplies independent adjusted quotes, newest first."""
    values = {}
    if not bars or not row.adjustment_verified or row.signal_session != str(bars[0].day):
        return values
    expected = reference(bars)
    # Validate the shared observation first. A missing or inconsistent optional
    # measurement cannot suppress a supported, independent measurement.
    def matches(*names):
        return all(hasattr(row, name) and same(getattr(row, name), expected[name]) for name in names)

    shared = ("signal_session", "close", "volume", "prior_sessions", "history_start", "history_end")
    if not matches(*shared):
        return values
    bar = bars[0]
    if bar.volume <= 0 or not 0 < bar.low <= bar.close <= bar.high:
        return values
    if detail is not None:
        detail.update(components(bars, matches))
    # Never substitute an issue price, zero, stale close or a different listing.
    from titan.pipeline.scan_validation import linked
    if (len(bars) > 1 and matches("previous_close") and bars[1].day < bar.day and bars[1].volume > 0
            and linked(getattr(bar, "previous", None), bars[1].close) and linked(row.previous_close, bars[1].close)):
        values["1"] = dict(prior_session=str(bars[1].day), close=bar.close,
                           prior_close=bars[1].close, change_pct=(bar.close / bars[1].close - 1) * 100)
    ratio = turnover20(turnover, bars)
    if (ratio is not None and matches("rvol20", "volume_20d_high", "prior_max_volume_20d")
            and row.rvol20 is not None and row.volume_20d_high is not None):
        values['2'] = {'reported_value_ratio20': ratio}
    if (len(bars) >= 21 and matches("delivery_pct", "delivery_vs_20d_mean_ratio")
            and all(b.delivery is not None and 0 <= b.delivery <= b.volume
                                for b in bars[:21]) and row.delivery_pct is not None
            and row.delivery_vs_20d_mean_ratio is not None):
        values['3'] = {'delivery_pct': row.delivery_pct, 'quantity_ratio20': row.delivery_vs_20d_mean_ratio}
    if (len(bars) >= 51 and matches("ma50", "previous_ma50", "ma50_cross", "previous_close")
            and matches(*(name for name in expected if name.endswith(("_20d", "_50d"))))
            and row.ma50 is not None and row.ma50_cross is not None and
            all(getattr(row, f'{name}_{n}d') is not None for n in (20, 50)
                for name in ('breakout', 'breakdown'))):
        high = max(b.high for b in bars[1:])
        annual_ok = (annual and len(annual) >= 51 and (bar.day-annual[-1]).days >= 357 and [b.day for b in bars] == annual
                     and annual[-1] >= bar.day - timedelta(weeks=52))
        values['structure'] = dict(ma20=fsum(b.close for b in bars[:20])/20,
                                   close_location=None if bar.high == bar.low else
                                   (bar.close - bar.low)/(bar.high-bar.low),
                                   prior_sessions=len(bars)-1, prior_high=high)
        values['structure']['window'] = '20/50 normal sessions'
        values['structure']['annual_verified'] = bool(annual_ok)
        if annual_ok:
            values['4'] = {'prior_high_52w': high, 'breakout_52w': bar.close > high}
    return values


def measure(history, listings):
    book = history.reference
    if book is None or not listings:
        return {'status': 'No reference'}
    counts = Counter()
    stats = {}
    parts = {}
    expected = set(book.series)
    for row in listings:
        key = identity(row)
        if key not in book.verified or not row.adjustment_verified:
            continue
        bars = book.window(key)
        if ([b.day for b in bars] != list(book.dates[:len(bars)]) or not bars
                or bars[0].day.isoformat() != history.signal_session):
            continue
        # The exchange may publish a cum-action reference. The independent book checks
        # raw continuity, derives the action ratio and returns both bars on one basis.
        # Normalize only this local comparison, never the underlying exchange quote.
        if len(bars) >= 2 and bars[0].previous != bars[1].close:
            from titan.pipeline.scan_validation import linked
            original = book.series[key]
            if len(original) >= 2 and linked(bars[0].previous, original[1].close):
                moves = [f for d, f in book.moves.get(key, {}).items() if bars[1].day < d <= bars[0].day]
                if len(moves) == 1 and moves[0] and linked(original[1].close * moves[0], bars[1].close):
                    bars = [bars[0]._replace(previous=bars[1].close), *bars[1:]]
        detail = {}
        result = inspect_listing(bars, row, history.reported_values.get(key, {}),
                                 history.annual_dates, detail=detail)
        if detail:
            parts['/'.join(key)] = detail
        counts.update(result.keys())
        # Retain actual measurements for review, without adding signals.
        if result:
            stats['/'.join(key)] = result
    stamp = fingerprint(listings)
    return dict(status='Measured', session=history.signal_session, universe=len(expected),
                all_keys=expected == set(map(identity, listings)) and len(expected)==len(listings),
                fingerprint=stamp, checked=dict(counts), components=parts,
                components_sha256=seal(history.signal_session, stamp, parts),
                structure_20_50_checked=counts['structure'], annual_checked=counts['4'],
                annual_prior_sessions=max(0, len(history.annual_dates)-1), measurements=stats)


def valid_price(value, row):
    """Require independently recomputed values, not only a route counter."""
    return (isinstance(value, dict) and row.previous_close and row.previous_close > 0
            and value.get("prior_session") == row.history_end
            and date.fromisoformat(row.history_end) < date.fromisoformat(row.signal_session)
            and same(value.get("close"), row.close) and same(value.get("prior_close"), row.previous_close)
            and same(value.get("change_pct"), (row.close / row.previous_close - 1) * 100))


def ready(scan, *, prior_price_verified=False):
    """Compute once per run. Counters, a file download or an upstream flag alone cannot pass."""
    v = scan.validation
    record = v.get('route_checks', {})
    rows = scan.listings
    n = len(rows)
    if not n or not scan.signal_session or not record or record.get('status') != 'Measured':
        return set()
    if not (scan.observed_at.utcoffset() is not None and scan.cutoff.utcoffset() is not None
            and scan.observed_at >= scan.cutoff and date.fromisoformat(scan.signal_session) <= scan.cutoff.date()
            and record['session'] == v['signal_session'] == scan.signal_session
            and record['all_keys'] and record['universe'] == v['expected_primary'] == v['supplied']
            == v['verified'] == scan.listing_count == scan.adjustment_verified_count == n
            and not (v['held'] or v['unmatched_symbols'] or v['provisional'] or v.get('previous_only'))
            and v.get('comparison') != 'Decrease' and not v.get('declines')
            and set(r.exchange for r in rows) == {'NSE', 'BSE'}
            and len({r.isin for r in rows}) == n
            and all(r.signal_session == scan.signal_session and r.adjustment_verified and r.prior_sessions > 0
                    and re.fullmatch('IN[A-Z0-9]{9}[0-9]',r.isin) for r in rows)
            and record['fingerprint'] == fingerprint(rows)):
        return set()
    # A delivery notice does not erase verified turnover or price data.
    def delivery_gap(s):
        return s.startswith(('BSE delivery ', 'BSE verified delivery ', 'NSE verified delivery '))
    if (v.get('status') not in ('Matched','Partial') or any(not delivery_gap(g)
            for g in scan.gaps + v['notices'] if g != 'NSE adjustment coverage is limited to the dated equity corporate-action feed.')):
        return set()
    if not scan.sources or not all(any(name in s and re.search(r'sha256=[0-9a-f]{64}', s)
                                   for s in scan.sources) for name in
                                  ('sec_bhavdata_full_', 'BhavCopy_BSE_', 'ca_feed_', 'corporate_actions.csv')):
        return set()
    result = set()
    for key in ('1','2','3','4'):
        if record['checked'].get(key) != n:
            continue
        if key == '1':
            # A complete upstream price audit can lack a separate comparison field.
            # A new promotion still needs the dated baseline, and any decline always blocks.
            if v.get('comparison') != 'No decrease' and not (
                    prior_price_verified and 'comparison' not in v and v.get('status') == 'Matched'):
                continue
            if not all(valid_price(record['measurements'].get('/'.join(identity(r)), {}).get(key), r)
                       for r in rows):
                continue
        if key == '3' and (any(delivery_gap(g) for g in scan.gaps + v['notices'])
                           or not any(s.startswith('BSE delivery ') and 'sha256=' in s for s in scan.sources)):
            continue
        if key == '4' and record['annual_prior_sessions'] < 50:
            continue
        if all(key in record['measurements'].get('/'.join(identity(r)), {}) for r in rows):
            result.add(int(key))
    return result
