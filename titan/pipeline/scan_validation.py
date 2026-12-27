"""Independent arithmetic on the chosen, receipt-checked inputs, before signal publication.

The two paths share the exchange parsers and cutoff selection. This path never
reads the estimator's adjusted history, factors, counts or computed signals as
reference values. It performs no downloads and never corrects a forecast.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date
from math import fsum, isclose, isfinite
import re
from typing import NamedTuple

Key = tuple[str, str, str, str]


class Quote(NamedTuple):
    day: date
    close: float
    volume: int
    delivery: int | None
    high: float
    low: float
    previous: float | None


def identity(row) -> Key:
    return row.exchange, row.ticker, row.series, row.isin


def primaries(rows):
    """Select a unique listing at the best priority for each ISIN."""
    candidates = defaultdict(list)
    for k in rows:
        candidates[k[3]].append(k)
    for keys in candidates.values():
        ranked = sorted(keys, key=priority)
        if len(keys) == 1 or priority(ranked[0]) != priority(ranked[1]):
            yield ranked[0]


def priority(key):
    return 2 if key[0] != 'NSE' else int(key[2] != 'EQ')


def same(a, b):
    if a is None or b is None:
        return a is b
    if isinstance(b, (str, bool, int)):
        return type(a) is type(b) and a == b
    return (type(a) in (int, float) and isfinite(a) and isfinite(b)
            and round(a, 6) == round(b, 6))


def linked(a, b):
    return bool(a and b and a > 0 and b > 0 and isclose(a, b, rel_tol=1e-7, abs_tol=.005))


def factor(row, changed):
    """Derive ratios from the purpose, independently of the production parser."""
    if row['needs_manual_review'].lower() != 'false':
        return None
    purpose = (row.get('purpose') or '').strip().lower()
    if row['ca_type'] == 'bonus':
        m = re.fullmatch(r'bonus(?: issue)?\s+([0-9]+)\s*:\s*([0-9]+)', purpose)
        if not m or min(map(int, m.groups())) <= 0:
            return None
        new, old = map(int, m.groups())
        ratio = old / (new + old)
    elif (not changed and row['ca_type'] == 'split' and 'split' in purpose
          and not re.search('scheme|rights|debenture|preference|warrant|bonus', purpose)):
        m = re.search(r'from\s*(?:rs\.?|re\.?|inr)?\s*(\d+\.?\d*).*?\bto\s*(?:rs\.?|re\.?|inr)?\s*(\d+\.?\d*)', purpose)
        if not m or min(map(float, m.groups())) <= 0:
            return None
        old, new = map(float, m.groups())
        ratio = new / old
    else:
        return None
    value = round(ratio, 8)
    return value if value > 0 and value != 1 and value == float(row['price_factor'] or 0) else None


def reference(bars):
    """Quotes newest first. The signal enters MA50 but never the volume or range baselines."""
    current, prior = bars[0], bars[1:]
    n = len(prior)
    today = current.delivery
    prices = [x.close for x in bars]
    ma = fsum(prices[:50]) / 50 if n >= 49 else None
    prev = fsum(prices[1:51]) / 50 if n >= 50 else None
    cross = None
    if prev is not None:
        cross = ('up' if prices[1] <= prev and prices[0] > ma else
                 'down' if prices[1] >= prev and prices[0] < ma else 'none')
    volumes = [x.volume for x in prior[:20]]
    quantities = [x.delivery for x in prior[:20]]
    vol = sum(volumes) if n >= 20 else 0
    qty = sum(quantities) if n >= 20 and None not in quantities else 0
    expected = dict(
        signal_session=str(current.day), prior_sessions=n, close=current.close, volume=current.volume,
        history_start=str(prior[-1].day) if n else None, history_end=str(prior[0].day) if n else None,
        ma50=ma, previous_ma50=prev, ma50_cross=cross,
        rvol20=current.volume * 20 / vol if vol else None,
        delivery_pct=today * 100 / current.volume if current.volume and today is not None else None,
        delivery_vs_20d_mean_ratio=today * 20 / qty if qty and current.volume and today is not None else None,
        prior_max_volume_20d=max(volumes) if n >= 20 else None,
        volume_20d_high=current.volume > max(volumes) if n >= 20 else None,
    )
    if n:
        expected['previous_close'] = prices[1]
    for days in (20, 50):
        window = prior[:days]
        high = max(x.high for x in window) if n >= days else None
        low = min(x.low for x in window) if n >= days else None
        expected[f'prior_high_{days}d'] = high
        expected[f'prior_low_{days}d'] = low
        expected[f'breakout_{days}d'] = prices[0] > high if high is not None else None
        expected[f'breakdown_{days}d'] = prices[0] < low if low is not None else None
    return expected


@dataclass
class SourceBook:
    dates: list[date]
    start: date | None
    end: date | None
    actions: list[dict]
    bse_start: date | None
    bse_affected: set
    special_dates: list[date]
    special_quotes: dict

    def __post_init__(self):
        self.series = {}
        self.verified = set()
        self.moves = defaultdict(dict)
        self.previous = set()
        self.gaps = set()
        self.read_sessions = 0
        self.links = {new: [s for s in self.special_dates if old < s < new]
                      for new, old in zip(self.dates, self.dates[1:])}

    def register(self, daily, master):
        self.series = {key: [] for key in primaries(daily)}
        by_symbol = defaultdict(set)
        for venue, symbol, _, isin in daily:
            if venue == 'NSE':
                by_symbol[symbol].add(isin)
        direct, symbols = defaultdict(list), defaultdict(list)
        for row in self.actions:
            code = row['isin'].strip().upper()
            ticker = row['symbol'].strip().upper()
            if code:
                direct[code].append(row)
            if ticker:
                symbols[ticker].append(row)
        if not (self.start and self.end and self.start <= self.dates[0] <= self.end):
            self.gaps.add('No verified action window')
            return
        for key in self.series:
            venue, symbol, _, isin = key
            if venue == 'BSE':
                if (self.bse_start is None or symbol in self.bse_affected or direct[isin]):
                    continue
            elif isin not in master:
                continue
            self.verified.add(key)
            if venue != 'NSE':
                continue
            indexed = self.moves[key]
            for row in direct[isin] + [r for r in symbols[symbol] if r['isin'].strip().upper() != isin]:
                source = row['isin'].strip().upper()
                changed = bool(source and source != isin)
                ex = date.fromisoformat(row['ex_date'])
                if ex > self.dates[0]:
                    continue
                safe = (not changed or
                        (len(by_symbol[symbol]) == 1 and source not in master and
                         source[:9] == isin[:9] and isin[7:9] == '01' and
                         all(re.fullmatch('INE[A-Z0-9]{6}[0-9]{3}', z) for z in (source, isin))))
                indexed[ex] = factor(row, changed) if safe and ex not in indexed else None

    def capture(self, day, daily, master):
        """Snapshot eligible raw numbers before any production action or window calculation."""
        index = self.read_sessions
        if index >= len(self.dates) or day != self.dates[index]:
            raise ValueError('Non-contiguous normal session')
        if index == 0:
            self.register(daily, master)
        if index == 1:
            self.previous = set(primaries(daily))
        self.read_sessions += 1
        for k, (_, bar, prev) in daily.items():
            seq = self.series.get(k)
            if seq is None or len(seq) != index:
                continue
            if (bar.session_date != str(day) or bar.is_special_session or bar.is_suspended
                    or bar.is_missing or bar.corporate_action_adj_factor != 1):
                self.gaps.add('Rejected unexpected raw session or price basis')
                continue
            seq.append(Quote(day, bar.close, bar.volume, bar.deliverable_qty, bar.high, bar.low, prev))

    def bridge(self, key, newer, older):
        days = self.links.get(newer.day)
        if not days:
            return False
        price = older.close
        for d in days:
            row = self.special_quotes.get((d, key[0]), {}).get(key)
            if not row or not row[1].volume or not linked(price, row[2]):
                return False
            price = row[1].close
        return linked(price, newer.previous)

    def window(self, key):
        seq = self.series[key]
        if not seq:
            return []
        output = [seq[0]]
        scale = 1.
        for newer, older in zip(seq, seq[1:]):
            if older.day < self.start:
                break
            events = [f for d, f in self.moves[key].items() if older.day < d <= newer.day]
            if None in events:
                break
            step = 1.
            for f in events:
                step *= f
            if not (linked(older.close, newer.previous) or linked(older.close * step, newer.previous)
                    or (len(output) > 1 and not events and self.bridge(key, newer, older))):
                break
            scale *= step
            output.append(Quote(older.day, older.close * scale, round(older.volume / scale),
                                None if older.delivery is None else round(older.delivery / scale),
                                older.high * scale, older.low * scale, older.previous))
        return output


def screen(history, compute, *, excluded_etfs=()):
    """Build a checked input list. Nothing from a failed listing goes to triggers or lookups."""
    book = history.reference
    issues = defaultdict(list)
    missing = set(history.unmatched).difference(excluded_etfs)
    notes = []
    accepted = []
    counted = Counter()
    fields = ('ma50', 'rvol20', 'delivery_pct')
    no_reference = book is None or not book.series or str(book.dates[0]) != history.signal_session
    expected = set() if no_reference else set(book.series)
    observed = Counter(identity(item.security) for item in history.listings)
    for k in sorted(expected - observed.keys()):
        issues[k].append('missing listing')
    for item in history.listings:
        k = identity(item.security)
        if k not in expected or observed[k] != 1:
            issues[k].append('duplicate or unexpected listing')
            continue
        try:
            row = compute(item)
            if row is None or identity(row) != k or row.signal_session != history.signal_session:
                issues[k].append('invalid signal or identity')
                continue
            if row.adjustment_verified != (k in book.verified):
                issues[k].append('adjustment status')
                continue
            if row.adjustment_verified:
                bars = book.window(k)
                if not bars:
                    issues[k].append('reference unavailable')
                    continue
                values = reference(bars)
                if [v.session_date for v in item.prior] != [str(b.day) for b in reversed(bars[1:])]:
                    issues[k].append('history dates')
                for field, value in values.items():
                    if not same(getattr(row, field), value):
                        issues[k].append(field)
                if k in issues:
                    continue
                counted.update(f for f in fields if values[f] is not None)
            # Provisional records stay diagnostic. They cannot enter signals or verified joins.
            accepted.append((item, row))
        except (ArithmeticError, KeyError, TypeError, ValueError, AttributeError, IndexError) as error:
            issues[k].append(type(error).__name__)
    if no_reference:
        notes.append('No independent reference for this session')
    else:
        notes.extend(sorted(book.gaps))
        if len(book.dates) < 51 or book.read_sessions < 51:
            notes.append('Fewer than 51 normal sessions available')
        for venue in ('NSE','BSE'):
            today = sum(k[0] == venue for k in expected)
            prior = sum(k[0] == venue for k in book.previous)
            if not today:
                notes.append(f'{venue} signal coverage absent')
            elif prior > today:
                notes.append(f'{venue} primary listing count fell from {prior} to {today}')
        if not book.previous:
            notes.append('No previous session universe for comparison')
    if missing:
        notes.append(f'{len(missing)} NSE symbol and series pairs without a unique master match')
    verified = sum(row.adjustment_verified for _, row in accepted)
    if verified < len(accepted):
        notes.append(f'{len(accepted) - verified} provisional listings excluded from verified metrics')
    if not verified or any(not counted[f] for f in fields):
        notes.append('One or more verified metric populations are empty')
    rejected = {'/'.join(k): sorted(set(v)) for k, v in sorted(issues.items())}
    if rejected:
        notes.append(f'{len(rejected)} listing identities held by the independent check')
    receipt = dict(
        version='R46', status='Unavailable' if not verified else 'Partial' if notes or history.gaps else 'Matched',
        signal_session=history.signal_session, scope='Receipt-checked daily quotes, separate action and metric calculations',
        expected_primary=len(expected), supplied=len(history.listings), verified=verified,
        provisional=len(accepted)-verified, held=rejected,
        matched_counts={f: counted[f] for f in fields}, notices=notes,
        unmatched_symbols_by_series=dict(Counter(series for symbol, series in missing)),
        unmatched_symbols=sorted('/'.join(pair) for pair in missing),
        previous_session=None if no_reference or not book.previous else str(book.dates[1]),
        previous_only=[] if no_reference else sorted('/'.join(k) for k in book.previous - expected),
    )
    return accepted, receipt


def monitor(scan, history, mode, cutoff):
    """Alert on every decrease. A legitimate change of universe can also reduce counts."""
    import logging
    from datetime import datetime

    data = scan.validation
    if not data:
        return
    prior = []
    if history and scan.signal_session:
        summaries = getattr(history, 'scan_counts', {})
        for record in history.freeze_records:
            name = record.artifact_basename
            previous = summaries.get(name)
            if not previous or previous.mode != mode or str(previous.signal_session) >= scan.signal_session:
                continue
            try:
                seen = datetime.fromisoformat(record.verified_at_ist)
            except (TypeError, ValueError):
                continue
            if seen.utcoffset() is not None and seen <= cutoff:
                prior.append((previous.signal_session, seen, name))
    if not prior:
        data['comparison'] = 'No earlier verified same-mode baseline'
        return
    _, _, name = max(prior)
    previous = summaries[name]
    current = {'listings': scan.listing_count, **data['matched_counts']}
    declines = {k: [getattr(previous, k), v] for k, v in current.items() if v < getattr(previous, k)}
    data.update(baseline=name, comparison='Decrease' if declines else 'No decrease', declines=declines)
    if declines:
        message = f'Coverage decreased vs {name}: {declines}. Review sources and universe changes.'
        data['notices'].append(message)
        scan.gaps.append(message)
        if data['status'] == 'Matched':
            data['status'] = 'Partial'
        logging.getLogger(__name__).warning('%s', message)
