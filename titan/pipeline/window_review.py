"""Bounded retrospective corrections. Do not replace an issued run or infer market access."""
from datetime import date
from math import isclose

from titan.common.identity import technical_signal
from titan.features.market_metrics import validate_ohlcv_bar
from titan.pipeline.listings import bind
from titan.pipeline.momentum import _listing_evidence, _TRIGGERS
from titan.pipeline.momentum_history import MomentumListing


def reviewed_window(security, sessions, records, *, coverage, actions):
    """Use only a proven action-free 20-session interval of a single listing.

    sessions is the newest-first exchange calendar. records come from the verified
    daily reader, keyed by venue, symbol, series and ISIN. Do not cross any event.
    """
    dates = [date.fromisoformat(d) for d in sessions]
    if len(dates) != 21 or sorted(set(dates), reverse=True) != dates or len(records) != len(dates):
        raise ValueError("Expected 21 consecutive, distinct normal trading dates")
    if (not coverage or coverage[0] > dates[-1] or coverage[1] < dates[0] or actions is None
            or any(dates[-1] <= ex <= dates[0] for ex in actions)):
        raise ValueError("Action basis unavailable or affected")
    key = (security.exchange, security.ticker, security.series, security.isin)
    if not all(key) or security.identity_state != "Verified":
        raise ValueError("Listing unverified")
    bars = []
    previous = None
    for day, (identity, bar, prev_close) in zip(sessions, records, strict=True):
        if (tuple(identity) != key or bar.session_date != day or bar.is_special_session
                or not validate_ohlcv_bar(bar).is_valid or bar.corporate_action_adj_factor != 1
                or not bar.volume or not prev_close or prev_close <= 0):
            raise ValueError("Invalid dated bar")
        if previous is not None and not isclose(previous, bar.close, abs_tol=0.005, rel_tol=1e-8):
            raise ValueError("Prior-close continuity failed")
        previous = prev_close
        bars.append(bar)
    listing = MomentumListing(security, bars[0], list(reversed(bars[1:])), records[0][2],
                              True, action_free_from=sessions[-1])
    row = _listing_evidence(listing)
    if row is None or row.prior_sessions != 20 or row.ma50 is not None or row.prior_high_50d is not None:
        raise ValueError("Window exceeded proven history")
    flags = [flag for flag in _TRIGGERS if getattr(row, flag)]
    key = None
    if flags:
        evidence = {k: repr(v) if isinstance(v, float) else v for k, v in
                    row.model_dump(exclude={"returns", "issuer_name", "ticker", "issues"}).items()}
        evidence["returns"] = {k: repr(v) for k, v in row.returns.items()}
        key = technical_signal(bind(security).listing_id, row.signal_session, flags, evidence)
    return row, flags, key
