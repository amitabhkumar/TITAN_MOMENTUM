"""One checked prior-close basis for discovery, context, baselines and exports."""
from collections import Counter
from math import isfinite


def bind(staged, scan):
    """Bind only checked prior sessions. Keep identity and activity on held rows."""
    staged.price_basis = {}
    staged.price_reference_holds = []
    keys = Counter((r.exchange, r.ticker, r.series, r.signal_session) for r in scan.listings)
    for r in scan.listings:
        key = r.exchange, r.ticker, r.series, r.signal_session
        price = r.previous_close
        if keys[key] != 1:
            reason = "Ambiguous dated listing"
        elif r.signal_session != scan.signal_session:
            reason = "Session mismatch"
        elif not r.adjustment_verified:
            reason = "Corporate-action basis unverified"
        elif not r.prior_sessions:
            reason = "No comparable prior session. A listing reference is not a close."
        elif price is None or not isfinite(price) or price <= 0:
            reason = "Missing or invalid prior close"
        elif not isfinite(r.close) or r.close <= 0:
            reason = "Invalid signal close"
        else:
            staged.price_basis[key] = r
            continue
        staged.price_reference_holds.append(dict(
            exchange=r.exchange, symbol=r.ticker, series=r.series, isin=r.isin,
            session=r.signal_session, close=r.close, volume=r.volume,
            previous_close=None, return_pct=None, reason=reason))


def prior(staged, venue, row, isin=None):
    basis = getattr(staged, "price_basis", None)
    if basis is None:
        # Callers outside a dated discovery scan retain their original contract.
        return row.prev_close
    ticker = row.symbol if venue == "NSE" else row.scrip_code
    key = venue, ticker, row.series, row.bar.session_date
    checked = basis.get(key)
    if (checked is None or row.bar.close != checked.close or row.bar.volume != checked.volume
            or (isin and isin != checked.isin and isin != "NSE:" + ticker)):
        return None
    return checked.previous_close


def response(staged, venue, row, isin):
    price = prior(staged, venue, row, isin)
    if not price or price <= 0 or row.bar.close is None:
        return None
    return round((row.bar.close - price) / price * 100.0, 2)
