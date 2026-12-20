"""Reconcile a primary listing roster independently of collector success."""
from titan.schemas.sop_v3_models import RouteStatus


def screened(data, scan):
    """Exact coverage of each measurement, independent of the discovery union."""
    counts = {1: len(getattr(data, "verified_mover_isins", None) or ())}
    for rid, fields in MEASURES.items():
        counts[rid] = sum(row.adjustment_verified and all(getattr(row, k, None) is not None for k in fields)
                          for row in (scan.listings if scan else ()))
    return counts


MEASURES = {2: ("rvol20",), 3: ("delivery_pct", "delivery_vs_20d_mean_ratio"),
            4: ("ma20", "ma50", "prior_high_20d", "prior_low_20d", "prior_high_50d", "prior_low_50d")}


def confirmed(data, scan, routes, scheduled, cutoff):
    data.checked_routes = set()
    history = data.history_health or {}
    if (not scan or scan.gaps or data.price_load_errors or cutoff != scheduled
            or history.get("core_files_verified") is not True or scan.cutoff != cutoff
            or len(scan.listings) != scan.listing_count or not scan.listings):
        return
    session = history["signal_session"]
    if not all(history["receipts"][session].get(k, {}).get("available_at")
               for k in ("NSE", "BSE", "delivery")):
        return
    roster = {i for i, listings in data.universe._by_isin.items() if listings}
    actual = {r.isin for r in scan.listings}
    if (not data.nse_equity_rows or not data.bse_equity_rows or not roster or roster != actual
            or len(actual) != len(scan.listings) or data.conflicts
            or any(not r.adjustment_verified or r.signal_session != session for r in scan.listings)):
        return
    counts = screened(data, scan)
    for route in routes:
        if route.route_id not in counts:
            continue
        if route.route_id == 1 and actual != getattr(data, "verified_mover_isins", None):
            continue
        if counts[route.route_id] == len(actual):
            route.status = RouteStatus.DONE
            route.source = f"Reconciled NSE and BSE primary listings and history. {len(actual)} measured issuers."
            route.window = session
            data.checked_routes.add(route.route_id)

