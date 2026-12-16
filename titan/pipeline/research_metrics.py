"""Reference A projections. Keep nulls and explain every missing or quarantined field."""
from titan.common.identity import listing_id


def metric_snapshot(row, as_of, sector, turnover, evidence_id):
    key = listing_id(row.exchange, row.isin if row.exchange == "NSE" else row.ticker, row.series)
    verified = row.adjustment_verified and row.adjustment_status == "Verified"
    count = row.prior_sessions if verified else None
    values = dict(
        open_inr=row.open, high_inr=row.high, low_inr=row.low, close_inr=row.close,
        previous_close_inr=row.previous_close, ma20_inr=row.ma20, ma50_inr=row.ma50,
        prior_high20_inr=row.prior_high_20d, prior_low20_inr=row.prior_low_20d,
        prior_high50_inr=row.prior_high_50d, prior_low50_inr=row.prior_low_50d,
        ma20_distance_pct=(row.close/row.ma20 - 1)*100 if row.ma20 else None,
        ma50_distance_pct=(row.close/row.ma50 - 1)*100 if row.ma50 else None,
        giveback_pct=row.giveback_pct, volume_shares=row.volume, delivery_shares=row.delivery_shares,
        prior_volume_sessions=count, prior_delivery_sessions=row.prior_delivery_sessions if verified else None,
        prior_range_sessions=count, close_sessions_including_signal=count+1 if verified else None,
        reported_turnover_inr=turnover, proxy_turnover_inr=row.volume*row.close if turnover is None else None,
        prior20_mean_volume_shares=row.mean_volume, prior20_mean_delivery_shares=row.mean_delivery,
        delivery_vs_prior20_ratio=row.delivery_vs_20d_mean_ratio, rvol20=row.rvol20,
        breakout20=row.breakout_20d, breakdown20=row.breakdown_20d,
        breakout50=row.breakout_50d, breakdown50=row.breakdown_50d, delivery_pct=row.delivery_pct,
        close_location=row.close_location)
    values.update({f"return_{n}_pct": row.returns.get(str(n)) for n in (1, 2, 3, 5, 20)})
    issues = [issue.model_dump() for issue in row.issues]
    if not verified and not any(issue["status"] == "Quarantined" for issue in issues):
        dependent = [k for k in values if k.startswith(("previous_", "ma", "prior", "breakout",
            "breakdown", "return_", "rvol", "delivery_vs_", "close_sessions"))]
        issues.append(dict(fields=dependent, status="Quarantined", reason="Unverified corporate-action basis"))
    covered = {field for issue in issues for field in issue["fields"]}
    for field in covered:
        values[field] = None
    if turnover is not None:
        issues.append(dict(fields=["proxy_turnover_inr"], status="N/A", reason="Reported turnover available"))
        covered.add("proxy_turnover_inr")
    missing = [key for key, value in values.items() if value is None and key not in covered]
    if missing:
        issues.append(dict(fields=missing, status="Missing",
                           reason="No verified value or insufficient comparable history"))
    return dict(snapshot_id=f"metrics.{key}.{row.signal_session}", listing_id=key,
                signal_session=row.signal_session, as_of=as_of, evidence_ids=[evidence_id],
                adjustment_status=row.adjustment_status,
                adjustment_basis=("Dated action coverage and comparable history" if verified
                                  else "Unverified action coverage. Historical comparisons withheld."),
                values=values, issues=issues, sector=sector,
                sector_status="Partial" if sector else "Missing", peer_status="Missing", comparisons=[],
                context_gaps=["No verified peer comparison. Sector index and global context incomplete."])


def reported_turnover(data):
    amounts = {("NSE", r.symbol, r.series): r.turnover_lacs * 100000
               for r in data.nse_equity_rows if r.turnover_lacs is not None}
    amounts.update({("BSE", r.scrip_code, r.series): r.turnover_value
                    for r in data.bse_equity_rows if r.turnover_value is not None})
    return amounts


def compare_peers(data, metrics, securities):
    """Same basic industry and aligned windows. A comparator is not a forecast."""
    from collections import Counter
    from math import isfinite, log
    sessions = data.history_health.get("sessions", [])
    if len(sessions) < 21 or len(set(sessions[:21])) != 21:
        return
    counts = Counter(securities[key].isin for key in metrics)
    buckets = {}
    for key, row in metrics.items():
        sec = securities[key]
        basic = data.industry_by_isin.get(sec.isin)
        info = getattr(data, "classifications", {}).get(sec.isin, {})
        if (sec.identity_state == "Verified" and basic and row["sector"] and counts[sec.isin] == 1
                and row["adjustment_status"] == "Verified"
                and row.get("signal_session", sessions[0]) == sessions[0]):
            buckets.setdefault((row["sector"], info.get("industry"), basic), []).append(key)

    def number(v):
        return type(v) in (int, float) and isfinite(v)

    def turnover(k):
        amount = metrics[k]["values"].get("reported_turnover_inr")
        return log(amount) if number(amount) and amount > 0 else None

    def issuer(k):
        # Indian corporate ISINs share the issuer component across equity classes.
        isin = securities[k].isin
        return isin[:7] if isin and len(isin) == 12 and isin.startswith("INE") else isin

    for (_, _, basic), group in buckets.items():
        for key in group:
            row = metrics[key]
            peers = {}
            for other in sorted(group):
                if issuer(key) == issuer(other):
                    continue
                values = []
                for n in (1, 3, 5, 20):
                    attr = f"return_{n}_pct"
                    stock = row["values"].get(attr)
                    comparator = metrics[other]["values"].get(attr)
                    if not number(comparator):
                        comparator = None
                    excess = stock - comparator if number(stock) and comparator is not None else None
                    values.append(dict(sessions=n, start_session=sessions[n], end_session=sessions[0],
                                       comparator_pct=comparator, excess_pp=excess,
                                       gap=None if excess is not None else "Comparable closes missing"))
                if any(v["excess_pp"] is not None for v in values):
                    peers[other] = values
            def aligned(k):
                return sum(v["excess_pp"] is not None for v in peers[k][:3])

            chosen = sorted(peers, key=lambda k: (-aligned(k), k))
            if len(chosen) > 3:
                own = turnover(key)
                if own is None:
                    continue
                chosen = sorted((k for k in chosen if turnover(k) is not None),
                                key=lambda k: (-aligned(k), abs(turnover(k)-own), k))
            represented = set()
            for other in chosen:
                if issuer(other) in represented:
                    continue
                represented.add(issuer(other))
                if len(represented) > 3:
                    break
                peer = securities[other]
                row["comparisons"].append(dict(kind="Peer", name=f"{basic} / {peer.ticker} {peer.series}",
                    peer_listing_id=other, evidence_ids=["market-history", "sector-map"],
                    returns=peers[other], peer_results_status="Missing"))
                row["peer_status"] = "Partial"
