"""Dated, non-predictive technical review of individual signals under SOP V3 section 2.

The inputs are validated market measurements and explicit comparators. No thresholds
for selection, probabilities, trade permissions or operating-peer approvals are produced.
"""
from datetime import datetime, timedelta, timezone
from math import isclose, isfinite
from statistics import median


def require(ok, message):
    if not ok:
        raise ValueError(message)


def valid(number):
    return type(number) in (float, int) and isfinite(number)


def same(a, b):
    return valid(a) and valid(b) and isclose(a, b, rel_tol=1e-8, abs_tol=1e-6)


def check_data(p, observed, sector, market, peers, *, retrospective=False):
    moment = datetime.fromisoformat(observed)
    ist = timezone(timedelta(hours=5, minutes=30))
    require(moment.utcoffset() is not None, "Naive observation time")
    day = moment.astimezone(ist).date()
    session = datetime.strptime(p["signal_session"], "%Y-%m-%d").date()
    require(day >= session if retrospective else day == session,
            "Signal observation outside the dated session")
    require(p["adjustment_verified"] is True and p["prior_sessions"] >= 20, "Unverified history")
    for key in ("previous_close", "open", "low", "high", "close", "volume", "mean_volume", "ma20",
                "prior_high_20d", "prior_low_20d"):
        require(valid(p[key]) and p[key] > 0, "Invalid " + key)
    c, prev, op, high, low = (p[k] for k in ("close", "previous_close", "open", "high", "low"))
    require(low <= min(op, c) <= max(op, c) <= high, "Invalid session range")
    require(same(100 * (c / prev - 1), p["returns"]["1"]) and same(p["volume"]/p["mean_volume"], p["rvol20"]),
            "Price or participation disagrees with denominator")
    require(valid(p["prior_rise_pct"]), "Prior move unavailable")
    if p["delivery_shares"] is not None:
        require(0 <= p["delivery_shares"] <= p["volume"] and
                same(100*p["delivery_shares"]/p["volume"], p["delivery_pct"]), "Invalid delivery")
        if p["delivery_vs_20d_mean_ratio"] is not None:
            require(p["mean_delivery"] and same(p["delivery_shares"]/p["mean_delivery"],
                    p["delivery_vs_20d_mean_ratio"]), "Delivery baseline inconsistent")
    else:
        require(p["delivery_pct"] is None and p["delivery_vs_20d_mean_ratio"] is None, "Orphan delivery data")
    require(1 <= len(peers) <= 3 and p["isin"] not in peers, "No independent peer set")
    for data in [p["returns"], sector, market, *peers.values()]:
        require(all(valid(data.get(k)) for k in ("1","3","5")), "Missing aligned short window")
        require("20" not in data or valid(data["20"]), "Invalid optional return")
    for n in (20, 50):
        up, down = p[f"prior_high_{n}d"], p[f"prior_low_{n}d"]
        flags = p[f"breakout_{n}d"], p[f"breakdown_{n}d"]
        if n == 50 and up is None and down is None:
            require(flags == (None, None) and p["ma50_cross"] is None, "Orphan 50-session flag")
            continue
        require(valid(up) and valid(down) and p["prior_sessions"] >= n and 0 < down <= up and flags == (c > up, c < down),
                "Unverified range signal")
    require(p["volume_20d_high"] == (p["volume"] > p["prior_max_volume_20d"]), "Volume high mismatch")
    require(p["ma50_cross"] in (None, "up", "down", "none"), "Invalid moving average flag")
    if p["ma50_cross"] in ("up", "down"):
        require(p["ma50"] and p["previous_ma50"] and
                ((p["ma50_cross"] == "up" and c > p["ma50"] and prev <= p["previous_ma50"]) or
                 (p["ma50_cross"] == "down" and c < p["ma50"] and prev >= p["previous_ma50"])),
                "Unverified moving average cross")


def review_signal(p, observed, benchmark, sector, market, peers, *, retrospective=False):
    """Describe past strength and test opposing evidence. Keep future direction open."""
    require(benchmark.strip() and p.get("issuer_name") and p.get("isin"), "Missing issuer or benchmark")
    check_data(p, observed, sector, market, peers, retrospective=retrospective)
    c, op, lo, hi = (p[k] for k in ("close","open","low","high"))
    ret = p["returns"]
    refs = {}
    for k in ("1", "3", "5", "20"):
        if k not in ret or k not in sector or k not in market:
            continue
        group = {i: v[k] for i, v in peers.items() if k in v}
        refs[k] = dict(stock=ret[k], sector=sector[k], nifty50=market[k],
                       above_sector_pp=ret[k]-sector[k], above_market_pp=ret[k]-market[k],
                       peers=group, median_peer=median(group.values()) if group else None,
                       above_peer_median_pp=ret[k]-median(group.values()) if group else None,
                       peers_beaten=sum(ret[k] > v for v in group.values()))
    flags = [k for k in ("breakout_20d", "breakdown_20d", "breakout_50d", "breakdown_50d",
                         "volume_20d_high") if p[k]]
    cross = p["ma50_cross"]
    if cross in ("up", "down"):
        flags.append("ma50_cross_"+cross)
    require(flags, "No remaining signal after adjustment")
    above = p["breakout_20d"]
    below = p["breakdown_20d"]
    if above or below:
        n = 50 if p["breakout_50d"] or p["breakdown_50d"] else 20
        ref = p[f"prior_{'high' if above else 'low'}_{n}d"]
        label = f"{n}-session " + ("breakout" if above else "breakdown")
        mechanism = ("Demand cleared the prior high. A retest checks whether supply returns at the old ceiling."
                     if above else "Selling cleared the prior low. A recovery above that floor would weaken the breakdown.")
        sustain = f"Check whether a later close holds {'above' if above else 'below'} the earlier boundary of INR {ref:g}."
        sign = 1 if above else -1
    elif cross in ("up","down"):
        sign = 1 if cross == "up" else -1
        ref = p["ma50"]
        label = "MA50 cross " + cross
        mechanism = ("The close regained the 50-session average" if sign == 1 else "The close lost the 50-session average")
        mechanism += f" while remaining inside the prior 20-session range of INR {p['prior_low_20d']:g} to {p['prior_high_20d']:g}."
        sustain = f"Test a repeat close {'above' if sign == 1 else 'below'} the updated MA50 and compare participation."
    else:
        label = "Volume high within range"
        ref = p["ma20"]
        sign = (ret["1"] > 0) - (ret["1"] < 0)
        mechanism = (f"Turnover in shares exceeded the previous peak of {p['prior_max_volume_20d']:,}, "
                     f"but the close remained between INR {p['prior_low_20d']:g} and {p['prior_high_20d']:g}. "
                     "Two-way transfers can produce this activity without sustained demand.")
        sustain = "Test for a range exit on sustained turnover. Review disclosed offsetting transactions."
    horizon = ("1", "3", "5")
    strength = [refs[k]["above_sector_pp"] for k in horizon]
    vs = [refs[k]["above_peer_median_pp"] for k in horizon]
    if all(x > 0 for x in strength + vs):
        relative = "Ahead of both comparators across all three windows"
    elif all(x < 0 for x in strength + vs):
        relative = "Behind both comparators across all three windows"
    elif strength[0] * vs[0] < 0:
        relative = "Sector and peer comparisons disagree on the day"
    elif strength[0] * strength[2] < 0 or vs[0] * vs[2] < 0:
        relative = "One-day relative performance reverses the five-session comparison"
    else:
        relative = "The relative record varies across horizons or includes ties"
    flow = f"{p['volume']:,} shares versus {p['mean_volume']:,.2f} prior mean ({p['rvol20']:.2f}x)."
    delivery = p["delivery_vs_20d_mean_ratio"]
    if delivery is None:
        flow += " No comparable delivery baseline. Turnover alone cannot distinguish holding from churn."
    else:
        flow += f" Delivery {p['delivery_pct']:.2f}% of volume and {delivery:.2f}x its prior quantity mean."
        if delivery < p["rvol20"]:
            flow += " The delivered share of volume is below its 20-session aggregate share."
        elif delivery > p["rvol20"]:
            flow += " The delivered share of volume exceeds its 20-session aggregate share."
    oc = 100*(c/op-1)
    location = (c-lo)/(hi-lo) if hi > lo else None
    close_note = ("Single-price session. No intraday range confirms execution."
                  if location is None else f"Close at {100*location:.1f}% of the low-to-high range.")
    adverse = [(sign*(ret[k]-v), k, label2, ret[k]-v)
               for k in horizon for label2,v in [(benchmark,sector[k]),("peer median",refs[k]["median_peer"])]]
    _, window, against, spread = min(adverse)
    if not sign:
        opposition = "The close was unchanged despite record activity. Two-way churn and transfers remain plausible."
    elif sign*oc < 0:
        opposition = f"From the open the stock moved {oc:+.2f}%, against the structural move. An opening gap can disguise a reversal."
    elif sign*spread < 0:
        opposition = f"The {window}-session spread against {against} was {spread:+.2f} pp, opposing the move. Sector rotation is an alternative explanation."
    elif location is None:
        opposition = "No intraday price range was established. A one-price print can overstate executable demand or supply."
    elif p["rvol20"] < 1:
        opposition = f"Volume was {100*(1-p['rvol20']):.1f}% below its prior mean. Limited participation can make the move fragile."
    elif delivery is None or delivery < p["rvol20"]:
        opposition = "Delivery gives less support than gross turnover. Short-lived trading can exaggerate the move."
    else:
        opposition = f"The smallest aligned advantage was {abs(spread):.2f} pp over {window} sessions against {against}. A reversal or a single large transfer could erase it."
    extend = ret["1"] >= 5 or p["prior_rise_pct"] >= 5
    leadership = ("Outperformed sector and peer median across all short windows. Test persistence on a retest."
                  if all(x > 0 for x in strength + vs) else
                  "Lagged sector and peer median across all short windows. Sector strength alone cannot support this name."
                  if all(x < 0 for x in strength + vs) else
                  "No consistent lead over both benchmarks. Sector participation or a temporary reversal remains possible.")
    return dict(retrospective_only=retrospective, leadership=leadership, setup=label, flags=flags, close=c, reference=ref, distance_pct=100*(c/ref-1),
                day_pct=ret["1"], prior_day_pct=p["prior_rise_pct"], open_close_pct=oc,
                gap_pct=100*(op/p["previous_close"]-1), close_location=location, range_read=close_note,
                response=f"Prior day {p['prior_rise_pct']:+.2f}%, signal day {ret['1']:+.2f}%, five sessions {ret['5']:+.2f}%.",
                participation=flow, mechanism=mechanism, benchmark=benchmark, relative=relative,
                sector_spreads_pp=strength, peer_median_spreads_pp=vs, comparisons=refs,
                countercase=opposition, extension_review=extend,
                extension=("A rise reached 5%. Check exhaustion against delivery, the opening gap and follow-through." if extend
                           else "Neither of the last two session returns reached +5%."),
                next_test=sustain, surprise="Unknown", economic_materiality="Unverified",
                direction="Uncertain", direction_reason=label + " on " + p["signal_session"] + ". " + relative + ". " + sustain)
