"""Dated evidence assessments beside the frozen queue. Never assign trading decisions."""
from collections import Counter, defaultdict
from datetime import datetime, date
from math import isfinite
from statistics import median
import re


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def number(x):
    require(type(x) in (int, float, str) and isfinite(float(x)), "Missing or invalid measure")
    return float(x)


def positive(x):
    value = number(x)
    require(value > 0, "Positive denominator required")
    return value


def signal_review(q, signal, session, observed, benchmark, context=None):
    """Recheck price, participation, trigger and comparison. Each output is research only."""
    v = signal["evidence"]
    ident = signal["signal_id"]
    security = q["security"]
    require(q["event_id"] == q["source_record_id"] == ident and v["signal_session"] == session
            and q["source"] == v["exchange"] + " official EOD BhavCopy"
            and all(v[k] and v[k] == security[k] for k in ("exchange", "ticker", "series", "isin"))
            and re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", v["isin"]), "Source or listing mismatch")
    obs = datetime.fromisoformat(observed)
    require(obs.tzinfo is not None and obs.date() >= date.fromisoformat(session)
            and date.fromisoformat(v["history_end"]) < date.fromisoformat(session)
            and v["adjustment_verified"] is True and v["prior_sessions"] >= 20, "History held")
    close, last = positive(v["close"]), positive(v["previous_close"])
    move = 100 * (close / last - 1)
    vol, rv = positive(v["volume"]), positive(v["rvol20"])
    require(benchmark["price_session_date"] == session and v["rvol20_status"] == "Available",
            "Benchmark date or volume reference held")
    broad = number(benchmark["change_pct"])
    structure, directions, tests = [], set(), []
    tags = signal["triggers"]
    require(tags and len(tags) == len(set(tags)), "Trigger list invalid")
    for tag in tags:
        if tag == "volume_20d_high":
            ref = positive(v["prior_max_volume_20d"])
            require(vol > ref and v[tag] is True, "Volume high not reproduced")
            structure.append(f"{vol:,.0f} shares surpassed the previous 20-session maximum of {ref:,.0f}")
            tests.append("check whether elevated turnover persists after the volume peak")
        elif tag in ("ma50_cross_up", "ma50_cross_down"):
            ma, prev_ma = positive(v["ma50"]), positive(v["previous_ma50"])
            up = tag.endswith("_up")
            require(v["prior_sessions"] >= 50 and v["ma50_cross"] == tag[11:]
                    and ((close > ma and last <= prev_ma) if up else (close < ma and last >= prev_ma)),
                    "Average crossing not reproduced")
            directions.add(1 if up else -1)
            structure.append(f"close crossed {'above' if up else 'below'} MA50 {ma:.4f} (prior MA50 {prev_ma:.4f})")
            tests.append(f"check for a close back {'below' if up else 'above'} the crossed average")
        elif tag in ("breakout_20d", "breakdown_20d", "breakout_50d", "breakdown_50d"):
            up = tag.startswith("breakout")
            n = int(tag[-3:-1])
            level = "high" if up else "low"
            ref = positive(v[f"prior_{level}_{n}d"])
            require(v["prior_sessions"] >= n and v[tag] is True and (close > ref if up else close < ref),
                    "Range crossing not reproduced")
            directions.add(1 if up else -1)
            structure.append(f"close {'above' if up else 'below'} the prior {n}-session {level} {ref:g}")
            tests.append(f"watch for a return inside the {n}-session range at {ref:g}")
        else:
            raise ValueError("Unrecognized trigger")
    require(len(directions) <= 1, "Conflicting levels")
    bias = next(iter(directions), 0)
    evidence = {"close": close, "previous_close": last, "change_pct": move, "volume": vol,
                "rvol20": rv, "vs_nifty50_pp": move - broad, "session": session,
                "observed": observed, "release_time": "N/A", "triggers": tags}
    gaps = []
    peers, contrasts, opposite = [], [], []
    c = context or {}
    if context is not None:
        require(c["session"] == session and c["identity"] == [v[k] for k in ("exchange","ticker","series","isin")]
                and not c["hold"] and abs(number(c["move"]) - move) < .0001, "Context mismatch")
        peers = c["peer_set"]
        require(1 <= len(peers) <= 3 and len({x["isin"] for x in peers} | {v["isin"]}) == len(peers)+1,
                "Missing or repeated comparator")
        for w in ("1", "3", "5", "20"):
            if w == "20" and (c["periods"].get(w) is None or any(p["returns"].get(w) is None for p in peers)):
                gaps.append("20-session peer comparison unavailable")
                continue
            own = number(c["periods"][w])
            if w == "1":
                require(abs(own - move) < .0001, "Return mismatch")
            peer = median(number(p["returns"][w]) for p in peers)
            delta = own - peer
            contrasts.append(dict(sessions=int(w), issuer_pct=own, peer_pct=peer, relative_pp=delta))
            if bias and bias * delta <= 0:
                opposite.append(f"{w}-session relative change {delta:+.2f} pp")
        evidence.update(peer_comparisons=contrasts, industry=c["industry"], peer_set=peers,
                        historical_industry_medians=c["industry_medians"], comparison_basis=c["basis"])
        if c.get("historical_sector_medians"):
            evidence.update(historical_sector=c["sector"], historical_sector_medians=c["historical_sector_medians"],
                            historical_reference_sha256=c["reference_sha256"])
            gaps.append("Historical cohorts only. Current classification and operating comparability unverified.")
        if c.get("index_windows"):
            evidence["sector_comparison"] = c["index_windows"]
        if c.get("turnover_quality") == "Observed":
            evidence["turnover_ratio20"] = positive(c["ratio"])
        else:
            gaps.append("Turnover held for separate source verification")
    else:
        gaps.append("Operating peer comparison not supplied")
    pct = v.get("delivery_pct")
    if c.get("delivery_pct"):
        require(pct is None or abs(number(pct)-number(c["delivery_pct"])) < .0001, "Delivery conflict")
        pct = number(c["delivery_pct"])
    if pct is not None:
        require(0 <= number(pct) <= 100, "Invalid delivery percentage")
        evidence["delivery_pct"] = pct
    else:
        gaps.append("Delivery percentage unavailable")
    dr = v.get("delivery_vs_20d_mean_ratio")
    if dr is None and c.get("del_ratio"):
        dr = number(c["del_ratio"])
    if dr is not None:
        require(number(dr) >= 0, "Invalid delivery comparison")
        evidence["delivery_quantity_vs_mean"] = dr
        if dr < 1:
            opposite.append(f"delivered quantity only {dr:.2f} times its 20-session mean")
    else:
        gaps.append("No verified 20-session delivery comparison")
    if rv < 1:
        opposite.append(f"volume only {rv:.2f} times normal")
    if bias and bias * (move - broad) <= 0:
        opposite.append(f"relative move against Nifty 50 {move-broad:+.2f} pp")
    if move >= 5:
        opposite.append(f"the {move:.2f}% advance already prices in demand and raises reversal risk")
    mechanism = ("Demand cleared a price reference. Holding it depends on buyers absorbing supply on a retest."
                 if bias == 1 else "Selling took the close through a price reference. Further weakness depends on supply continuing after the break."
                 if bias == -1 else "Volume rose to a new local high without a range or average break. Two-sided turnover can reflect a transfer of inventory.")
    if not bias:
        opposite.append(f"the {move:+.2f}% close gives no independent confirmation of persistent order flow")
    if not opposite:
        opposite.append(f"at {rv:.2f} times normal volume a one-session imbalance can exhaust itself on a retest")
    relative = f"{move-broad:+.2f} pp against Nifty 50"
    if contrasts:
        relative += f", {contrasts[0]['relative_pp']:+.2f} pp against the comparator median"
        if bias:
            n = sum(x["relative_pp"] * bias > 0 for x in contrasts[:3])
            relative += f". Relative performance supports the break in {n} of 3 short windows"
    return dict(status="Assessed", route="Momentum", event_id=ident, facts=". ".join(structure),
                prior_response=f"{last:g} to {close:g} ({move:+.2f}%), RVOL20 {rv:.2f}x. {relative}.",
                evidence=evidence, mechanism=mechanism, opposing=" | ".join(opposite),
                direction={1:"Observed upward break", -1:"Observed downward break", 0:"Volume only"}[bias]
                + ". Continuation uncertain.", next_check=" | ".join(tests),
                extension_review=move >= 5, materiality="Unverified", surprise="Unknown",
                gaps=gaps+["No later session used for persistence. Flow motive unverified."],
                access="Unknown", forecast_credit=False, trade_clearance=False)


def technical_queue(digest, contexts=None):
    """Return a supplemental ledger without mutating the report or treating a counter as evidence."""
    scan = digest.get("momentum_scan") or {}
    obs = scan.get("observations") or []
    index = {x["signal_id"]: x for x in obs}
    items = [x for x in digest["triage_summary"]["pending_items"]
             if x["source"] in ("NSE official EOD BhavCopy", "BSE official EOD BhavCopy")]
    counts = Counter(x["event_id"] for x in items)
    seen = Counter(x["signal_id"] for x in obs)
    from titan.pipeline.sector_context import signal_contexts
    supplied = signal_contexts(digest) if contexts is None else {}
    answers = []
    for q in items:
        key = q["event_id"]
        try:
            require(seen[key] == counts[key] == 1, "Signal ambiguity")
            answer = signal_review(q, index[key], scan["signal_session"], scan["observed_at"],
                                   digest["market_context"]["indices_snapshot"]["NIFTY 50"],
                                   contexts[key] if contexts is not None else supplied.get(key))
        except (ValueError, KeyError, TypeError, ArithmeticError, AttributeError) as exc:
            answer = dict(status="Pending", issue=str(exc), event_id=key, trade_clearance=False,
                          forecast_credit=False, next_check=q.get("next_checkpoint") or "Recheck the dated signal evidence")
        answers.append(dict(answer, decision_id=q["decision_id"], security=q["security"]))
    return dict(rows=answers, counts=dict(Counter(r["status"] for r in answers)), trade_clearance=False,
                forecast_credit=False, unlinked_observations=sorted(set(index)-set(counts)))
