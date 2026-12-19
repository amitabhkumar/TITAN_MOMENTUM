"""Restore dated learning evidence. Frozen picks never acquire outcome fields on disk."""
from datetime import date, datetime, time
from hashlib import sha256
import json
import math

from titan.common.calendar_gate import IST, previous_trading_day
from titan.storage.scan_inputs import BASELINE, RECALL, validated_snapshot

RESULT = "baseline_closes.json"


def verified_input(staging, path, cutoff):
    raw = path.read_bytes()
    receipt = staging.parent / ".scan_inputs.json"
    if receipt.is_file():
        doc = json.loads(receipt.read_bytes())
        proof = doc["verified"][str(path.relative_to(staging))]
        if (proof["sha256"] != sha256(raw).hexdigest()
                or datetime.fromisoformat(proof["modified_at"]) > cutoff):
            raise ValueError("Restored snapshot version mismatch")
    return raw


def prior_recall(staging, session, cutoff, summary):
    signal = previous_trading_day(session)
    path = staging / "pipeline-postmarket" / signal / RECALL
    previous = summary.get("latest_postmarket_recall")
    try:
        if path.is_file():
            raw = verified_input(staging, path, cutoff)
            actual = validated_snapshot(RECALL, raw, date.fromisoformat(signal), cutoff).model_dump(mode="json")
            if (isinstance(previous, dict) and previous.get("session_date") == signal
                    and validated_snapshot(RECALL, json.dumps(previous), date.fromisoformat(signal),
                                           cutoff).model_dump(mode="json") != actual):
                raise ValueError("Conflicting summary and dated recall")
            return actual
        created = datetime.fromisoformat(summary["generated_at_ist"])
        if created > cutoff or created < datetime.combine(date.fromisoformat(signal), time(15, 30), IST):
            return None
        return validated_snapshot(RECALL, json.dumps(previous), date.fromisoformat(signal), cutoff).model_dump(mode="json")
    except (KeyError, ValueError, OSError, AttributeError, TypeError):
        return None


def save_closes(staging, day, data, cutoff):
    """Record only comparable observed returns for a previously frozen baseline."""
    prior = previous_trading_day(day)
    path = staging / "pipeline-evening" / prior / BASELINE
    if not path.is_file():
        return
    raw = verified_input(staging, path, cutoff)
    base = validated_snapshot(BASELINE, raw, date.fromisoformat(prior), cutoff)
    rows = {}
    for p in base.top5_positive + base.top5_negative:
        key = p.exchange, p.ticker, p.series, p.isin, day
        entry = data.momentum_by_listing.get(key)
        proof = data.history_health.get("receipts", {}).get(day, {}).get(p.exchange, {})
        if (entry and entry.adjustment_verified and entry.adjustment_status == "Verified"
                and entry.previous_close and entry.previous_close > 0 and proof.get("sha256")):
            rows[p.isin] = dict(exchange=p.exchange, ticker=p.ticker, series=p.series,
                                previous=entry.previous_close, close=entry.close, source=proof)
    if rows:
        out = staging / "pipeline-postmarket" / day / RESULT
        out.parent.mkdir(parents=True, exist_ok=True)
        payload = dict(session=day, baseline_sha256=sha256(raw).hexdigest(),
                       cutoff=cutoff.isoformat(), rows=rows)
        if not out.exists():
            with out.open("x") as stream:
                json.dump(payload, stream, allow_nan=False)


def measured(base, original, payload, cutoff):
    record = json.loads(payload)
    day = date.fromisoformat(base.session_date)
    at = datetime.fromisoformat(record["cutoff"])
    if (record["baseline_sha256"] != sha256(original).hexdigest() or record["session"] != str(day)
            or not datetime.combine(day, time(15, 30), IST) <= at <= cutoff):
        raise ValueError("Wrong baseline, result date or cutoff")
    result = base.model_copy(deep=True)
    for pick in result.top5_positive + result.top5_negative:
        row = record["rows"][pick.isin]
        previous, closing = row["previous"], row["close"]
        proof = row["source"]
        if (any(row[key] != getattr(pick, key) for key in ("exchange","series","ticker"))
                or not all(math.isfinite(v) and v > 0 for v in (previous, closing))
                or len(proof["sha256"]) != 64
                or not datetime.combine(day, time(15, 30), IST) <= datetime.fromisoformat(proof["available_at"]) <= at):
            raise ValueError("Unverified baseline result")
        pick.realized_daily_return_pct = 100 * (closing / previous - 1)
        pick.realized_signed_return_pct = pick.realized_daily_return_pct * (1 if pick.side == "Positive" else -1)
    return result
