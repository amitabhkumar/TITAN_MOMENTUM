"""Build an effective research view independently of the immutable run and decision ledgers."""
from collections import defaultdict
from hashlib import sha256
from pathlib import Path
import sqlite3

from titan.common.identity import candidate_id


def effective_cases(observations):
    """Match discovery's one case per event and one Hybrid per same-listing event and signal.

    This is a retrospective research index. No ranking, trading permission, or issued call.
    The input must be a single session with exactly one disposition per stable event.
    """
    groups = defaultdict(list)
    unique = set()
    sessions = set()
    for row in observations:
        eid = row["event"]
        sessions.add(row["session"])
        if (not eid or eid in unique or not row["listing"] or not row["session"]
                or len(sessions) != 1 or row["state"] not in {"routine", "assessed", "pending"}
                or row["kind"] not in {"Technical signal", "Deal", "Release"}):
            raise ValueError("Ambiguous event or session in effective view")
        unique.add(eid)
        if row["state"] != "routine":
            groups[row["listing"]].append(row)
    result = []
    for lid, rows in sorted(groups.items()):
        bucket = {r["event"] for r in rows}
        signals = [r for r in rows if r["kind"] == "Technical signal"]
        if len(signals) > 1:
            raise ValueError("Consolidate correlated technical triggers before indexing")
        for r in sorted(rows, key=lambda entry: entry["event"]):
            signal = r["kind"] == "Technical signal"
            routes = [("Momentum" if signal else "Event", [r])]
            if signals and not signal:
                routes.append(("Hybrid", [r, *signals]))
            for route, members in routes:
                ids = sorted(p["event"] for p in members)
                result.append(dict(candidate=candidate_id(lid, ids, route), route=route,
                    listing=lid, event_ids=ids, context_event_ids=sorted(bucket - set(ids)),
                    pending=any(p["state"] == "pending" for p in members),
                    late=any(p["late"] for p in members), forecast_eligible=False))
    return result


def open_review(path, expected_hash, price_session):
    """Verify the exact private snapshot and session before reading it. Never write through it."""
    source = Path(path)
    raw = source.read_bytes()
    if sha256(raw).hexdigest() != expected_hash:
        raise ValueError("Research data hash mismatch")
    db = sqlite3.connect(":memory:")
    try:
        db.deserialize(raw)
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA query_only=ON")
        if (db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]
                or db.execute("PRAGMA foreign_key_check").fetchone()
                or db.execute("SELECT DISTINCT session FROM events").fetchall() != [(price_session,)]
                or db.execute("SELECT DISTINCT session FROM measurements").fetchall() != [(price_session,)]
                or db.execute("SELECT count(*) FROM events").fetchone()[0] == 0
                or db.execute("SELECT 1 FROM cases WHERE forecast_eligible != 0").fetchone()):
            raise ValueError("Invalid or inapplicable research snapshot")
        return db
    except Exception:
        db.close()
        raise
