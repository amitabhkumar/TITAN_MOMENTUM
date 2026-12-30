"""One-attempt checkpoint policy shared by Cloud Storage and local SQLite.

A receipt authenticates no source by itself. Supply independent verified input
and output digests. A reused stage retains its original times and earns no
publication, coverage, issuance or forecast credit.
"""
from contextlib import closing, contextmanager
from datetime import date, datetime
from hashlib import sha256
import json
import os
import re
import secrets
import sqlite3

from titan.pipeline.review_contract import IST, MODES, digest, parse


def _check(ok, reason):
    if not ok:
        raise ValueError(reason)


def _stamp(t):
    _check(isinstance(t, datetime) and t.utcoffset() is not None, "missing timestamp offset")
    return t.astimezone(IST).isoformat(timespec="microseconds")


def _hashes(items):
    _check(isinstance(items, dict) and all(
        isinstance(k, str) and k.strip() and isinstance(v, str) and re.fullmatch("[0-9a-f]{64}", v)
        for k, v in items.items()), "invalid stage references")
    return dict(items)


def stage_key(*, stage, session, mode, scope, code_sha256, schema, inputs, start, cutoff, parents=None):
    """Use original source times. Parent values are receipt hashes returned by finish."""
    start, cutoff = _stamp(start), _stamp(cutoff)
    _check(all(type(x) is str and x and x.strip() == x for x in (stage, scope, schema))
           and mode in MODES and date.fromisoformat(session).isoformat() == session == cutoff[:10]
           and start <= cutoff and inputs, "invalid stage scope")
    _hashes({"code": code_sha256})
    return dict(stage=stage, session=session, mode=mode, scope=scope, code_sha256=code_sha256,
                schema=schema, inputs=_hashes(inputs), start=start, cutoff=cutoff,
                parents=_hashes({} if parents is None else parents))


def _identity(spec):
    fields = dict(spec)
    for field in ("start", "cutoff"):
        fields[field] = datetime.fromisoformat(fields[field])
    _check(stage_key(**fields) == spec, "noncanonical key")
    return digest(spec), digest([spec[k] for k in ("session", "mode", "scope", "stage")])


def _load(db, key, now, checked):
    """Reject a changed, incomplete or superseded ancestor even if its bytes match."""
    if key in checked:
        return checked[key]
    row = db.row(key)
    _check(row is not None, "missing checkpoint")
    _check(row["state"] == "VERIFIED", row["state"])
    spec = parse(row["spec"])
    _check(_identity(spec) == (key, row["slot"]), "changed stage key")
    _check(db.latest(row["slot"])["seq"] == row["seq"], "superseded stage")
    _check(spec["start"] <= row["started"] <= row["ended"] <= min(now, spec["cutoff"]),
           "invalid stage time")
    _check(sha256(row["body"]).hexdigest() == row["output"]
           and digest([key, row["started"], row["ended"], row["output"]]) == row["receipt"],
           "changed stage output")
    _parents(db, spec, row["started"], checked, row["seq"])
    checked[key] = row
    return row


def _parents(db, spec, now, checked, seq=None):
    for parent in spec["parents"].values():
        ref = db.parent(parent)
        _check(ref and (seq is None or ref["seq"] < seq) and ref["ended"] <= now,
               "unavailable parent")
        _load(db, ref["key"], now, checked)


class _Policy:
    def claim(self, spec):
        """Reserve before any work. A crash leaves STARTED and forbids silent resumption."""
        key, slot = _identity(spec)
        with self._transaction(spec, True) as db:
            now = _stamp(self.clock())
            _check(spec["start"] <= now <= spec["cutoff"], "outside stage window")
            prior = db.latest(slot)
            if prior:
                _check(prior["state"] == "VERIFIED", prior["state"])
                _check(prior["ended"] <= now, "clock regression")
            _check(not db.row(key), "stage already attempted")
            _parents(db, spec, now, {})
            ticket = secrets.token_hex(16)
            db.append(key, slot, json.dumps(spec), ticket, now)
            return ticket

    def _seal(self, spec, ticket, state, raw=None, expected=None):
        key, _ = _identity(spec)
        with self._transaction(spec, True) as db:
            now = _stamp(self.clock())
            row = db.row(key)
            _check(row and row["state"] == "STARTED" and ticket and row["ticket"] == ticket
                   and row["started"] <= now, "unowned attempt or clock regression")
            receipt = None
            if state == "VERIFIED":
                _check(type(raw) is bytes and raw and sha256(raw).hexdigest() == expected,
                       "unverified output")
                receipt = digest([key, row["started"], now, expected])
            db.seal(key, state, now, raw, expected, receipt)
            if receipt:
                _load(db, key, now, {})
            return receipt

    def finish(self, spec, ticket, raw, *, expected_sha256):
        return self._seal(spec, ticket, "VERIFIED", raw, expected_sha256)

    def fail(self, spec, ticket, *, denied=False):
        self._seal(spec, ticket, "DENIED" if denied else "FAILED")

    def read(self, spec):
        """None means a new key. Never fall back to another revision or retry a hold."""
        key, slot = _identity(spec)
        with self._transaction(spec, False) as db:
            now = _stamp(self.clock())
            if not db.row(key):
                prior = db.latest(slot)
                _check(not prior or prior["state"] == "VERIFIED", prior["state"] if prior else "")
                return None
            row = _load(db, key, now, {})
            return row["body"], row["receipt"]


class _LocalRows:
    def __init__(self, db):
        self.db = db

    def row(self, key):
        return self.db.execute("SELECT * FROM attempts WHERE key=?", (key,)).fetchone()

    def latest(self, slot):
        return self.db.execute("SELECT * FROM attempts WHERE slot=? ORDER BY seq DESC LIMIT 1",
                               (slot,)).fetchone()

    def parent(self, receipt):
        return self.db.execute("SELECT * FROM attempts WHERE receipt=?", (receipt,)).fetchone()

    def append(self, key, slot, spec, ticket, now):
        self.db.execute("""INSERT INTO attempts(key,slot,spec,ticket,state,started)
                           VALUES(?,?,?,?,'STARTED',?)""", (key, slot, spec, ticket, now))

    def seal(self, key, state, now, raw, expected, receipt):
        self.db.execute("""UPDATE attempts SET state=?,ended=?,body=?,output=?,receipt=?,ticket=NULL
                           WHERE key=?""", (state, now, raw, expected, receipt, key))


class StageLedger(_Policy):
    """Local development, tests and replay only."""

    def __init__(self, path, *, clock=None):
        self.path = path
        self.clock = clock or (lambda: datetime.now(IST))
        with self._db(True) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS attempts(
                seq INTEGER PRIMARY KEY, key TEXT UNIQUE, slot TEXT, spec TEXT, ticket TEXT,
                state TEXT, started TEXT, ended TEXT, body BLOB, output TEXT, receipt TEXT UNIQUE)""")
            db.execute("CREATE INDEX IF NOT EXISTS stage_slot ON attempts(slot,seq)")

    @contextmanager
    def _db(self, write=False):
        with closing(sqlite3.connect(self.path, timeout=0)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db

    @contextmanager
    def _transaction(self, spec, write):
        with self._db(write) as db:
            yield _LocalRows(db)


def open_ledger(path, *, clock=None):
    if str(path).startswith("gs://"):
        from titan.pipeline.cloud_ledger import CloudLedger
        return CloudLedger(path, clock=clock)
    _check(not (os.getenv("CLOUD_RUN_JOB") or os.getenv("CLOUD_RUN_EXECUTION")),
           "Cloud Run requires a Cloud Storage ledger")
    return StageLedger(path, clock=clock)


def reserve_daily(job, started, *, environ=None):
    """One immutable reservation per scheduled day/job before any ingestion.

    A reservation is never evidence that any work finished. Failures, timeouts
    and concurrent duplicates cannot start another attempt. A new execution
    name cannot bypass the same-day guard. Cloud Run requires conditional object
    writes. A local, mounted or ephemeral database path is refused there.
    """
    from pathlib import Path
    from titan.pipeline.execution_identity import JOBS, require_daily_identity
    env = os.environ if environ is None else environ
    path = env.get('TITAN_P0_DURABLE_STAGE_LEDGER')
    execution = env.get('CLOUD_RUN_EXECUTION')
    cloud = bool(env.get('CLOUD_RUN_JOB') or execution)
    if not cloud and not path:
        return
    _check(job in JOBS and path, 'missing daily ledger')
    stamp = _stamp(started)
    if cloud:
        require_daily_identity(job, env)
        _check(execution and env.get('CLOUD_RUN_TASK_ATTEMPT') == env.get('CLOUD_RUN_TASK_INDEX') == '0',
               'unverified first task')
        from titan.pipeline.cloud_ledger import reserve
        return reserve(path, job, stamp, execution)
    _check(Path(path).is_absolute(), 'missing daily ledger')
    ledger = StageLedger(path)
    with ledger._db(True) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS daily_reservations(
            session TEXT NOT NULL, job TEXT NOT NULL, started TEXT NOT NULL,
            execution TEXT UNIQUE, PRIMARY KEY(session,job))""")
        db.execute('INSERT INTO daily_reservations(session,job,started,execution) VALUES(?,?,?,?)',
                   (stamp[:10], job, stamp, execution or None))
