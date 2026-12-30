"""One-attempt GCS checkpoints. No filesystem mount, object listing or retries.

An IST session's small stage markers share a single generation. A competing
claim or change to a same-day parent invalidates the entire pending write.
Payloads stay in private evidence storage. A marker holds only the sealed
reference, its inputs, state and provenance. Use a dedicated private prefix.
"""
from base64 import b64decode, b64encode
from contextlib import contextmanager
from datetime import date, datetime
from hashlib import md5
import json
import os
import re
from urllib.parse import quote

from titan.pipeline.review_contract import IST, digest, parse
from titan.pipeline.stage_ledger import _Policy, _check, _identity


LIMIT = 1024 * 1024
SCHEMA = "TITAN_CLOUD_CHECKPOINTS_1"
JOBS = {"EVENING_DISCOVERY": "run-evening", "MORNING_SCAN": "run-morning",
        "POST_MARKET_REVIEW": "run-postmarket"}


def location(path):
    """Require a bucket and an explicit, unambiguous ledger namespace."""
    match = re.fullmatch(r"gs://([a-z0-9][a-z0-9_-]{1,61}[a-z0-9])/([A-Za-z0-9._/-]{1,512})",
                         str(path))
    _check(match and all(part not in ("", ".", "..") for part in match[2].split("/")),
           "Cloud Run requires gs://bucket/private-prefix")
    return match.groups()


def _encode(obj):
    return json.dumps(obj, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()


def _session():
    import google.auth
    from google.auth.transport.requests import AuthorizedSession, Request
    credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/devstorage.read_write"])
    return AuthorizedSession(credentials, auth_request=Request(), max_refresh_attempts=0)


class GCS:
    """GCS JSON API. A lost acknowledgement or 412 is a hold, never a retry."""
    def __init__(self, path):
        bucket, self.prefix = location(path)
        self.api = f"/storage/v1/b/{bucket}/o"
        self.http = _session()

    def _call(self, method, suffix, *, missing=False, **kwargs):
        response = self.http.request(method, "https://storage.googleapis.com" + suffix,
                                     timeout=(4, 15), allow_redirects=False, **kwargs)
        if missing and response.status_code == 404:
            return None
        if response.status_code in (401, 403):
            raise PermissionError("ledger access denied")
        _check(response.status_code != 412, "checkpoint generation conflict")
        _check(response.status_code == 200, "ledger operation failed")
        return response.content

    def _bytes(self, name, metadata):
        generation, size = int(metadata["generation"]), int(metadata["size"])
        _check(generation > 0 and 0 < size <= LIMIT, "invalid ledger metadata")
        raw = self._call("GET", self.api + "/" + quote(name, safe=""),
                         params=dict(alt="media", ifGenerationMatch=generation))
        # GCS transport checksum. Stage identity and evidence use SHA-256.
        checksum = b64encode(md5(raw, usedforsecurity=False).digest()).decode()
        _check(len(raw) == size and metadata["md5Hash"] == checksum, "invalid ledger bytes")
        return generation, raw

    def get(self, key):
        name = self.prefix + "/" + key
        meta = self._call("GET", self.api + "/" + quote(name, safe=""), missing=True,
                          params=dict(fields="generation,md5Hash,size"))
        return None if meta is None else self._bytes(name, parse(meta))

    def put(self, key, raw, generation):
        _check(0 < len(raw) <= LIMIT and type(generation) is int and generation >= 0, "bad ledger write")
        name = self.prefix + "/" + key
        reply = self._call("POST", "/upload" + self.api, data=raw,
                           headers={"Content-Type": "application/json"},
                           params=dict(uploadType="media", name=name, ifGenerationMatch=generation,
                                       fields="generation,md5Hash,size"))
        current, actual = self._bytes(name, parse(reply))
        _check(current != generation and actual == raw, "ledger readback changed")


def _read(store, day, *, initialize=False):
    obj = store.get(f"sessions/{day}.json")
    if obj is None:
        _check(initialize, "missing session ledger")
        return 0, dict(schema=SCHEMA, session=day, jobs={}, attempts=[])
    generation, raw = obj
    envelope = parse(raw)
    state = envelope["state"]
    _check(envelope["sha256"] == digest(state) and state["schema"] == SCHEMA
           and state["session"] == day and state["jobs"] and isinstance(state["attempts"], list),
           "changed session ledger")
    return generation, state


def _save(store, day, generation, state):
    raw = _encode(dict(state=state, sha256=digest(state)))
    _check(len(raw) <= LIMIT, "session marker budget exceeded")
    store.put(f"sessions/{day}.json", raw, generation)


def reserve(path, job, started, execution):
    """Each (day, job) and each execution may enter ingestion at most once."""
    store = GCS(path)
    day = started[:10]
    generation, state = _read(store, day, initialize=True)
    _check(job not in state["jobs"], "duplicate daily reservation")
    claim = dict(job=job, started=started, execution=execution)
    store.put("executions/" + digest(execution) + ".json", _encode(claim), 0)
    if not generation:
        # A deleted ledger or an interrupted initialization must never look new.
        store.put(f"initialized/{day}.json", _encode(dict(session=day)), 0)
    state["jobs"][job] = claim
    _save(store, day, generation, state)


class _Rows:
    """Transactional view. Receipt lookups are hints, never proof of success."""
    def __init__(self, store, state):
        self.store = store
        self.day = state["session"]
        self.current = state["attempts"]
        self.rows = {}
        self.receipts = {}
        self._index(state)

    def _index(self, state):
        day = state["session"]
        for seq, row in enumerate(state["attempts"]):
            key = row["key"]
            spec = parse(row["spec"])
            _check(key not in self.rows and spec["session"] == day
                   and _identity(spec) == (key, row["slot"]), "changed checkpoint identity")
            self.rows[key] = (day, seq), row
            if row.get("receipt"):
                self.receipts[row["receipt"]] = key

    def row(self, key):
        if key not in self.rows:
            return None
        seq, row = self.rows[key]
        result = dict(row, seq=seq)
        if row.get("body"):
            result["body"] = b64decode(row["body"], validate=True)
        return result

    def latest(self, slot):
        return next((self.row(k) for k in reversed(self.rows) if self.rows[k][1]["slot"] == slot), None)

    def parent(self, receipt):
        if receipt not in self.receipts:
            # Cross-day parents are always in closed sessions. Reload the actual
            # root and verify state, ancestry, supersession, output and receipt.
            obj = self.store.get(f"receipts/{receipt}.json")
            _check(obj, "unavailable parent")
            day = parse(obj[1])["session"]
            _check(date.fromisoformat(day).isoformat() == day < self.day, "invalid parent session")
            self._index(_read(self.store, day)[1])
        return self.row(self.receipts.get(receipt))

    def append(self, key, slot, spec, ticket, now):
        row = dict(key=key, slot=slot, spec=spec, ticket=ticket, state="STARTED", started=now)
        self.rows[key] = (self.day, len(self.current)), row
        self.current.append(row)

    def seal(self, key, state, now, raw, expected, receipt):
        row = self.rows[key][1]
        row.update(state=state, ended=now, ticket=None, output=expected, receipt=receipt,
                   body=b64encode(raw).decode() if raw else None)


class CloudLedger(_Policy):
    def __init__(self, path, *, clock=None):
        self.store = GCS(path)
        self.clock = clock or (lambda: datetime.now(IST))

    @contextmanager
    def _transaction(self, spec, write):
        day = spec["session"]
        generation, state = _read(self.store, day)
        if write:
            claim = state["jobs"].get(JOBS[spec["mode"]])
            execution = os.environ.get("CLOUD_RUN_EXECUTION")
            _check(claim and (not execution or claim["execution"] == execution), "unreserved execution")
        rows = _Rows(self.store, state)
        yield rows
        if write:
            key, _ = _identity(spec)
            receipt = rows.row(key).get("receipt")
            if receipt:
                # Publish only a locator before CAS. A failed CAS leaves no
                # VERIFIED stage and a locator alone can never validate a parent.
                self.store.put(f"receipts/{receipt}.json", _encode(dict(session=day)), 0)
            _save(self.store, day, generation, state)
