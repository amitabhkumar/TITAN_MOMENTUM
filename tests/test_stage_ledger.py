"""Synthetic private cache checks. No collectors or publication calls."""
from datetime import datetime, timedelta
from hashlib import sha256
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from unittest import TestCase

from titan.pipeline.stage_ledger import StageLedger, stage_key


class StageTests(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "stages.db"
        self.start = self.now = datetime.fromisoformat("2026-01-07T20:45:00+05:30")
        self.ledger = StageLedger(self.path, clock=lambda: self.now)

    def key(self, stage="scan", **kw):
        fields = dict(stage=stage, mode="EVENING_DISCOVERY", session="2026-01-07", scope="BSE",
                      code_sha256="1"*64, schema="v1", inputs={"source":"2"*64},
                      start=self.start, cutoff=self.start + timedelta(hours=1))
        return stage_key(**dict(fields, **kw))

    def save(self, key):
        token = self.ledger.claim(key)
        return self.ledger.finish(key, token, b"data", expected_sha256=sha256(b"data").hexdigest())

    def test_reopen_and_reuse_exact_only(self):
        key = self.key()
        self.assertIsNone(self.ledger.read(key))
        receipt = self.save(key)
        other = StageLedger(self.path, clock=lambda: self.now)
        self.assertEqual(other.read(key), (b"data", receipt))
        for variant in (dict(scope="NSE"), dict(code_sha256="2"*64), dict(schema="v2"),
                        dict(inputs={"source":"3"*64}), dict(cutoff=self.start+timedelta(minutes=33)),
                        dict(mode="MORNING_SCAN")):
            self.assertIsNone(other.read(self.key(**variant)))
        with self.assertRaises(ValueError):
            other.claim(key)

    def test_new_parent_invalidates_entire_chain_even_if_bytes_unchanged(self):
        first = self.key()
        second = self.key("triage", parents={"scan":self.save(first)})
        third = self.key("digest", parents={"triage":self.save(second)})
        self.save(third)
        self.assertEqual(self.ledger.read(third)[0], b"data")
        self.save(self.key(inputs={"source":"4"*64}))
        for stale in (first, second, third):
            with self.assertRaisesRegex(ValueError, "superseded"):
                self.ledger.read(stale)

    def test_interruption_and_denial_stop_work(self):
        for stage, outcome in (("scan","STARTED"), ("worker","DENIED"), ("read","FAILED")):
            key = self.key(stage)
            ticket = self.ledger.claim(key)
            if outcome != "STARTED":
                self.ledger.fail(key, ticket, denied=outcome=="DENIED")
            for candidate in (key, self.key(stage,schema="v2")):
                with self.assertRaisesRegex(ValueError, outcome):
                    self.ledger.read(candidate)
                with self.assertRaisesRegex(ValueError, outcome):
                    self.ledger.claim(candidate)

    def test_corruption_and_mismatched_hash_are_rejected(self):
        key = self.key()
        ticket = self.ledger.claim(key)
        with self.assertRaises(ValueError):
            self.ledger.finish(key, ticket, b"bad", expected_sha256="a"*64)
        with self.assertRaisesRegex(ValueError, "STARTED"):
            self.ledger.read(key)
        second = self.key("other")
        self.save(second)
        db = sqlite3.connect(self.path)
        try:
            db.execute("UPDATE attempts SET body=? WHERE state='VERIFIED'", (b"bad",))
            db.commit()
        finally:
            db.close()
        with self.assertRaisesRegex(ValueError, "changed"):
            self.ledger.read(second)

    def test_clock_and_inflight_supersession(self):
        key = self.key()
        parent = self.save(key)
        child = self.key("digest", parents={"scan":parent})
        ticket = self.ledger.claim(child)
        self.ledger.claim(self.key(schema="v2"))
        with self.assertRaisesRegex(ValueError, "superseded"):
            self.ledger.finish(child,ticket,b"x",expected_sha256=sha256(b"x").hexdigest())
        late = self.key("late")
        token = self.ledger.claim(late)
        self.now += timedelta(hours=2)
        with self.assertRaises(ValueError):
            self.ledger.finish(late,token,b"x",expected_sha256=sha256(b"x").hexdigest())
        with self.assertRaises(ValueError):
            self.ledger.claim(self.key("new"))
        self.now = self.start - timedelta(seconds=1)
        with self.assertRaises(ValueError):
            self.ledger.claim(self.key("early"))
