"""Offline checks for bounded Drive staging. No credentials or service needed."""
from collections import Counter
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Event, Lock
from unittest import TestCase

from titan.storage.staging_transfer import LARGE, transfer


class Store:
    def __init__(self):
        self.lock = Lock()
        self.calls = Counter()
        self.rows = {}
        self.trace = []
        self.active = set()
        self.peak = 0
        self.before_write = lambda name: None
        self.after_write = lambda name: None
        self.alias = False
        self.corrupt = False

    def list_files(self, folder):
        with self.lock:
            self.trace.append("verify")
            return [dict(name=n, id=i, sha256Checksum="bad" if self.corrupt else digest)
                    for n, (i, digest) in self.rows.items()]

    def create_bytes(self, folder, name, data, *, mimetype):
        with self.lock:
            self.calls[name] += 1
            self.active.add(name)
            self.peak = max(self.peak, len(self.active))
            if len(self.active) > 4 or ("large" in self.active and len(self.active) > 1):
                raise AssertionError("staging exceeded its transfer window")
            self.trace.append(name)
        try:
            self.before_write(name)
            fid = "shared" if self.alias else "id-" + name
            with self.lock:
                self.rows[name] = (fid, sha256(data).hexdigest())
            self.after_write(name)
            return fid, None
        finally:
            with self.lock:
                self.active.remove(name)

    def upsert_bytes(self, *args, **kwargs):
        raise AssertionError("unexpected sparse update")


class StagingWindowTests(TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.store = Store()
        self.tasks = []
        for name in ["ingest_summary.json", "manifest.json", *map(str, range(8)), "large", "other"]:
            path = Path(directory.name) / name
            path.write_bytes(b"x" * (LARGE + 1 if name == "large" else 1))
            self.tasks.append(("parent", path))

    def sync(self):
        return transfer(self.store, lambda: self.store, self.tasks, (), lambda path: "text/plain")

    def test_refill_while_slow_write_active_and_hold_barriers(self):
        first = Barrier(4, timeout=5)
        fifth = Event()

        def coordinate(name):
            if name in ("0", "1", "2", "3"):
                first.wait()
            if name == "0" and not fifth.wait(timeout=5):
                raise AssertionError("free slots stalled behind the slowest upload")
            if name == "4":
                fifth.set()

        self.store.before_write = coordinate
        with self.assertLogs("titan.storage.staging_transfer", level="INFO") as log:
            self.assertEqual(self.sync()["created"], len(self.tasks))
        self.assertEqual(self.store.peak, 4)
        self.assertEqual(self.store.trace[-7:],
                         ["large", "other", "verify", "manifest.json", "verify",
                          "ingest_summary.json", "verify"])
        self.assertTrue(any("phase=content verified=True objects=10 large=1" in line for line in log.output))
        self.assertTrue(any("inventory_s=" in line for line in log.output))
        self.assertEqual(self.sync()["reused"], len(self.tasks))
        self.assertEqual(self.store.calls, Counter(p.name for _, p in self.tasks))

    def test_corrupt_receipt_blocks_manifests(self):
        self.store.corrupt = True
        with self.assertRaisesRegex(ValueError, "readback"):
            self.sync()
        self.assertNotIn("manifest.json", self.store.calls)
        self.assertNotIn("ingest_summary.json", self.store.calls)

    def test_shared_id_is_not_independent_proof(self):
        self.store.alias = True
        with self.assertRaisesRegex(ValueError, "identity"):
            self.sync()
        self.assertNotIn("manifest.json", self.store.calls)
        self.assertNotIn("ingest_summary.json", self.store.calls)

    def test_uncertain_commit_verified_once_no_second_write(self):
        def uncertain(name):
            if name == "5":
                raise TimeoutError

        self.store.after_write = uncertain
        self.assertEqual(self.sync()["created"], len(self.tasks))
        self.assertEqual(self.store.calls, Counter(p.name for _, p in self.tasks))
        self.assertEqual(self.store.trace.count("verify"), 5)

    def test_denial_stops_before_large_file_and_manifests(self):
        def deny(name):
            if name == "0":
                raise PermissionError

        self.store.before_write = deny
        with self.assertRaises(PermissionError):
            self.sync()
        self.assertEqual(self.store.calls["0"], 1)
        self.assertNotIn("large", self.store.calls)
        self.assertNotIn("manifest.json", self.store.calls)
        self.assertNotIn("ingest_summary.json", self.store.calls)
