"""Offline staging proofs for sparse and dense destinations."""
from collections import Counter
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Lock, get_ident
from unittest import TestCase

from titan.storage.staging_transfer import transfer


class MemoryDrive:
    def __init__(self, root):
        self.root = root
        self.owner = get_ident()

    def list_files(self, folder):
        root = self.root
        root.assertEqual(self.owner, get_ident())
        with root.lock:
            root.listed[folder] += 1
            invocation = root.listed[folder]
        if root.barrier and invocation == 1:
            root.barrier.wait(timeout=5)
        if root.deny == (folder, invocation):
            raise PermissionError
        with root.lock:
            data = [dict(name=name, id=fid, sha256Checksum=value)
                    for (parent, name), (fid, value) in root.data.items() if parent == folder]
            return data + (data[:1] if root.duplicate == folder else [])

    def write(self, folder, name, data, action):
        root = self.root
        root.assertEqual(self.owner, get_ident())
        with root.lock:
            root.assertEqual(action == "update", (folder, name) in root.data)
            root.writes.append((folder, name, action))
            key = folder + "/" + name
            root.data[folder, name] = (key, sha256(data).hexdigest())
            return key, None

    def create_bytes(self, folder, name, data, mimetype):
        return self.write(folder, name, data, "create")

    def upsert_bytes(self, folder, name, data, mimetype):
        return self.write(folder, name, data, "update")


class InventoryTests(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.data, self.writes, self.tasks = {}, [], []
        self.listed, self.lock = Counter(), Lock()
        self.deny = self.duplicate = self.barrier = None
        for folder in ("a", "b", "c", "d"):
            for name in ("body", "proof", "manifest.json", "ingest_summary.json"):
                path = Path(tmp.name, folder, name)
                path.parent.mkdir(exist_ok=True)
                path.write_text(folder + name)
                self.tasks.append((folder, path))

    def run_sync(self):
        return transfer(MemoryDrive(self), lambda: MemoryDrive(self), self.tasks, (), lambda p: "text/plain")

    def test_sparse_folders_reuse_exact_id_and_hash_only(self):
        self.barrier = Barrier(4)
        self.assertEqual(self.run_sync()["created"], 16)
        self.assertEqual(self.listed, Counter({f: 4 for f in "abcd"}))
        self.assertEqual([row[1] for row in self.writes[8:]],
                         ["manifest.json"] * 4 + ["ingest_summary.json"] * 4)
        self.writes.clear()
        self.tasks[0][1].write_bytes(b"revision")
        result = self.run_sync()
        self.assertEqual((result["reused"], result["upserted"]), (15, 1))
        self.assertEqual(self.writes, [("a", "body", "update")])

    def test_ambiguity_precedes_any_write(self):
        self.data["c", "proof"] = ("id", "old")
        self.duplicate = "c"
        with self.assertRaisesRegex(ValueError, "Ambiguous"):
            self.run_sync()
        self.assertFalse(self.writes)

    def test_reused_object_id_is_not_two_receipts(self):
        for folder in "ab":
            self.data[folder, "body"] = ("shared", "old")
        with self.assertRaisesRegex(ValueError, "identity"):
            self.run_sync()
        self.assertFalse(self.writes)

    def test_read_failure_never_advances_phase(self):
        self.deny = "b", 2
        with self.assertRaises(PermissionError):
            self.run_sync()
        self.assertEqual(len(self.writes), 8)
        self.assertFalse(any(name.endswith(".json") for _, name, _ in self.writes))
