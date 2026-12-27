"""Synthetic recovery and session evidence tests. No external I/O."""
from datetime import date
from hashlib import sha256
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from titan.pipeline.history_window import record_window
from titan.pipeline.publication_sync import NAMES, commit, versions


class Remote:
    def __init__(self, fail=None, before=False):
        self.data, self.written = {}, []
        self.fail, self.before = fail, before

    def upsert_bytes(self, parent, name, data, *, mimetype):
        self.written.append(name)
        if self.before and self.fail == name:
            raise TimeoutError()
        self.data[name] = data
        if self.fail == name:
            raise TimeoutError()
        return name, None

    def list_files(self, parent):
        return [dict(id=k, name=k, sha256Checksum=sha256(v).hexdigest())
                for k, v in self.data.items()]

    def download_bytes(self, key):
        return self.data[key]


class TestPublication(unittest.TestCase):
    raw = {k: k.encode() for k in NAMES}

    def test_only_missing_receipt_written(self):
        remote = Remote()
        remote.data.update({key: self.raw[key] for key in NAMES[:2]})
        baseline = versions(remote.list_files("test"))
        self.assertEqual(commit(remote, "test", self.raw, baseline), 1)
        self.assertEqual(remote.written, [NAMES[-1]])
        self.assertEqual(commit(remote, "test", self.raw, versions(remote.list_files("test"))), 0)
        self.assertEqual(len(remote.written), 1)

    def test_read_after_uncertain_write(self):
        for name in NAMES:
            with self.subTest(name=name):
                remote = Remote(fail=name)
                self.assertEqual(commit(remote, "test", self.raw, {}), 3)
                self.assertEqual(remote.written, list(NAMES))

    def test_missing_ack_absent_file(self):
        remote = Remote(NAMES[1], before=True)
        with self.assertRaises(TimeoutError):
            commit(remote, "test", self.raw, {})
        self.assertEqual(remote.written, list(NAMES[:2]))

    def test_incomplete_local(self):
        remote = Remote()
        with self.assertRaises(ValueError):
            commit(remote, "test", {NAMES[0]: b"partial"}, {})
        self.assertFalse(remote.written)

    def test_duplicate(self):
        with self.assertRaises(ValueError):
            versions([dict(id=x, name=NAMES[0]) for x in ("one", "two")])

    def test_stale_writer(self):
        remote = Remote()
        remote.data[NAMES[2]] = b"new"
        with self.assertRaises(ValueError):
            commit(remote, "test", self.raw, {})
        self.assertFalse(remote.written)

    def test_readback_disagrees(self):
        remote = Remote()
        remote.download_bytes = lambda key: b"other"
        with self.assertRaises(ValueError):
            commit(remote, "test", self.raw, {})
        self.assertEqual(remote.written, [NAMES[0]])

    def test_mixed_final(self):
        remote = Remote()
        original = remote.list_files

        def mix(parent):
            if len(remote.data) == 3:
                remote.data[NAMES[0]] = b"raced"
            return original(parent)

        remote.list_files = mix
        with self.assertRaises(ValueError):
            commit(remote, "test", self.raw, {})


class TestWindow(unittest.TestCase):
    def test_special_cannot_replace_normal(self):
        days = [date.fromordinal(730300 - i) for i in range(51)]
        result = SimpleNamespace(gaps=[], sources=[])
        with patch("titan.pipeline.history_window.session_window", return_value=days):
            record_window(result, days[0], dict(NSE=set(days),
                          BSE=set(days[:50]) | {date.fromordinal(730000)}))
        self.assertEqual(len(result.gaps), 1)
        self.assertIn("BSE", result.gaps[0])
        self.assertIn("50/51", result.gaps[0])
        self.assertIn(str(days[-1]), result.gaps[0])

    def test_short_calendar(self):
        first = date(2001, 1, 2)
        result = SimpleNamespace(gaps=[], sources=[])
        with patch("titan.pipeline.history_window.session_window", return_value=[first]):
            record_window(result, first, dict(NSE={first}, BSE={first}))
        self.assertEqual(len(result.gaps), 2)

