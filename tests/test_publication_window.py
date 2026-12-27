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

    def changed_listing(self):
        remote = Remote()
        remote.data.update(self.raw)
        baseline = versions(remote.list_files("test"))
        original = remote.list_files
        remote.list_files = lambda parent: [dict(v, version="2") for v in original(parent)]
        return remote, baseline

    def test_changed_version_requires_full_duplicate_readback(self):
        remote, baseline = self.changed_listing()
        with patch.object(remote, "download_bytes", wraps=remote.download_bytes) as get:
            self.assertEqual(commit(remote, "test", self.raw, baseline), 0)
            self.assertEqual([c.args[0] for c in get.call_args_list], list(NAMES))
        self.assertFalse(remote.written)

    def test_version_change_never_allows_new_writes(self):
        remote, baseline = self.changed_listing()
        with self.assertRaises(ValueError):
            commit(remote, "test", {**self.raw, NAMES[1]: b"new data"}, baseline)
        self.assertFalse(remote.written)

    def test_changed_listing_requires_original_ids_and_checksums(self):
        for mutation in ("id", "missing", "checksum", "aliased", "changed", "duplicate"):
            with self.subTest(mutation=mutation):
                remote, baseline = self.changed_listing()
                items = remote.list_files("test")
                if mutation == "id":
                    items[0]["id"] = "replacement"
                elif mutation == "missing":
                    items.pop()
                elif mutation == "checksum":
                    items[0].pop("sha256Checksum")
                elif mutation == "aliased":
                    items[1]["id"] = items[0]["id"]
                elif mutation == "changed":
                    items[1]["sha256Checksum"] = sha256(b"other").hexdigest()
                else:
                    items.append(items[0])
                remote.list_files = lambda parent: items
                with self.assertRaises(ValueError):
                    commit(remote, "test", self.raw, baseline)
                self.assertFalse(remote.written)

    def test_changed_listing_wrong_bytes_rejected(self):
        remote, baseline = self.changed_listing()
        remote.download_bytes = lambda key: b"wrong"
        with self.assertRaisesRegex(ValueError, "readback mismatch"):
            commit(remote, "test", self.raw, baseline)
        self.assertFalse(remote.written)

    def test_update_during_duplicate_readback_rejected(self):
        remote, baseline = self.changed_listing()
        def racing_read(name):
            if name == NAMES[-1]:
                remote.data[NAMES[0]] = b"replaced after read"
            return remote.data[name]
        remote.download_bytes = racing_read
        with self.assertRaisesRegex(ValueError, "changed during readback"):
            commit(remote, "test", self.raw, baseline)
        self.assertFalse(remote.written)

    def test_partial_and_unpinned_baseline_blocked(self):
        for absent in (True, False):
            remote, baseline = self.changed_listing()
            if absent:
                del baseline[NAMES[-1]]
            else:
                baseline[NAMES[0]] = (NAMES[0], "1", None)
            with self.assertRaises(ValueError):
                commit(remote, "test", self.raw, baseline)
            self.assertFalse(remote.written)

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

