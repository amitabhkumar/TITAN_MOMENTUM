"""Isolated failures, synthetic values only. No live Drive, market or model."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
import io
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from types import SimpleNamespace
import unittest
from unittest.mock import Mock
from urllib.error import HTTPError

from titan.pipeline.review_recovery import (
    DirectoryJournal, Handoff, Hold, canonical, digest, preflight, slot_key,
)
from titan.pipeline.recovery_drive import DriveJournal


class Response(io.BytesIO):
    status = 200


class ReviewTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.pin = dict(session="2026-01-06", mode="EVENING_DISCOVERY",
                        target="2026-01-07", cutoff="2026-01-06T22:00:00+05:30",
                        run="test", revision="1"*64)
        self.saved = {}
        self.calls = dict(validate=lambda: True, review=Mock(return_value=b"record"),
                          check_record=lambda b: b == b"record",
                          render=Mock(return_value=b"pdf"),
                          check_pdf=lambda r, b: r == b"record" and b == b"pdf",
                          lookup=self.saved.get, publish=Mock(side_effect=self.saved.__setitem__))

    def state(self, **other):
        pin = self.pin | other
        return Handoff(DirectoryJournal(self.tmp.name, slot_key(pin["mode"], pin["session"])), **pin)

    def read(self, opener, value=b"ok"):
        return self.state().read("https://test.invalid/saved", size=len(value),
                                 expected_sha256=digest(value), opener=opener)

    def test_dependency_preflight(self):
        with self.assertRaises(Hold):
            preflight("nonexistent_test_package_0000")

    def test_one_extra_read_across_restarts_and_no_timeout_parameter(self):
        opener = Mock(side_effect=[TimeoutError(), Response(b"ok"), TimeoutError(), Response(b"new")])
        self.assertEqual(self.read(opener), b"ok")
        self.assertEqual(self.read(opener), b"ok")
        with self.assertRaises(Hold):
            self.read(opener, b"new")
        self.assertEqual(opener.call_count, 3)
        self.assertTrue(all(not x.kwargs and len(x.args) == 1 for x in opener.call_args_list))

    def test_transient_service_error(self):
        exc = HTTPError("", 503, "", {}, io.BytesIO())
        self.assertEqual(self.read(Mock(side_effect=[exc, Response(b"ok")])), b"ok")

    def test_bad_hash_stops_handoff(self):
        opener = Mock(return_value=Response(b"no"))
        with self.assertRaises(Hold):
            self.read(opener)
        with self.assertRaises(Hold):
            self.state().deliver(**self.calls)
        self.calls["review"].assert_not_called()
        self.assertEqual(opener.call_count, 1)

    def test_forbidden_no_retry(self):
        opener = Mock(side_effect=HTTPError("", 403, "", {}, io.BytesIO()))
        with self.assertRaises(Hold):
            self.read(opener)
        opener.assert_called_once()

    def test_conflicting_revision_or_run_same_slot(self):
        self.state()
        for delta in (dict(revision="2"*64), dict(run="another"), dict(target="2026-01-08")):
            with self.assertRaises(Hold):
                self.state(**delta)

    def test_duplicate_workers_and_restart(self):
        barrier = Barrier(4)
        def invoke(_):
            barrier.wait()
            try:
                return self.state().deliver(**self.calls)
            except Hold:
                return None
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(invoke, range(4)))
        self.assertTrue(any(results))
        self.state().deliver(**self.calls)
        self.calls["review"].assert_called_once()
        self.calls["render"].assert_called_once()
        self.assertEqual(self.calls["publish"].call_count, 2)

    def test_conflict_lookup_belongs_to_atomic_winner(self):
        one = self.state()
        observed = []
        def lookup(key):
            observed.append((key, one.journal.get("record-started")))
            return self.saved.get(key)
        one.deliver(**dict(self.calls,lookup=lookup))
        self.assertEqual(observed[:2],[("record",b"claimed"),("pdf",b"claimed")])
        self.assertIsNone(one.journal.get("failure-conflict"))
        self.state().deliver(**self.calls)
        self.calls["review"].assert_called_once()

    def test_interrupted_reasoning_holds_on_restart(self):
        self.calls["review"].side_effect = TimeoutError()
        for _ in range(2):
            with self.assertRaises(Hold):
                self.state().deliver(**self.calls)
        self.calls["review"].assert_called_once()
        self.calls["publish"].assert_not_called()

    def test_ambiguous_write_with_commit(self):
        def store(k, b):
            self.saved[k] = b
            raise TimeoutError()
        self.calls["publish"].side_effect = store
        self.state().deliver(**self.calls)
        self.assertEqual(self.calls["publish"].call_count, 2)

    def test_unknown_upload_no_second_write(self):
        self.calls["publish"].side_effect = TimeoutError()
        for _ in range(2):
            with self.assertRaises(Hold):
                self.state().deliver(**self.calls)
        self.calls["publish"].assert_called_once()
        self.calls["render"].assert_not_called()
        self.saved["record"] = b"record"
        self.calls["publish"].side_effect = self.saved.__setitem__
        self.state().deliver(**self.calls)
        self.calls["review"].assert_called_once()

    def test_only_render_recovers(self):
        self.calls["render"].side_effect = [ValueError(), b"pdf"]
        self.state().deliver(**self.calls)
        self.assertEqual(self.calls["render"].call_count, 2)
        self.calls["review"].assert_called_once()
        self.assertEqual(self.calls["publish"].call_count, 2)

    def test_persistent_render_failure(self):
        self.calls["render"].side_effect = ValueError()
        for _ in range(2):
            with self.assertRaises(Hold):
                self.state().deliver(**self.calls)
        self.assertEqual(self.calls["render"].call_count, 2)
        self.calls["review"].assert_called_once()
        self.assertEqual(self.saved, {"record": b"record"})

    def test_remote_conflict_before_review(self):
        self.saved["pdf"] = b"unexpected"
        with self.assertRaises(Hold):
            self.state().deliver(**self.calls)
        self.calls["review"].assert_not_called()

    def test_readback_mismatch_stops_pdf(self):
        self.calls["publish"].side_effect = lambda k, b: self.saved.update({k: b"wrong"})
        with self.assertRaises(Hold):
            self.state().deliver(**self.calls)
        self.calls["render"].assert_not_called()

    def test_reserved_drive_slot(self):
        slot = slot_key("EVENING_DISCOVERY", "2026-01-06")
        plan = dict(folder="private", slot=slot, ids={"pin": "reserved"})
        client = Mock()
        api = client.service.files.return_value
        state = DriveJournal(client, **plan, reservation_sha256=digest(canonical(plan)))
        missing = RuntimeError()
        missing.resp = SimpleNamespace(status=404)
        meta = dict(id="reserved", parents=["private"], shared=False, trashed=False,
                    sha256Checksum=digest(b"ok"), name="review-"+slot+"-pin")
        api.get.return_value.execute.side_effect = [missing, meta, meta, dict(meta, shared=True)]
        api.create.return_value.execute.return_value = {"id": "reserved"}
        client.download_bytes.return_value = b"ok"
        self.assertTrue(state.create("pin", b"ok"))
        self.assertFalse(state.create("pin", b"ok"))
        api.create.assert_called_once()
        self.assertEqual(api.create.call_args.kwargs["body"]["id"], "reserved")
        with self.assertRaises(Hold):
            state.get("pin")
        with self.assertRaises(Hold):
            state.create("missing", b"bad")

    def test_session_validation_adapter(self):
        from titan.pipeline.reviewer_input import recover_review
        from titan.common.calendar_gate import MODE_CUTOFF_TIMES
        from titan.schemas.sop_v3_models import RunMode
        import runpy
        sample = runpy.run_path(str(Path(__file__).with_name("test_reviewer_input.py")))["sample"]
        folder = Path(self.tmp.name)
        expected = sample(folder, self.pin["mode"])
        stamp = expected["session"] + "T" + MODE_CUTOFF_TIMES[RunMode(expected["mode"])]
        state = self.state(run=expected["expected_run"], revision=expected["revision"], cutoff=stamp)
        opts = {k: v for k, v in self.calls.items() if k != "validate"}
        recover_review(folder, handoff=state, **opts, **expected)
        expected["as_of"] += timedelta(days=1)
        with self.assertRaises(Hold):
            recover_review(folder, handoff=state, **opts, **expected)
        self.calls["review"].assert_called_once()

    def test_reservation_is_bound_and_unique(self):
        from titan.pipeline.recovery_drive import reserve
        client = Mock()
        def ids(*, count, space):
            return SimpleNamespace(execute=lambda: {"ids": [str(i) for i in range(count)]})
        client.service.files.return_value.generateIds.side_effect = ids
        key = slot_key("MORNING_SCAN", "2026-01-06")
        plan = reserve(client, "private", key, [digest(b"demo")])
        self.assertIn("fetch-" + digest(b"demo"), plan["ids"])
        fingerprint = digest(canonical(plan))
        DriveJournal(client, **plan, reservation_sha256=fingerprint)
        with self.assertRaises(Hold):
            DriveJournal(client, **dict(plan, folder="other"), reservation_sha256=fingerprint)
