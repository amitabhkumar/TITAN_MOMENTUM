"""Offline original-only recovery. No exchange or cloud dependencies."""
from hashlib import md5
from io import BytesIO
from unittest import TestCase
from zipfile import ZipFile
from time import monotonic
from unittest.mock import Mock, patch

from titan.ingest import filing_archive as fa
from titan.ingest.recovered_originals import Originals


class RecoveryTests(TestCase):
    def setUp(self):
        self.drive = Mock(root_folder_id="root")
        self.drive.list_folders.return_value = [
            dict(name="TITAN_R122_20250102_ISOLATED_EVIDENCE", id="folder")]
        self.store = {}
        self.files = {}
        self.drive.list_files.side_effect = lambda folder: list(self.files.values())
        self.drive.download_bytes.side_effect = self.store.__getitem__
        self.clock = lambda n: f"2025-01-02T10:00:{n:02d}+05:30"
        self.item = dict(code="123456", news="example", attachment="sample.pdf",
                         url="https://www.bseindia.com/xml-data/corpfiling/AttachLive/sample.pdf",
                         tier=1, page_hash="f"*64, subject="Synthetic notice", state="Listed",
                         public=self.clock(1), collected=self.clock(2), question="What changed?")
        self.key = fa.request_key(self.item)
        self.body = b"%PDF-synthetic for validation only\n%%EOF"
        self.entry = dict(row=self.item, batch=0, assessed=False, bytes=len(self.body),
                          started=self.clock(4), retrieved=self.clock(6), sha256=fa.checksum(self.body),
                          observed_http=[[200, True, self.clock(5)]])
        self.plan = dict(start=self.clock(3), production=False, linked={self.key:self.item},
                         plan=[self.key], missing=[self.key])
        self.receipt = dict(execution="titan-r122-recover-aaaaaaa-example", production=False,
                            attempted={self.key:self.entry}, start=self.clock(3), finished=self.clock(9))
        self.save()

    def put(self, name, body):
        self.store[name] = body
        self.files[name] = dict(name=name, id=name, createdTime=self.clock(7), modifiedTime=self.clock(7),
                                md5Checksum=md5(body, usedforsecurity=False).hexdigest(),
                                sha256Checksum=fa.checksum(body))
        return dict(id=name, sha256=fa.checksum(body), bytes=len(body), verified_at=self.clock(8))

    def save(self):
        buf = BytesIO()
        with ZipFile(buf, "w") as z:
            z.writestr(self.key + ".pdf", self.body)
            z.writestr("items.json", fa.pack({self.key:self.entry}))
        self.receipt["verified"] = {
            "Originals000.zip": self.put("Originals000.zip",buf.getvalue()),
            "Plan.json": self.put("Plan.json",fa.pack(self.plan))}
        self.put("Receipt.json",fa.pack(self.receipt))

    def test_exact_source_is_cached_but_changed_record_never_matches(self):
        index = Originals(self.drive)
        self.assertIsNone(index.read(dict(self.item, news="another")))
        for _ in range(2):
            body, trace = index.read(self.item)
            self.assertEqual(body,self.body)
            self.assertEqual(trace["retrieved_at"],self.clock(6))
        self.assertEqual(self.drive.download_bytes.call_count,3)
        with self.assertRaises(fa.RelistingConflict):
            index.read(dict(self.item,subject="Changed facts"))

    def test_single_isolated_root_lookup(self):
        store = Mock()
        self.assertEqual(fa.read_isolated_sources(self.drive, recover_into=store), {})
        self.drive.list_folders.assert_called_once_with("root")
        self.assertEqual(store.recovered.read(self.item)[0], self.body)

    def test_corrupt_original_blocked(self):
        source = Originals(self.drive)
        self.store["Originals000.zip"] += b"edit"
        with self.assertRaises(ValueError):
            source.read(self.item)

    def test_denial_or_future_cannot_be_a_verified_original(self):
        for http in ([[403,True,self.clock(5)]], [[200,False,self.clock(5)]], [[200,True,self.clock(7)]]):
            self.entry["observed_http"] = http
            self.save()
            with self.assertRaises(ValueError):
                Originals(self.drive)

    def test_unfinished_archive_never_counts(self):
        del self.files["Receipt.json"]
        with self.assertRaises(ValueError):
            Originals(self.drive)

    def test_feed_uses_normal_validation_without_new_exchange_visit(self):
        from types import SimpleNamespace
        written = {}
        store = SimpleNamespace(files={}, previous=lambda:([],None), recorded=lambda item:False,
                                put=written.__setitem__, recovered=Originals(self.drive))
        browser = Mock(side_effect=AssertionError("unexpected browser request"))
        with patch.object(fa, "evidence", return_value=b"validated") as validate, \
                patch.object(fa, "finish_text", return_value={"remaining":0}):
            result = fa.process([self.item], {}, "2025-01-02", store, browser, monotonic()+300)
        self.assertEqual(result["counts"]["verified_recovery"],1)
        self.assertTrue(result["transport_complete"])
        self.assertFalse(result["assessment_complete"])
        self.assertFalse(result["forecast_credit"])
        browser.assert_not_called()
        validate.assert_called_once()
        self.assertEqual(validate.call_args.args[1], self.body)
        self.assertEqual(validate.call_args.args[0]["original_recovery"]["retrieved_at"], self.clock(6))
        self.assertEqual(written[self.key + ".zip"], b"validated")
