"""Synthetic worker tests: private negative inventory cannot certify a document."""
from hashlib import md5
from types import SimpleNamespace
import time
import unittest
from unittest.mock import Mock, patch

from titan.ingest import filing_archive as fa, postmarket_filings as pm

DAY = "2026-07-03"


def row(news, pdf=None):
    file = pdf or news + ".pdf"
    return dict(news=news, code="123456", tier=1, public=DAY + "T12:00:00+05:30",
                state="Listed", subject="Example", attachment=file,
                url="https://www.bseindia.com/xml-data/corpfiling/AttachLive/" + file)


def inventory(item, malformed=False):
    key = fa.request_key(item)
    body = fa.pack(dict(day=DAY, source="https://www.bseindia.com/corporates/ann.html",
                        production=False, publishable=False,
                        items=[dict(item, request_key=key, bytes_declared=None)]))
    plan = dict(id="plan", name="Plan.json", createdTime="T", modifiedTime="T",
                md5Checksum=md5(body, usedforsecurity=False).hexdigest(),
                sha256Checksum=("0"*64 if malformed else fa.checksum(body)))
    files = [plan, {"name": "Held-" + key + ".zip"}]
    drive = SimpleNamespace(list_files=lambda _: files, download_bytes=lambda _: body)
    folder = dict(name="TITAN_R135_20260703_PRIVATE_MISSING_ONLY_VERIFIED", id="a")
    from titan.ingest.private_holds import Holds
    # Keep this fixture independent of the deployment's private evidence.
    with patch("titan.ingest.private_holds.pins", return_value={}):
        return Holds(drive, [folder])


def store():
    return SimpleNamespace(files={}, isolated={}, batch_keys=set(), previous=lambda: ([], None),
                           recorded=lambda _: False, put=Mock(), recovered=SimpleNamespace(
                               read=lambda _: None, by_key={}))


class TestPrivateHolds(unittest.TestCase):
    def setUp(self):
        self.store = store()
        self.fetch = Mock(return_value=b"%PDF-synthetic")
        self.a, self.b = row("a"), row("b")

    def run_items(self, *rows):
        with patch.object(fa, "evidence", return_value=b"synthetic"):
            return fa.process(list(rows), {}, DAY, self.store, self.fetch, time.monotonic() + 300)

    def test_private_key_and_alias_stay_open(self):
        self.store.private_holds = inventory(self.a)
        alias = row("early", "A.pdf")
        alias["url"] = alias["url"].replace("AttachLive", "AttachHis")
        result = self.run_items(self.a, self.b, alias)
        self.fetch.assert_called_once_with(self.b["url"])
        self.assertEqual(result["counts"]["private_held"], 2)
        self.assertEqual(result["remaining"], 2)
        for field in ("transport_complete", "collection_complete", "assessment_complete", "forecast_credit"):
            self.assertFalse(result[field])

    def test_invalid_plan_holds_exact_key_only(self):
        self.store.private_holds = inventory(self.a, malformed=True)
        self.assertEqual(self.store.private_holds.keys, {fa.request_key(self.a)})
        self.assertEqual(self.store.private_holds.names, set())
        self.run_items(self.a, self.b)
        self.fetch.assert_called_once_with(self.b["url"])

    def test_dynamic_proxy_cannot_fabricate_an_index(self):
        proxy = Mock()
        self.assertFalse(fa._private_hold(proxy, self.a))
        proxy.private_holds = inventory(self.a)
        self.assertTrue(fa._private_hold(proxy, self.a))
        self.assertFalse(fa._private_hold(proxy, self.b))

    def test_pin_alone_blocks_but_cannot_authorize_reuse(self):
        from titan.ingest.private_holds import Holds
        trusted = {"originals": {fa.request_key(self.a): {}}}
        with patch("titan.ingest.private_holds.pins", return_value=trusted):
            index = Holds(Mock(), [])
        self.assertTrue(index.blocks(self.a))
        self.assertFalse(index.permits(self.a))
        self.assertFalse(index.blocks(self.b))
        self.assertEqual(index.ready, {})

    def test_postmarket_workers(self):
        self.store.private_holds = inventory(self.a)
        rows = [self.a, self.b, row("alias", "a.pdf")]
        wants, counts = pm.select(rows, DAY, self.store)
        self.assertEqual(wants, [self.b])
        self.assertEqual(counts["private_held"], 2)
        self.store.recovered.by_key = {fa.request_key(x): None for x in rows}
        self.assertEqual(pm.recovery_scope(rows, self.store, DAY), {fa.request_key(self.b): self.b})

    def test_ordinary_validation_retains_precedence(self):
        self.store.private_holds = inventory(self.a)
        self.store.recorded = lambda x: x == self.a
        result = self.run_items(self.a)
        self.fetch.assert_not_called()
        self.assertEqual(result["counts"]["reused"], 1)

    def test_conflict_and_earlier_alias_are_local_only(self):
        for exc, field in ((fa.RelistingConflict, "relisting_conflict"),
                           (fa.SupplementConflict, "supplement_conflict")):
            with self.subTest(field=field):
                def read(item):
                    if item == self.a:
                        raise exc("hold")
                self.fetch.reset_mock()
                self.store.recovered.read = read
                self.store.recovered.by_key = {fa.request_key(self.a): None}
                alias = row("0", "a.pdf")
                result = self.run_items(self.a, self.b, alias)
                self.fetch.assert_called_once_with(self.b["url"])
                self.assertEqual(result["counts"][field], 1)
                self.assertIsNone(result["stopped"])
                self.assertEqual(set(result["missing_by_key"]), {fa.request_key(x) for x in (alias, self.a)})
                self.assertFalse(result["transport_complete"])

    def test_shared_url_cannot_override_recovered_conflict(self):
        self.store.shared_sources = {self.a["url"]: "earlier.zip"}
        self.store.recovered.by_key = {fa.request_key(self.a): None}
        self.store.recovered.read = lambda x: None if x == self.b else self.conflict()
        result = self.run_items(self.a, self.b)
        self.fetch.assert_called_once_with(self.b["url"])
        self.assertEqual(result["counts"]["relisting_conflict"], 1)
        self.assertEqual(result["remaining"], 1)

    @staticmethod
    def conflict():
        raise fa.RelistingConflict("hold")

    def test_other_errors_still_stop_worker(self):
        self.store.recovered.read = Mock(side_effect=ValueError("integrity error"))
        result = self.run_items(self.a, self.b)
        self.fetch.assert_not_called()
        self.assertEqual(result["stopped"], "ValueError")
        self.assertEqual(result["remaining"], 2)

    def test_network_denial_still_stops(self):
        self.fetch.side_effect = PermissionError("403")
        result = self.run_items(self.a, self.b)
        self.fetch.assert_called_once_with(self.a["url"])
        self.assertEqual(result["stopped"], "PermissionError")
