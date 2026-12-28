"""Synthetic diagnostics. No cloud account or exchange is used."""
from datetime import datetime
from io import BytesIO
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from zipfile import ZipFile

from titan.pipeline.withheld_review import pack, retain

DAY = "2025-03-12"
START = datetime.fromisoformat(DAY+"T09:00:00+05:30")
MODE = "EVENING_DISCOVERY"


class Memory:
    def __init__(self):
        self.blobs = {}
    def ensure_folder(self, name):
        assert name == "withheld_reviews"
        return name
    def find_file(self, parent, name, *, require_unique):
        assert require_unique and parent == "withheld_reviews"
        return {"id":name} if name in self.blobs else None
    def create_bytes(self, parent, name, body, *, mimetype):
        assert name not in self.blobs and parent == "withheld_reviews"
        self.blobs[name] = body
        return name, ""
    def download_bytes(self, ident):
        return self.blobs[ident]


def fixture(names):
    at = START.isoformat()
    run = dict(run_id="RUN009", mode=MODE, session_date=DAY, completion_time_ist=at)
    return dict(zip(names, [b"{}", json.dumps(dict(run_metadata=run, generated_at_ist=at)).encode(),
                            json.dumps(dict(run=run)).encode()]))


class TestHeld(unittest.TestCase):
    def setUp(self):
        self.names = ("r","d","p")
        self.raw = fixture(self.names)
        self.args = self.names, MODE, DAY, START, "UPSTREAM"
        self.client = Memory()
    def test_exact_archive(self):
        name, data = pack(self.raw, *self.args)
        with ZipFile(BytesIO(data)) as z:
            manifest = json.loads(z.read("withheld.json"))
            for k in ("publishable", "trade_clearance", "forecast_credit"):
                self.assertIs(manifest[k], False)
            for k in self.names:
                self.assertEqual(z.read("evidence/"+k), self.raw[k])
        self.assertEqual(retain(self.client,name,data), retain(self.client,name,data))
        self.assertEqual(len(self.client.blobs), 1)
        with self.assertRaises(ValueError):
            retain(self.client,name,b"changed")
        self.assertEqual(self.client.blobs[name], data)
    def test_invalid(self):
        for field, new in [(1,"MORNING_SCAN"),(2,"2025-03-11"),(3,START.replace(hour=10))]:
            args = list(self.args)
            args[field] = new
            with self.assertRaises(ValueError):
                pack(self.raw, *args)
        for contents in [b"{}", b"", b'{"run":{}}']:
            with self.assertRaises((KeyError, ValueError)):
                pack(dict(self.raw,p=contents), *self.args)
    def test_no_release(self):
        from titan.pipeline.filing_publication import release, NAMES
        svc = SimpleNamespace(client=self.client, sync_up=Mock(), publish_daily=Mock(),
                              _daily_snapshot=("processed",fixture(NAMES)))
        release(svc,"run-evening",None,DAY,START,True,False,True)
        svc.publish_daily.assert_not_called()
        self.assertEqual(len(self.client.blobs),1)
        svc.sync_up.assert_called_once_with()
    def test_fault_preserved(self):
        from titan.pipeline.filing_publication import release, NAMES
        svc = SimpleNamespace(client=self.client, sync_up=Mock(), publish_daily=Mock(side_effect=RuntimeError("gate")),
                              _daily_snapshot=("processed",fixture(NAMES)))
        with patch("titan.pipeline.filing_publication.archive.JOBS", {}):
            with self.assertRaisesRegex(RuntimeError,"gate"):
                release(svc,"run-evening",None,DAY,START,True,True,True)
        self.assertEqual(len(self.client.blobs),1)
        svc.publish_daily.assert_called_once()
    def test_readback(self):
        self.client.download_bytes = Mock(return_value=b"truncated")
        with self.assertRaises(ValueError):
            retain(self.client,*pack(self.raw,*self.args))
        self.client.download_bytes.assert_called_once()
