"""Local synthetic tests for evidence reuse, token refresh and interrupted writes."""
from hashlib import md5, sha256
from types import SimpleNamespace
from unittest import TestCase, mock

from titan.ingest.filing_archive import Archive, description
from titan.ingest.research_receipt import reusable_keys, verified_match
from titan.pipeline.consolidation import identity
from titan.storage.gdrive import GoogleDriveClient, build_drive_service

WHEN = "2025-09-04T10:00:00+05:30"


class MatchTests(TestCase):
    def setUp(self):
        self.ann = {"n": dict(news_id="n", scrip_code="123456", attachment="A.pdf", news_dt=WHEN,
                              isin="IN1234567890", subject="notice", exchange_summary="test")}
        self.q = dict(source_record_id="n", attachment="A.pdf", public_time=WHEN, decision_id="d",
                      pending_id="p", event_id="e", security={"isin": "IN1234567890"},
                      event_summary="test", exact_unanswered_question="what changed?")
        self.row = dict(notice="n", status="Routine", isin="IN1234567890", scrip="123456",
                        public_time=WHEN, binding=identity(self.q, self.ann), document_sha256="a"*64,
                        source_url="https://www.bseindia.com/xml-data/corpfiling/AttachHis/A.pdf")
        self.seed = dict(prepared=WHEN, parent="previous", filings=[self.row])

    def matches(self):
        prior = reusable_keys([None, self.seed], WHEN, "current")
        return verified_match(self.q, self.ann, prior)

    def test_exact_match(self):
        self.assertTrue(self.matches())

    def test_changed_question_needs_original(self):
        self.q["exact_unanswered_question"] = "was the contract corrected?"
        self.assertFalse(self.matches())

    def test_missing_isin(self):
        self.ann["n"]["isin"] = ""
        self.assertFalse(self.matches())

    def test_different_issuer(self):
        self.row["scrip"] = "654321"
        self.assertFalse(self.matches())

    def test_missing_hash(self):
        del self.row["document_sha256"]
        self.assertFalse(self.matches())

    def test_changed_attachment(self):
        self.q["attachment"] = "B.pdf"
        self.assertFalse(self.matches())

    def test_future(self):
        self.seed["prepared"] = "2025-09-05T00:00:00+05:30"
        self.assertFalse(self.matches())

    def test_pending_or_linked(self):
        for variant in (dict(status="Pending"), dict(event_group="other"), dict(linked_reply="x")):
            with self.subTest(variant=variant):
                self.seed["filings"] = [dict(self.row, **variant)]
                self.assertFalse(self.matches())


class Drive(GoogleDriveClient):
    def __init__(self):
        super().__init__(None, "root")
        self.find_file = mock.Mock()
        self.create_bytes = mock.Mock(side_effect=BrokenPipeError("connection lost"))
        self.download_bytes = mock.Mock()
        self.ensure_path = mock.Mock(return_value="archive")
        self.list_files = mock.Mock(return_value=[])


class ArchiveTests(TestCase):
    def setUp(self):
        self.drive = Drive()
        self.store = Archive(self.drive)
        self.name = "f"*64 + ".text.json"
        self.payload = b'{"schema":"test"}'
        self.info = dict(id="saved",name=self.name,sha256Checksum=sha256(self.payload).hexdigest(),
                         md5Checksum=md5(self.payload,usedforsecurity=False).hexdigest(),
                         description=description(self.payload,self.name))
        self.drive.find_file.return_value = self.info
        self.drive.download_bytes.return_value = self.payload

    def tearDown(self):
        self.drive.create_bytes.assert_called_once()
        self.drive.find_file.assert_called_once_with("archive", self.name, require_unique=True)

    def test_read_exact_write_once(self):
        self.store.put(self.name,self.payload)
        self.drive.download_bytes.assert_called_once_with("saved")
        self.assertEqual(self.store.files[self.name]["id"],"saved")

    def test_absent(self):
        self.drive.find_file.return_value = None
        with self.assertRaises(BrokenPipeError):
            self.store.put(self.name,self.payload)
        self.assertNotIn(self.name,self.store.files)

    def test_changed_metadata(self):
        self.info["sha256Checksum"] = "0"*64
        with self.assertRaises(BrokenPipeError):
            self.store.put(self.name,self.payload)
        self.drive.download_bytes.assert_not_called()

    def test_wrong_readback(self):
        self.drive.download_bytes.return_value = b"unexpected"
        with self.assertRaisesRegex(ValueError,"hash mismatch"):
            self.store.put(self.name,self.payload)

    def test_ambiguous(self):
        self.drive.find_file.side_effect = ValueError("ambiguous")
        with self.assertRaisesRegex(ValueError,"ambiguous"):
            self.store.put(self.name,self.payload)


class AuthTests(TestCase):
    def test_refresh_connections_are_independent(self):
        import sys
        sessions = []
        class OAuth:
            def __init__(self,**kwargs):
                pass
            def refresh(self,request):
                sessions.append(request.session)
        config = SimpleNamespace(refresh_token="fake",client_id="test",client_secret="fake")
        libs = {"google.auth.transport.requests": SimpleNamespace(Request=SimpleNamespace),
                "google.oauth2.credentials": SimpleNamespace(Credentials=OAuth),
                "googleapiclient.discovery": SimpleNamespace(build=lambda *a,**kw:kw["credentials"])}
        with mock.patch.dict(sys.modules,libs):
            from requests import Session
            with mock.patch.object(Session,"close",autospec=True) as close:
                client = build_drive_service(config)
                stale = object()
                client.refresh(stale)
                self.assertEqual(len(sessions),2)
                self.assertIsNot(sessions[0],sessions[1])
                self.assertNotIn(stale,sessions)
                self.assertEqual(close.call_count,2)


class DeliveryTests(TestCase):
    def test_after_holiday(self):
        from datetime import date
        from titan.storage.gdrive import _delivery_sessions
        calendar = {"2025-09-08": "2025-09-04", "2025-09-04": "2025-09-03"}
        with mock.patch("titan.storage.gdrive.previous_trading_day", side_effect=calendar.__getitem__):
            for prefix in ("run-", "pipeline-"):
                self.assertEqual(_delivery_sessions(prefix+"evening", date(2025,9,8)), ("2025-09-04",))
                self.assertEqual(_delivery_sessions(prefix+"morning", date(2025,9,7)),
                                 ("2025-09-04", "2025-09-03"))
                self.assertEqual(_delivery_sessions(prefix+"weekly", date(2025,9,7)), ())
                self.assertEqual(_delivery_sessions(prefix+"postmarket", date(2025,9,7)), ())
                self.assertEqual(_delivery_sessions(prefix+"morning", None), ())

    def test_postmarket_continuity(self):
        from datetime import datetime
        from titan.pipeline.bse_delivery import export, decode_history
        from titan.pipeline.postmarket_continuity import build, attach
        cutoff = datetime.fromisoformat(WHEN)
        earlier = "2025-09-03"
        for variant in ("good", "checksum", "wrong_date", "today", "late", "volume"):
            with self.subTest(variant=variant):
                day = WHEN[:10] if variant == "today" else earlier
                item = dict(day=day, source="f"*64, rows={"123456":[17,5]}, available=day+"T09:00:00+05:30")
                if variant == "wrong_date":
                    item["day"] = "2025-09-02"
                elif variant == "late":
                    item["available"] = WHEN.replace("10:00", "17:00")
                elif variant == "volume":
                    item["rows"]["123456"][1] = 19
                old = export(dict(recent={day:item}, status={"x":"Matched"}, errors=[], seed_sha256=None))
                if variant == "checksum":
                    old["sha256"] = "9"*64
                parent = dict(bse_delivery_history=old, run_metadata={"session_date":WHEN[:10]},
                              triage_summary={"pending_items":[]})
                meta = dict(parent="yesterday")
                with mock.patch("titan.pipeline.postmarket_continuity.prior_context",return_value=({}, {}, meta)):
                    tri, state = build([], "test", cutoff, parent, {})
                doc = dict(incoming_evidence={"bse_announcements":{"rows":[]}},
                           sector_map_coverage={}, run_metadata={"session_date":WHEN[:10]},
                           triage_summary=dict(pending_items=tri.pending_items))
                attach(doc, state, {"status":"VERIFIED_ZERO"})
                self.assertNotIn("_prior_delivery", doc["postmarket_continuity"])
                if variant == "good":
                    current = doc["bse_delivery_history"]
                    self.assertEqual(decode_history(current, cutoff), {day:item})
                    self.assertEqual(current["days"], {})
                    self.assertFalse(doc["run_metadata"]["price_evidence"]["current_session_verified"])
                else:
                    self.assertNotIn("bse_delivery_history",doc)
                    self.assertIn("prior_delivery_issue",doc["postmarket_continuity"])
