"""Synthetic private storage. Never contact a network or trigger an actual filing request."""
from copy import deepcopy
from hashlib import md5
from io import BytesIO
from unittest import TestCase, mock
import time

from reportlab.pdfgen.canvas import Canvas
from titan.ingest import filing_archive as ar, held_filings as held
from titan.pipeline.filing_publication import inventory

DAY = "2025-07-10"
ROW = dict(news="synthetic", code="123456", attachment="test.pdf", state="Listed",
           url="https://www.bseindia.com/xml-data/corpfiling/AttachLive/test.pdf",
           public=DAY+"T06:20:00+05:30", collected=DAY+"T07:02:00+05:30",
           page_hash="a"*64, subject="Fixture Limited - 123456 - Synthetic disclosure",
           tier=0, question="Which terms changed?")
KEY = ar.request_key(ROW)
HOLD, ORIGINAL = held.names(KEY)
TEXT = "Fixture Limited 123456. Synthetic disclosure of operating changes. No change to share capital or sales guidance."


class Memory:
    def __init__(self):
        self.raw, self.objects = {}, {}

    def ensure_path(self, path):
        return "private"

    def list_files(self, parent):
        return list(self.objects.values())

    def download_bytes(self, name):
        return self.raw[name]

    def create_bytes(self, folder, name, data, *, mimetype=None, description=None):
        if name in self.raw or folder != "private":
            raise ValueError("duplicate or foreign write")
        self.raw[name] = data
        self.objects[name] = dict(id=name, name=name, sha256Checksum=ar.checksum(data),
                                  md5Checksum=md5(data, usedforsecurity=False).hexdigest(),
                                  description=description)
        return name, ""


class TestHeldFilings(TestCase):
    def setUp(self):
        self.drive = Memory()
        buf = BytesIO()
        canvas = Canvas(buf, invariant=1)
        canvas.drawString(10, 700, TEXT)
        canvas.save()
        self.body = buf.getvalue()
        held.preserve(ar.Archive(self.drive), ROW, self.body, ValueError())
        self.digest = ar.checksum(self.body)
        readers = {reader:dict(input_sha256=self.digest, pages=1, opened_without_credentials=True,
                               observed_text=TEXT,render_sha256=[ar.checksum(reader.encode())])
                   for reader in ("MuPDF", "Poppler")}
        self.review = dict(key=KEY, schema="TITAN_HELD_REVIEW_1",
                           hold_sha256=ar.checksum(self.drive.raw[HOLD]), sha256=self.digest,
                           bytes=len(self.body), page_review_complete=True, identity_verified=True,
                           trade_clearance=False, forecast_credit=False, assessed=False,
                           verified_at=DAY+"T07:25:00+05:30", issuer_anchor="Fixture",
                           page_text=[TEXT], text_sha256=ar.checksum(ar.pack([TEXT])),
                           readers=readers, anchors=["Fixture","123456"])

    def approve(self):
        data = ar.pack(self.review)
        self.drive.create_bytes("private", "resolution-"+KEY+"-"+ar.checksum(data)+".json",data)

    def process(self, row=ROW):
        fetch = mock.Mock(side_effect=AssertionError("duplicate request"))
        try:
            return ar.process([row],{},DAY,ar.Archive(self.drive),fetch,time.monotonic()+180)
        finally:
            fetch.assert_not_called()

    def test_rejection_keeps_bytes(self):
        other = Memory()
        data = b"%PDF-1"
        result = ar.process([ROW],{},DAY,ar.Archive(other),lambda _:data,time.monotonic()+180)
        self.assertFalse(result["transport_complete"])
        self.assertEqual(other.raw[ORIGINAL], data)
        self.assertEqual(ar.checksum(data), held.parse(other.raw[HOLD])["body_hash"])

    def test_hold_without_independent_review(self):
        self.assertFalse(self.process()["transport_complete"])
        self.assertNotIn(KEY+".zip", self.drive.raw)

    def test_interrupted_hold(self):
        del self.drive.objects[HOLD]
        self.assertFalse(self.process()["transport_complete"])

    def test_resolved_without_changing_original_or_issuing_a_decision(self):
        raw = deepcopy(self.drive.raw)
        self.approve()
        for _ in range(2):
            result = self.process()
            self.assertTrue(result["transport_complete"])
            self.assertFalse(result["assessment_complete"] or result["forecast_credit"])
            self.assertEqual(result["counts"],{"reused":1})
            self.assertTrue(raw.items() <= self.drive.raw.items())
            self.assertEqual(inventory(self.drive,self.drive.objects,{"synthetic":KEY})["listed"],1)

    def test_new_subject_not_covered(self):
        self.approve()
        self.assertFalse(self.process(dict(ROW,subject="Other subject"))["transport_complete"])

    def test_corruption_after_verification(self):
        self.approve()
        self.process()
        self.drive.raw[ORIGINAL] += b"extra"
        with self.assertRaises(ValueError):
            inventory(self.drive,self.drive.objects,{"synthetic":KEY})

    def test_withdrawn_attestation(self):
        self.approve()
        self.process()
        del self.drive.objects[next(n for n in self.drive.objects if n.startswith("resolution-"))]
        with self.assertRaises(ValueError):
            inventory(self.drive,self.drive.objects,{"synthetic":KEY})
        self.assertFalse(self.process()["transport_complete"])

    def test_ambiguous_review(self):
        self.approve()
        self.review["verified_at"]=DAY+"T07:25:01+05:30"
        self.approve()
        self.assertFalse(self.process()["transport_complete"])

    def test_unconfirmed_text(self):
        self.review["readers"]["MuPDF"]["observed_text"] = "different party"
        self.approve()
        self.assertFalse(self.process()["transport_complete"])

    def test_second_reader_needs_credentials(self):
        self.review["readers"]["Poppler"]["opened_without_credentials"] = False
        self.approve()
        self.assertFalse(self.process()["transport_complete"])

    def test_unacceptable_verifications(self):
        baseline = deepcopy(self.drive)
        initial = deepcopy(self.review)
        for key, new in (("sha256", "0"*64), ("hold_sha256", "b"*64), ("identity_verified",False),
                         ("forecast_credit",True),("verified_at",DAY+"T07:00:00+05:30"),
                         ("page_text",["omitted"]), ("bytes",0), ("assessed",True),
                         ("trade_clearance",True), ("page_review_complete",False)):
            with self.subTest(field=key):
                self.drive = deepcopy(baseline)
                self.review = dict(initial,**{key:new})
                self.approve()
                self.assertFalse(self.process()["transport_complete"])

    def test_independent_readers_cannot_substitute_content(self):
        words = TEXT.split(".")[0]+". An announcement concerning different information on international expansion and pharmaceuticals."
        self.review.update(page_text=[words], text_sha256=ar.checksum(ar.pack([words])))
        for reader in self.review["readers"].values():
            reader["observed_text"] = words
        self.approve()
        self.assertFalse(self.process()["transport_complete"])

    def test_failed_review_preserves_other_work(self):
        self.review["sha256"] = "f"*64
        self.approve()
        second = dict(ROW, news="other", attachment="new.pdf", url=ROW["url"].replace("test.", "new."))
        fetch = mock.Mock(return_value=self.body)
        result = ar.process([ROW, second], {}, DAY, ar.Archive(self.drive), fetch, time.monotonic()+180)
        fetch.assert_called_once_with(second["url"])
        self.assertEqual(result["counts"], {"document_held": 1, "saved": 1})
        self.assertFalse(result["transport_complete"])
        self.assertIn(ar.request_key(second)+".zip", self.drive.raw)
        self.assertNotIn(KEY+".zip", self.drive.raw)

    def test_relisted_alias_does_not_trigger_another_download(self):
        other = dict(ROW, news="new-id")
        fetch = mock.Mock(side_effect=AssertionError("duplicate link"))
        result = ar.process([other, ROW], {}, DAY, ar.Archive(self.drive), fetch, time.monotonic()+180)
        fetch.assert_not_called()
        self.assertEqual(result["counts"], {"document_held": 1, "held_alias": 1})
        self.assertFalse(result["transport_complete"])
        self.assertEqual(result["held_or_retained"], 2)

    def test_missing_original_after_normalization_does_not_fall_back_to_zip(self):
        self.approve()
        self.assertTrue(self.process()["transport_complete"])
        del self.drive.objects[ORIGINAL]
        self.assertFalse(self.process()["transport_complete"])
        with self.assertRaises(ValueError):
            inventory(self.drive, self.drive.objects, {"synthetic": KEY})

    def test_reader_page_inflation(self):
        self.review.update(page_text=[TEXT, TEXT], text_sha256=ar.checksum(ar.pack([TEXT, TEXT])))
        for r in self.review["readers"].values():
            r["render_sha256"] *= 2
            r["pages"] = 2
        self.approve()
        self.assertFalse(self.process()["transport_complete"])

    def replace_body(self, body):
        self.drive = Memory()
        held.preserve(ar.Archive(self.drive), ROW, body, ValueError())
        h = ar.checksum(body)
        self.review.update(bytes=len(body), sha256=h, hold_sha256=ar.checksum(self.drive.raw[HOLD]))
        for r in self.review["readers"].values():
            r.update(input_sha256=h)
        self.approve()

    def test_append_after_eof(self):
        self.replace_body(self.body + b"\n1 0 obj\n<<>>\nendobj")
        self.assertFalse(self.process()["transport_complete"])

    def test_truncation_not_eligible(self):
        self.replace_body(self.body[:self.body.rfind(b"%%EOF")])
        self.assertFalse(self.process()["transport_complete"])

    def test_unexplained_suffix_not_accepted_even_with_matching_hash(self):
        self.replace_body(self.body + bytes(4300))
        self.assertFalse(self.process()["transport_complete"])


class TestAdministrativeEvidence(TestCase):
    """Only a bounded non-executable suffix can qualify for the text-only rule."""
    def setUp(self):
        phrase = "Closure of Trading Window for designated persons and their relatives from 1 January until 48 hours after results. The issuer will communicate the meeting date in a subsequent release."
        self.row = dict(ROW, subject="Fixture Limited - 123456 - Closure of Trading Window")
        self.words = [phrase]
        self.note = dict(scope="administrative_text_only", trailer_checked=True,
                         signature_status="UNVERIFIED", corroboration_checked=True,
                         confirmed_passage=phrase, anchors=["Trading Window", "48 hours"],
                         verified_at=DAY+"T07:20:00+05:30",
                         corroboration=dict(record="fixture", manifest_hash="a"*64,
                                            review_time=DAY+"T07:04:00+05:30",
                                            earlier_issuer_letter="https://nsearchives.nseindia.in/corporate/fixture.pdf"),
                         readers={k:dict(observed_text=phrase) for k in ("MuPDF","Poppler")})
        # Artificial shape tokens only. No real document, certificate or signature.
        trailer = b"%%EOF\r\n"
        prefix = b"/ByteRange[ 0 0064 5064 7] /Contents".rjust(64)
        self.body = prefix + b"<" + b"0"*4998 + b">" + trailer + bytes(4) + b"<30" + b"1"*4996 + b">"

    def check(self, body):
        self.note.update(suffix_sha256=ar.checksum(body[body.rfind(b"%%EOF")+5:]), exchange_bytes=len(body))
        return held.check_ending(body, self.row, self.note, self.words)

    def test_content_only(self):
        result = self.check(self.body)
        self.assertEqual(result["signature_status"], "UNVERIFIED")
        self.assertEqual(result["verification_scope"], "administrative_text_only")

    def test_reject_extra_object(self):
        with self.assertRaises(ValueError):
            self.check(self.body[:-9] + b"1 0 obj!>")

    def test_reject_conflicting_wording(self):
        self.note["readers"]["MuPDF"]["observed_text"] += " amendment"
        with self.assertRaises(ValueError):
            self.check(self.body)

    def test_reject_unrelated_announcement(self):
        self.row["subject"] = "Funding proposal"
        with self.assertRaises(ValueError):
            self.check(self.body)

    def test_reject_signature_claim(self):
        self.note["signature_status"] = "VERIFIED"
        with self.assertRaises(ValueError):
            self.check(self.body)
