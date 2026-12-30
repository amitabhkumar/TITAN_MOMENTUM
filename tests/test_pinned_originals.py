"""Synthetic private byte-source tests. No cloud, browser, real data or real pins."""
from datetime import datetime
from hashlib import md5
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch
from zipfile import ZipFile
import time

from pypdf import PdfWriter
from titan.ingest import filing_archive as fa, private_holds as ph
from titan.ingest.research_receipt import capture


DAY = "2026-07-03"
GOOD = "VALIDATED_DATED_RECORDS"


def ts(hour):
    return f"{DAY}T{hour:02d}:00:00+05:30"


class TestPinnedOriginals(TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.dir = Path(temporary.name)
        self.url = "https://www.bseindia.com/xml-data/corpfiling/AttachLive/example.pdf"
        self.row = dict(NEWSID="example", SCRIP_CD=123456, DissemDT=ts(1),
                        NEWSSUB="Example disclosure", ATTACHMENTNAME="example.pdf", Fld_Attachsize=None)
        self.item = self.live()
        self.key = fa.request_key(self.item)
        pdf = PdfWriter()
        pdf.add_blank_page(width=100, height=100)
        buf = BytesIO()
        pdf.write(buf)
        self.raw = buf.getvalue()
        self.fetch = Mock(side_effect=AssertionError("Should never request a previously held link"))
        self.saved = {}
        self.folder = dict(name="TITAN_R135_20260703_PRIVATE_MISSING_ONLY_VERIFIED", id="folder")
        self.store = SimpleNamespace(files={}, batch_keys=set(), proofs={}, sources={},
                                     previous=lambda: ([], None), recorded=lambda _: False,
                                     put=lambda n, d: self.saved.update({n: d}))

    def live(self, bad_dom=False):
        page = fa.pack({"Table": [self.row]})
        dom = fa.pack({"links": [{"url": self.url}]})
        name = DAY + "_ann_page_001"
        (self.dir / (name + ".json")).write_bytes(page)
        (self.dir / (name + "_after_dom.json")).write_bytes(dom)
        req = dict(file=name + ".json", http_status=200, bytes=len(page), sha256=fa.checksum(page),
                   retrieved_at=ts(15), after_dom=dict(file=name + "_after_dom.json", bytes=len(dom),
                                                      sha256=fa.checksum(dom)))
        manifest = dict(dataset="announcements", requested_report_date=DAY, status=GOOD,
                        started_at=ts(14), page_http_status=200, access_errors=[], source_url=ph._UI,
                        daily_reconciliation=[dict(date=DAY, status=GOOD, requests=[req])])
        (self.dir / "manifest.json").write_bytes(fa.pack(manifest))
        [item], issues = fa.read_capture(self.dir, DAY, datetime.fromisoformat(ts(14)))
        self.assertFalse(issues)
        if bad_dom:
            (self.dir / (name + "_after_dom.json")).write_bytes(b"{}")
        return item

    def load(self, declared=None, end_change=None, state_change=None, pin_change=None,
             altered=None, absent=False, bind=True, modified=False):
        files, bodies, verified = [], {}, {}

        def put(name, data, hour):
            files.append(dict(name=name, id=name, sha256Checksum=fa.checksum(data),
                              createdTime=ts(hour), modifiedTime=ts(hour),
                              md5Checksum=md5(data, usedforsecurity=False).hexdigest()))
            verified[name] = dict(id=name, bytes=len(data), sha256=fa.checksum(data),
                                  verified_at=ts(hour+1))
            bodies[name] = data

        original = dict(self.item, request_key=self.key, bytes_declared=declared,
                        page_hash=fa.checksum(b"earlier page"), collected=ts(2))
        flags = dict.fromkeys(ph._FLAGS, False)
        common = dict(flags, day=DAY, request="input", request_sha256=fa.checksum(fa.pack([original])),
                      execution="job", start=ts(3), attachments_requested=True)
        plan = dict(common, source=ph._UI, items=[original], visible=True,
                    skipped_existing=[], max_passes=1, retries=0)
        put("Plan.json", fa.pack(plan), 4)
        state = dict(news=self.item["news"], scrip=self.item["code"], start=ts(6), retrieved=ts(8),
                     key=self.key, observed_http=[[200, ts(7)]], verified_http=True,
                     bytes=len(self.raw), match=False, sha256=fa.checksum(self.raw))
        state.update(state_change or {})
        name = "Held-" + self.key + ".zip"
        buf = BytesIO()
        with ZipFile(buf, "w") as z:
            z.writestr("original.pdf", self.raw if altered is None else altered)
            z.writestr("receipt.json", fa.pack(state))
        put(name, buf.getvalue(), 9)
        state.setdefault("held", "UnknownDeclaredSize")
        end = dict(common, attempted={self.url: state}, finished=ts(11), verified=dict(verified),
                   stop=[], status="PARTIAL", skipped=0, matching=0)
        end.update(end_change or {})
        put("Receipt.json", fa.pack(end), 12)
        if modified:
            files[1]["modifiedTime"] = ts(13)
        private = dict(plan=fa.checksum(bodies["Plan.json"]), terminal=fa.checksum(bodies["Receipt.json"]),
                       originals={self.key: dict(zip=fa.checksum(bodies[name]), pdf=fa.checksum(self.raw))})
        private.update(pin_change or {})
        if not absent:
            (self.dir / "private_evidence_hashes.json").write_bytes(fa.pack(private))
        else:
            (self.dir / "private_evidence_hashes.json").unlink(missing_ok=True)
        drive = SimpleNamespace(list_files=lambda _: files, download_bytes=bodies.__getitem__)
        with patch.object(ph, "__file__", str(self.dir / "private_holds.py")):
            index = ph.Holds(drive, [self.folder])
        if bind:
            index.observe(self.dir, [self.item], DAY)
        self.store.private_holds = index

    def run_one(self):
        self.saved.clear()
        outcome = fa.process([self.item], {}, DAY, self.store, self.fetch, time.monotonic() + 300)
        self.fetch.assert_not_called()
        self.assertIsNone(outcome["stopped"])
        self.assertFalse(outcome["assessment_complete"] or outcome["forecast_credit"])
        return outcome

    def assert_held(self):
        result = self.run_one()
        self.assertFalse(result["transport_complete"] or result["collection_complete"])
        self.assertEqual(result["remaining"], 1)
        self.assertNotIn(self.key + ".zip", self.saved)

    def test_verified_bytes_must_pass_ordinary_archive_and_readback(self):
        self.load()
        result = self.run_one()
        self.assertTrue(result["transport_complete"])
        self.assertEqual(result["counts"]["verified_recovery"], 1)
        name = self.key + ".zip"
        capture(self.store, name, self.saved[name])
        proof = self.store.proofs[self.item["news"]]
        trace = proof["row"]["original_recovery"]
        self.assertEqual(proof["sha256"], fa.checksum(self.raw))
        self.assertEqual(trace["retrieved_at"], ts(8))
        self.assertFalse(trace["publishable"] or trace["forecast_credit"] or proof["assessed"])

    def test_missing_pins_altered_archive_and_incomplete_pass(self):
        for changes in (dict(absent=True), dict(pin_change={"terminal": fa.checksum(b"wrong")}),
                        dict(altered=self.raw + b"\n"), dict(modified=True), dict(bind=False),
                        dict(end_change={"stop": ["Budget"]}), dict(end_change={"attempted": {}}),
                        dict(end_change={"production": True})):
            with self.subTest(changes=list(changes)):
                self.load(**changes)
                self.assert_held()

    def test_only_explicit_null_size_and_single_http_success(self):
        for changes in (dict(declared=123), dict(declared=0), dict(state_change={"bytes": 12}),
                        dict(state_change={"retrieved": ts(6)}), dict(state_change={"verified_http": False}),
                        dict(state_change={"observed_http": [[403, ts(7)]]}),
                        dict(state_change={"observed_http": [[200, ts(7)], [200, ts(7)]]}),
                        dict(state_change={"held": "Size"})):
            with self.subTest(changes=changes):
                self.load(**changes)
                self.assert_held()

    def test_live_declaration_or_dom_conflict_invalidates_scope(self):
        for value in (0, 127, len(self.raw)):
            self.row["Fld_Attachsize"] = value
            self.item = self.live()
            self.load()
            self.assert_held()
        self.row["Fld_Attachsize"] = None
        self.item = self.live(bad_dom=True)
        self.load()
        self.assert_held()

    def test_different_live_subject_or_question_never_accepted(self):
        self.load()
        self.item["question"] = "Changed question"
        self.assert_held()
