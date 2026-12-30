"""Synthetic and offline only. No credentials, exchange traffic or production IDs."""
from datetime import datetime
from hashlib import md5
from io import BytesIO
import json
from time import monotonic
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch
from zipfile import ZipFile, ZIP_DEFLATED, ZIP_STORED

from titan.ingest import filing_archive as fa
from titan.ingest.recovered_originals import Originals


DAY = "2025-01-02"


def at(m):
    return DAY + f"T07:{m:02d}:00+05:30"


class Fixture:
    root_folder_id = "root"

    def __init__(self, *, prior=False, alias=False, partial=False, bad_time=False,
                 bad_path=False, status=200, expired=False, wrong_size=False):
        self.files, self.data, self.calls = {}, {}, []
        self.links = {"root": [dict(id="folder", name="TITAN_R132_20250102_PRIVATE_" +
                                    ("PRIOR_ORIGINALS" if prior else "CASE_CHECK"))]}
        parent = "root"
        for name in ("staging", "ingest-morning", DAY, "bse_data", "announcements"):
            self.links.setdefault(parent, []).append(dict(id=name, name=name))
            parent = name
        self.flags = dict(production=False, publishable=False, forecast_credit=False, assessment_complete=False,
                          historical_substitution=False, trade_clearance=False, attachments_requested=True)
        self.body = b"%PDF-1.7\nsynthetic example\n%%EOF"
        self.items, rows, contents, results, trace = [], [], {}, {}, []
        for n in range(2):
            news, code, pdf = f"example-{n}", str(600000+n), f"attachment-{n}.pdf"
            url = "https://www.bseindia.com/xml-data/corpfiling/AttachLive/" + pdf
            item = dict(news=news, code=code, attachment=pdf, public=at(1), collected=at(3), url=url,
                        subject="Example corporate update", state="Listed")
            raw = dict(NEWSID=news, SCRIP_CD=int(code), DissemDT=at(1), ATTACHMENTNAME=pdf,
                       NEWSSUB=item["subject"], Fld_Attachsize=len(self.body)+int(wrong_size))
            payload = fa.pack({"Table":[raw]})
            self.add(f"{DAY}_ann_page_{n+1:03d}.json", payload, 3, "announcements")
            routine, question, _, priority = fa.classify_bse_notice(raw)
            item.update(question=question, tier=2 if routine else (0 if priority else 1),
                        page_hash=fa.checksum(payload))
            self.items.append(item)
            key = fa.request_key(item)
            row = dict(news_id=news, scrip_code=code, key=key, attachment=pdf, attachment_url=url,
                       publication_IST=at(0) if bad_time and n == 0 else at(1),
                       receipt_date=at(3), page_sha256=item["page_hash"])
            if prior:
                row.update(announcement=item["subject"], bytes_declared=len(self.body),
                           alternate_keys=["a"*64] if alias and n == 0 else [],
                           manifest=[dict(sha256=item["page_hash"], retrieved_at=at(3))],
                           NEWSID=news, SCRIP_CD=int(code), ATTACHMENTNAME=pdf)
            rows.append(row)
            if partial and n:
                continue
            fname = key+".pdf" if prior else pdf
            contents[fname] = self.body
            e = dict(news=news, scrip=code, bytes=len(self.body), sha256=fa.checksum(self.body),
                     file=fname, start=at(8+n*3), retrieved=at(59 if expired else 10+n*3))
            if prior:
                e.update(observed_http=[[status,at(9+n*3)]], batch=0, key=key, verified_http=True, match=True)
            results[url] = e
            trace.append(dict(url=url, status=status, at=at(9+n*3)))
        label = "originals" if prior else "evidence"
        plan = dict(self.flags, items=rows, visible=True, retries=0, max_passes=1, day=DAY, start=at(4),
                    collector_sha256="b"*64, reader_sha256="c"*64, browser_budget_seconds=3270 if prior else 900,
                    execution="titan-r132-"+label+"-abcdef0-example",
                    source="https://www.bseindia.com/corporates/ann.html")
        if bad_path:
            contents["../other.pdf"] = self.body
        if prior:
            request = fa.pack(rows) + b"\n"
            plan.update(request="scope", request_sha256=fa.checksum(request), skipped_existing=[])
            contents["items.json"] = fa.pack(results)
            proof = dict(self.flags, day=DAY, start=at(4), execution=plan["execution"], attempted=results,
                         request="scope", request_sha256=fa.checksum(request), skipped=0, matching=len(results),
                         stop=[dict(reason="Budget", at=at(14))] if partial else [])
        else:
            contents["steps.json"] = fa.pack(dict(results=results, stopped=[], trace=trace))
            contents["index.json"] = fa.pack({k:dict(bytes=len(v), sha256=fa.checksum(v)) for k,v in contents.items()})
            proof = dict(plan, frozen_scan_unchanged=True, evidence_index_sha256=fa.checksum(contents["index.json"]),
                         verification=dict(exit=0, timeout=False, denial_or_failure=[],
                                           verified_pdf_ids=[r["news_id"] for r in rows]))
        buffer = BytesIO()
        with ZipFile(buffer, "w", ZIP_STORED if prior else ZIP_DEFLATED) as bundle:
            for name, data in contents.items():
                bundle.writestr(name, data)
        self.batch = "Originals000.zip" if prior else "Capture.zip"
        proof["verified"] = {"Plan.json":self.add("Plan.json", fa.pack(plan), 6),
                             self.batch:self.add(self.batch, buffer.getvalue(), 14)}
        proof.update(status="PARTIAL" if partial else "CAPTURED", finished=at(16))
        self.add("Receipt.json", fa.pack(proof),17)

    def add(self, name, value, stamp, parent="folder"):
        self.data[name] = value
        self.files.setdefault(parent, {})[name] = dict(name=name, id=name, createdTime=at(stamp),
            modifiedTime=at(stamp), md5Checksum=md5(value, usedforsecurity=False).hexdigest(),
            sha256Checksum=fa.checksum(value))
        return dict(bytes=len(value), id=name, sha256=fa.checksum(value), verified_at=at(stamp+1))

    def list_folders(self, parent):
        return self.links[parent]

    def list_files(self, parent):
        return list(self.files[parent].values())

    def download_bytes(self, key):
        self.calls.append(key)
        return self.data[key]


class TestPriorOriginals(TestCase):
    def test_old_folder_cold_then_verified_once(self):
        drive = Fixture()
        reader = Originals(drive)
        self.assertIsNone(reader.read(dict(drive.items[0], public="2025-06-02T08:30:00+05:30",
                                           collected="2025-06-02T08:31:00+05:30")))
        self.assertEqual(drive.calls, [])
        for row in drive.items * 2:
            body, trace = reader.read(row)
            self.assertEqual(body, drive.body)
            self.assertFalse(trace["publishable"] or trace["forecast_credit"])
        self.assertEqual(drive.calls.count("Capture.zip"), 1)
        self.assertEqual(drive.calls.count("Receipt.json"), 1)

    def check_independent(self, drive):
        written = {}
        browser = Mock(side_effect=AssertionError("unexpected new request"))
        store = SimpleNamespace(files={}, previous=lambda:([],None), recorded=lambda x:False,
                                recovered=Originals(drive), put=written.__setitem__)
        with patch.object(fa, "evidence", return_value=b"normal validation") as validate, \
                patch.object(fa, "finish_text", return_value={"remaining":0}):
            res = fa.process(drive.items, {}, DAY, store, browser, monotonic()+300)
        browser.assert_not_called()
        validate.assert_called_once()
        self.assertEqual(res["counts"]["supplement_conflict"], 1)
        self.assertEqual(list(res["missing_by_key"]), [fa.request_key(drive.items[0])])
        self.assertIn(fa.request_key(drive.items[1])+".zip",written)
        self.assertFalse(res["collection_complete"] or res["transport_complete"] or res["assessment_complete"])

    def test_conflict_kept_without_retry_while_unrelated_item_passes(self):
        self.check_independent(Fixture(bad_time=True))

    def test_alias_and_alternate_id_never_supply_a_body(self):
        drive = Fixture(prior=True, alias=True)
        self.check_independent(drive)
        reader = Originals(drive)
        with self.assertRaises(fa.SupplementConflict):
            reader.read(dict(drive.items[0], news="other-id"))
        self.assertIn("a"*64, reader.by_key)

    def test_partial_receipt_individual_original_only(self):
        drive = Fixture(prior=True, partial=True)
        reader = Originals(drive)
        body, trace = reader.read(drive.items[0])
        self.assertEqual(body,drive.body)
        self.assertEqual(trace["source_status"],"PARTIAL")
        self.assertFalse(trace["publishable"])
        self.assertIsNone(reader.read(drive.items[1]))
        self.assertNotIn(fa.request_key(drive.items[1]), reader.by_key)

    def test_no_receipt_or_changed_zip_or_plan(self):
        for change in ("absent","zip","plan","duplicate"):
            drive = Fixture()
            if change == "absent":
                del drive.files["folder"]["Receipt.json"]
            elif change == "zip":
                drive.data[drive.batch] += b"tamper"
            elif change == "plan":
                drive.files["folder"]["Plan.json"]["modifiedTime"]=at(21)
            else:
                drive.data[drive.batch] = b"invalid"
            reader = Originals(drive)
            self.assertIsNone(reader.read(dict(drive.items[0],news="other",url="unrelated")))
            if change == "plan":
                self.assertNotIn("Capture.zip",drive.calls)
            else:
                with self.assertRaises(fa.SupplementConflict):
                    reader.read(drive.items[0])

    def test_denied_request_path_traversal_size_and_expiry(self):
        for prior in (True,False):
            for opts in (dict(status=403),dict(bad_path=True),dict(wrong_size=True),dict(expired=True)):
                drive = Fixture(prior=prior, **opts)
                with self.subTest(prior=prior,opts=opts), self.assertRaises(fa.SupplementConflict):
                    Originals(drive).read(drive.items[0])

    def test_relisting_requires_matching_subject_context_and_time(self):
        drive = Fixture()
        row = drive.items[0]
        new = dict(row, page_hash="e"*64, collected=at(18))
        self.assertEqual(Originals(drive).read(new)[0],drive.body)
        for patch_row in (dict(subject="altered"),dict(question="different"),dict(public=at(0)),
                          dict(collected=at(2)),dict(url="https://example.invalid/other.pdf")):
            with self.assertRaises(fa.SupplementConflict):
                Originals(drive).read(dict(new,**patch_row))

    def test_drive_denial_stops_worker(self):
        drive = Fixture()
        drive.download_bytes = Mock(side_effect=PermissionError("denied"))
        store = SimpleNamespace(files={}, previous=lambda:([],None), recorded=lambda x:False,
                                recovered=Originals(drive), put=Mock())
        browser = Mock()
        with patch.object(fa, "finish_text", return_value={"remaining":0}):
            res = fa.process(drive.items, {}, DAY, store, browser, monotonic()+300)
        self.assertEqual(res["stopped"],"PermissionError")
        browser.assert_not_called()
        drive.download_bytes.assert_called_once()

    def test_budget_rejects_denial_and_non_prefix_attempts(self):
        for kind in ("denial", "suffix", "digest"):
            drive = Fixture(prior=True,partial=True)
            receipt = json.loads(drive.data["Receipt.json"])
            if kind == "denial":
                receipt["stop"] = [dict(at=at(14),status=403)]
            elif kind == "suffix":
                receipt["attempted"] = {drive.items[1]["url"]:next(iter(receipt["attempted"].values()))}
            else:
                receipt["request_sha256"] = "e"*64
            drive.add("Receipt.json",fa.pack(receipt),17)
            reader = Originals(drive)
            for row in drive.items:
                with self.assertRaises(fa.SupplementConflict):
                    reader.read(row)
            self.assertNotIn(drive.batch,drive.calls)

    def test_last_attempt_can_finish_across_verified_budget_in_utc(self):
        for start, end, allowed in (("27","34",True), ("31","35",False), ("27","55",False)):
            drive = Fixture(prior=True,partial=True)
            receipt = json.loads(drive.data["Receipt.json"])
            record = next(iter(receipt["attempted"].values()))
            prefix = DAY+"T07:58:"
            record.update(start=prefix+start+"+05:30", retrieved=prefix+end+"+05:30",
                          observed_http=[[200,prefix+"32+05:30"]])
            buffer = BytesIO()
            with ZipFile(buffer, "w", ZIP_STORED) as pack:
                pack.writestr(record["file"],drive.body)
                pack.writestr("items.json",fa.pack(receipt["attempted"]))
            proof = drive.add(drive.batch,buffer.getvalue(),58)
            file = drive.files["folder"][drive.batch]
            file["createdTime"] = file["modifiedTime"] = DAY+"T02:29:02+00:00"
            proof["verified_at"] = DAY+"T02:29:03+00:00"
            receipt["verified"][drive.batch] = proof
            receipt["stop"] = [dict(at=at(59),reason="Budget")]
            receipt["finished"] = DAY+"T07:59:04+05:30"
            drive.add("Receipt.json",fa.pack(receipt),58)
            doc = drive.files["folder"]["Receipt.json"]
            doc["createdTime"] = doc["modifiedTime"] = DAY+"T02:29:05+00:00"
            reader = Originals(drive)
            if allowed:
                self.assertEqual(reader.read(drive.items[0])[0],drive.body)
                self.assertIsNone(reader.read(drive.items[1]))
            else:
                with self.assertRaises(fa.SupplementConflict):
                    reader.read(drive.items[0])

    def test_tampered_page_and_alias_reject_with_no_zip_read(self):
        drive = Fixture()
        drive.data[DAY+"_ann_page_001.json"] += b" "
        reader = Originals(drive)
        with self.assertRaises(fa.SupplementConflict):
            reader.read(drive.items[0])
        self.assertNotIn(drive.batch,drive.calls)
        self.assertEqual(reader.read(drive.items[1])[0],drive.body)

    def test_unrelated_older_format_is_not_interpreted(self):
        drive = Fixture()
        drive.links["root"][0]["name"] = "TITAN_R130_20250102_PRIVATE_CASE_CHECK"
        self.assertIsNone(Originals(drive).read(drive.items[0]))
        self.assertEqual(drive.calls,[])
