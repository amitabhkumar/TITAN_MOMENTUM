"""Synthetic partial-capture chain through the real receipt reader and digest handoff."""
from datetime import datetime
from io import BytesIO
import json
from unittest import TestCase
from unittest.mock import Mock
from zipfile import ZipFile

from titan.pipeline import corrected_notices as n, notice_handoff as handoff


DAY = "2025-09-04"
URL = (n.API + "?pageno=1&strCat=-1&strPrevDate=20250904&strScrip=&strSearch=P"
       "&strToDate=20250904&strType=C&subcategory=-1")


def at(i):
    return DAY + f"T17:{i:02d}:00+05:30"


def body(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def proof(raw):
    return dict(sha256=n.digest(raw), bytes=len(raw))


class Memory:
    root_folder_id = "root"

    def __init__(self):
        self.meta, self.bytes, self.head = {}, {}, None
        self.folders = [dict(id="p", name="processed")]
        self.service = Mock()
        self.service.files().get.side_effect = lambda fileId, fields: Mock(execute=lambda: self.meta[fileId])

    def list_folders(self, key):
        return self.folders if key == self.root_folder_id else []

    def list_files(self, key):
        return [x for x in self.meta.values() if x["parents"] == [key]]

    def download_bytes(self, key):
        return self.bytes[key]

    def put(self, folder, name, raw, minute):
        key = f"item{len(self.meta)}"
        self.bytes[key] = raw
        self.meta[key] = dict(id=key, parents=[folder], name=name, trashed=False, size=str(len(raw)),
                              createdTime=at(minute), modifiedTime=at(minute), sha256Checksum=n.digest(raw))
        return dict(id=key, verified_at=at(minute+1), **proof(raw))

    def pointer(self, pin, minute):
        raw = body(dict(pin, supersedes=self.head, recorded=at(minute-1)))
        self.head = n.digest(raw)
        self.put("p", n.PREFIX + self.head + ".json", raw, minute)

    def capture(self, keys, *, version=None, altered=None, reader=None, missing_link=False,
                omit_reader=False, timeout=False, denied=False):
        i = len(self.folders)-1
        t = 14*i
        folder = f"folder{i}"
        self.folders.append(dict(id=folder, name=f"TITAN_R{200+i}_20250904_ISOLATED_ANNOUNCEMENTS"))
        execution = f"titan-r{200+i}-recover-aaabbbb-aaa"
        version = version or (n.COMPLEMENT if i else n.VERSION)
        plan = dict(execution=execution, start=at(t), day=DAY, source=n.UI, collector_sha256="b"*64,
                    visible=True, retries=0, max_passes=1, **dict.fromkeys(n.INACTIVE, False))
        if version == n.COMPLEMENT and not omit_reader:
            plan["reader_sha256"] = "a"*64
        outputs = {"Plan.json": self.put(folder, "Plan.json", body(plan), t+1)}
        files = {}

        def add(name, obj):
            files[name] = b = body(obj)
            return dict(file=name, **proof(b))

        rows = [dict(NEWSID=x, SCRIP_CD=123456, NEWS_DT=DAY, DissemDT=at(0),
                     NEWSSUB="Sample " + x, CATEGORYNAME="Information", MORE="Illustration",
                     SLONGNAME="Fictional", ATTACHMENTNAME=x+".pdf") for x in keys]
        if altered:
            rows[0].update(altered)
        links = [dict(url="https://www.bseindia.com/xml-data/corpfiling/AttachLive/"+x+".pdf") for x in keys]
        stem = DAY + "_ann_page_001"
        dom = add(stem + "_after_dom.json", dict(url=n.UI, links=[] if missing_link else links))
        data = add(stem + ".json", dict(Table=rows, Table1=[dict(ROWCNT=len(keys))]))
        req = dict(url=URL, page_number=1, backward=False, official_rows=len(keys), http_status=200,
                   retrieved_at=at(t+5), after_dom=dom, **data)
        resp = dict(phase="traversal", page_number=1, url=URL,
                    response_observed_at=at(t+4), http_status=200)
        add("manifest.json", dict(dataset="announcements", source_url=n.UI, requested_report_date=DAY,
            requested_from_date=DAY, started_at=at(t+3), finished_at=at(t+6), access_errors=[],
            daily_reconciliation=[dict(date=DAY, requests=[req])], page_http_status=200, bootstrap=[],
            responses=[resp], status="FAILED", **dict.fromkeys(n.INACTIVE, False)))
        files["observations.jsonl"] = body(resp) + b"\n"
        index = {k: proof(v) for k, v in files.items()}
        buf = BytesIO()
        with ZipFile(buf, "w") as archive:
            for name, content in files.items():
                archive.writestr(name, content)
            archive.writestr("index.json", body(index))
        outputs["Capture.zip"] = self.put(folder, "Capture.zip", buf.getvalue(), t+7)
        status = dict(browser_timeout=timeout, child_exit=0, access_errors=["denied"] if denied else [],
                      collector_status="FAILED", requests_observed=1)
        receipt = dict(plan, status="INCOMPLETE", finished=at(t+9), verified=outputs,
                       frozen_scan_unchanged=True, verification=status, evidence_index_sha256=n.identity(index))
        if version == n.COMPLEMENT:
            check = dict(status="PARTIAL_OBSERVATIONS", observations=len(keys), pages=1,
                         capture_end=at(t+6), unresolved_links=0, coverage_complete=False, publishable=False)
            check.update(reader or {})
            receipt["reader_verification"] = check
        item = self.put(folder, "Receipt.json", body(receipt), t+10)
        pin = dict(version=version, day=DAY, execution=execution, collector_sha256=plan["collector_sha256"],
                   folder_id=folder, receipt_id=item["id"], receipt_sha256=item["sha256"], **n.FLAGS)
        self.pointer(pin, t+12)
        return pin


class ComplementTests(TestCase):
    def load(self, db, live=(), minute=59):
        return n.load(db, datetime.fromisoformat(at(minute)), DAY, live)

    def held(self, db):
        value = self.load(db)
        self.assertEqual((value["status"], value["records"]), ("HELD", []))
        self.assertTrue(all(value[k] is False for k in n.GUARDS if k != "scope"))

    def test_disjoint_and_overlap_preserve_evidence_and_pending_only(self):
        db = Memory()
        db.capture("abc")
        first = db.head
        db.capture("cd")
        second = db.head
        db.capture("e")
        value = self.load(db)
        self.assertEqual(value["status"], "PARTIAL_OBSERVATIONS")
        self.assertEqual(value["counts"]["observed"], 5)
        self.assertEqual(value["counts"]["reported_totals"], [3, 2, 1])
        rows = {x["news_id"]: x for x in value["records"]}
        self.assertEqual(rows["a"]["capture_pointers"], [first])
        self.assertEqual(rows["c"]["capture_pointers"], [first, second])
        self.assertEqual(rows["c"]["first_observed_in_chain"], at(5))
        self.assertEqual(rows["c"]["observed_at"], at(19))
        self.assertEqual(rows["c"]["first_page_sha256"], rows["a"]["page_sha256"])
        sources = value["sources"]["verified_sources"]
        self.assertEqual([x["combined"] for x in sources], [3, 4, 5])
        self.assertEqual([x["overlap"] for x in sources], [0, 1, 0])
        self.assertEqual([x["added"] for x in sources], [3, 1, 1])
        payload = dict(incoming_evidence=dict(bse_announcements=dict(rows=[], total_unique=0)), triage_summary={})
        handoff.bind(payload, value)
        self.assertEqual(payload["incoming_evidence"]["bse_announcements"]["total_unique"], 0)
        self.assertEqual(payload["triage_summary"]["corrected_notice_review"]["pending_count"], 5)
        self.assertTrue(all(value[k] is False for k in n.GUARDS if k != "scope"))
        self.assertIsNone(self.load(db, minute=10))
        self.assertEqual(self.load(db, minute=13)["counts"]["observed"], 3)
        self.assertEqual(self.load(db, minute=28)["counts"]["observed"], 4)
        self.assertFalse(handoff.needs_review(self.load(db, list(rows.values()))))
        result = self.load(db, [dict(rows["a"], subject="Change")])
        self.assertEqual(result["counts"]["conflicts"], 1)
        self.assertTrue(handoff.needs_review(result))

    def test_no_regression_on_fork_or_implicit_merge(self):
        db = Memory()
        db.capture("ab")
        db.capture("c", version=n.EXTENSION)
        self.held(db)
        db = Memory()
        db.capture("ab", version=n.COMPLEMENT)
        self.held(db)
        db = Memory()
        db.capture("ab")
        pin = db.capture("c")
        db.pointer(dict(pin, version=n.VERSION), 28)
        self.assertEqual(self.load(db)["counts"]["observed"], 3)
        db.pointer(pin, 30)
        self.held(db)

    def test_no_duplicate_or_material_change(self):
        for keys, altered in [("ab", None), ("b", None), ("bc", dict(MORE="Changed")),
                              ("bc", dict(SCRIP_CD=111111)), ("bc", dict(OTHER="Changed"))]:
            with self.subTest(keys=keys, altered=altered):
                db = Memory()
                db.capture("ab")
                db.capture(keys, altered=altered)
                self.held(db)

    def test_original_and_fresh_receipts_are_both_required(self):
        for folder in ("folder0", "folder1"):
            for member in ("Plan.json", "Receipt.json", "Capture.zip"):
                db = Memory()
                db.capture("a")
                db.capture("b")
                entry, = [x for x in db.list_files(folder) if x["name"] == member]
                db.bytes[entry["id"]] += b" "
                self.held(db)

    def test_reject_attestation_drift_and_unverified_links(self):
        for bad in (dict(observations=9), dict(unresolved_links=1), dict(pages=True),
                    dict(capture_end=at(1)), dict(coverage_complete=True), dict(publishable=True)):
            db = Memory()
            db.capture("a")
            db.capture("b", reader=bad)
            self.held(db)
        for issue in (dict(timeout=True), dict(missing_link=True), dict(denied=True)):
            for position in (0, 1):
                db = Memory()
                db.capture("a", **(issue if position == 0 else {}))
                db.capture("b", **(issue if position == 1 else {}))
                self.held(db)
        db = Memory()
        db.capture("a")
        db.capture("b", omit_reader=True)
        self.held(db)
