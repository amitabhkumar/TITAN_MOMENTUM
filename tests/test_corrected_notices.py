"""Synthetic, in-memory Drive receipts only. No credentials or exchange requests."""
from datetime import datetime
from hashlib import sha256
from io import BytesIO
import json
import unittest
from unittest.mock import Mock
from zipfile import ZipFile, ZIP_DEFLATED

from titan.pipeline import corrected_notices as notices


DAY = "2025-09-04"
ATTACHMENT = "https://www.bseindia.com/xml-data/corpfiling/AttachLive/sample.pdf"
URL = (notices.API + "?pageno=1&strCat=-1&strPrevDate=20250904&strScrip=&strSearch=P"
       "&strToDate=20250904&strType=C&subcategory=-1")
EXECUTION = "titan-r100-recover-123abcd-abcde"
FOLDER = "TITAN_R100_20250904_ISOLATED_ANNOUNCEMENTS"
FLAGS = dict(production=False, publishable=False, forecast_credit=False, trade_clearance=False,
             assessment_complete=False, attachments_requested=False, historical_substitution=False)


def clock(minute):
    return DAY + f"T16:{minute:02d}:00+05:30"


def encode(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def proof(body):
    return dict(bytes=len(body), sha256=sha256(body).hexdigest())


class Drive:
    root_folder_id = "root"

    def __init__(self):
        self.meta, self.raw = {}, {}
        self.service = Mock()
        self.service.files().get.side_effect = lambda fileId, fields: Mock(execute=lambda: self.meta[fileId])
        self.download_bytes = Mock(side_effect=self.raw.__getitem__)

    def put(self, folder, name, body, minute):
        fid = "file" + str(len(self.meta))
        self.raw[fid] = body
        self.meta[fid] = dict(name=name, id=fid, parents=[folder], trashed=False, size=str(len(body)),
                              createdTime=clock(minute), modifiedTime=clock(minute),
                              sha256Checksum=proof(body)["sha256"])
        return dict(id=fid, verified_at=clock(minute+1), **proof(body))

    def list_files(self, folder):
        return [x for x in self.meta.values() if x["parents"] == [folder]]

    def list_folders(self, folder):
        return [dict(name="processed", id="p"), dict(name=FOLDER, id="f")] if folder == "root" else []

    def pointer(self, minute, **extra):
        body = encode(dict(self.pin, recorded=clock(minute-1), **extra))
        return self.put("p", notices.PREFIX + proof(body)["sha256"] + ".json", body, minute)


def capture(*, partial=False, url=URL, link=ATTACHMENT, publication=clock(2), change=False,
            original=DAY, altered=False, spoof=False, missing_event=False, dom_url=notices.UI,
            **options):
    drive = Drive()
    files = {}

    def blob(name, obj):
        files[name] = body = encode(obj)
        return dict(file=name, **proof(body))

    plan = dict(execution=EXECUTION, start=clock(0), day=DAY, source=notices.UI, collector_sha256="a"*64,
                max_passes=1, retries=0, visible=True, **FLAGS)
    verified = {"Plan.json": drive.put("f", "Plan.json", encode(plan), 1)}
    row = dict(NEWSID="A1", SCRIP_CD=123456, NEWS_DT=original, DissemDT=publication[:19],
               ATTACHMENTNAME="sample.pdf", NEWSSUB="Notice", CATEGORYNAME="Corporate",
               MORE="Description", SLONGNAME="Fictional Issuer")
    requests, responses = [], []
    for i, suffix in enumerate([""] if partial else ["", "_recheck"]):
        stem = DAY + "_ann_page_001" + suffix
        dom = blob(stem + "_after_dom.json", dict(url=dom_url, links=[dict(url=link)]))
        notice = dict(row, MORE="Revised") if change and i else row
        meta = blob(stem + ".json", dict(Table=[notice], Table1=[dict(ROWCNT=1)]))
        requests.append(dict(url=url, page_number=1, backward=False, official_rows=1, http_status=200,
                             retrieved_at=clock(5+2*i), after_dom=dom, **meta))
        responses.append(dict(phase="traversal", page_number=1, url=url,
                              response_observed_at=clock(4+2*i), http_status=200))
    stats = dict(requests=requests, status="FAILED" if partial else notices.GOOD, unique_ids=True,
                 expected_rows=1, captured_unique_rows=1, record_dates_match=True)
    exports = [] if partial else [dict(rows=1, source_url=url, files=[blob("announcements.json", [row])])]
    state = dict(dataset="announcements", source_url=notices.UI, requested_report_date=DAY,
                 requested_from_date=DAY, started_at=clock(3), finished_at=clock(8), access_errors=[],
                 daily_reconciliation=[dict(date=DAY, **stats)], page_http_status=200, bootstrap=[],
                 responses=responses, exports=exports, **stats, **FLAGS)
    blob("manifest.json", state)
    files["observations.jsonl"] = b"".join(encode(v) + b"\n" for v in responses[int(missing_event):])
    index = {name: proof(body) for name, body in files.items()}
    if altered:
        files["manifest.json"] += b" "
    out = BytesIO()
    with ZipFile(out, "w", compression=ZIP_DEFLATED) as zipfile:
        for name, data in files.items():
            zipfile.writestr(name, data)
        zipfile.writestr("index.json", encode(index))
    verified["Capture.zip"] = drive.put("f", "Capture.zip", out.getvalue(), 9)
    ids = [["a1", "123456", "sample.pdf", publication]]
    details = dict(browser_timeout=False, child_exit=0, access_errors=[], collector_status=stats["status"],
                   requests_observed=len(requests), rows=1, observed_identities=1, issues={},
                   rowcount_series=[1, 1], identities_sha256=proof(encode(ids))["sha256"])
    receipt = dict(**plan, status="INCOMPLETE" if partial and not spoof else notices.GOOD,
                   finished=clock(11), verified=verified, frozen_scan_unchanged=True,
                   verification=details, evidence_index_sha256=proof(encode(index))["sha256"])
    item = drive.put("f", "Receipt.json", encode(receipt), 12)
    drive.pin = dict(version=notices.VERSION, day=DAY, execution=EXECUTION, collector_sha256="a"*64,
                     folder_id="f", receipt_id=item["id"], receipt_sha256=item["sha256"],
                     supersedes=None, **notices.FLAGS)
    drive.head = drive.pointer(14, **options)
    return drive


class TestCorrectedNotices(unittest.TestCase):
    def read(self, client, live=(), cutoff=clock(20), day=DAY):
        return notices.load(client, datetime.fromisoformat(cutoff), day, live)

    def held(self, client, **args):
        result = self.read(client, **args)
        self.assertEqual(result["status"], "HELD", result)
        self.assertEqual(result["records"], [])
        self.assertFalse(result["coverage_complete"])

    def test_receipts_bind_live_comparison_without_release(self):
        client = capture()
        result = self.read(client)
        self.assertEqual(result["status"], "VERIFIED_OBSERVATIONS", result)
        self.assertEqual(result["counts"]["observed"], 1)
        self.assertEqual(result["counts"]["pages"], 2)
        row, = result["records"]
        self.assertEqual(row["news_dt"], clock(2))
        self.assertEqual(row["attachment_url"], ATTACHMENT)
        self.assertFalse(row["attachment_verified"])
        for k in ("coverage_complete", "forecast_credit", "trade_clearance", "publishable",
                  "assessment_complete", "updates_original"):
            self.assertIs(result[k], False)
        json.dumps(result)
        live = dict(row, news_id="A1", news_dt=clock(2)[:19])
        self.assertEqual(self.read(client, [live])["counts"]["matched_live"], 1)
        for records in ([live, live], [dict(live, subject="Amended")], [dict(live, scrip_code="999999")]):
            conflict = self.read(client, records)
            self.assertEqual(conflict["records"], [])
            self.assertEqual(conflict["gaps"], [dict(reason="LIVE_CONFLICT", news_id="a1")])

    def test_partial_observations_never_imply_coverage(self):
        result = self.read(capture(partial=True))
        self.assertEqual(result["status"], "PARTIAL_OBSERVATIONS", result)
        self.assertEqual(result["counts"]["carried"], 1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["gaps"][0]["reason"], "INCOMPLETE_CAPTURE")
        self.held(capture(partial=True, spoof=True))
        result = self.read(capture(partial=True, link=""))
        self.assertEqual(result["records"], [])
        self.assertEqual(result["counts"]["unverified_links"], 1)
        self.assertEqual(result["gaps"][1], dict(reason="UNVERIFIED_LINK", news_id="a1"))

    def test_canonical_exchange_redirect_only(self):
        self.assertEqual(self.read(capture(dom_url=notices.UI.removesuffix(".html")))["status"],
                         "VERIFIED_OBSERVATIONS")
        self.held(capture(dom_url=notices.UI + ".other"))

    def test_no_backdating_and_explicit_previous_session(self):
        client = capture()
        self.assertIsNone(self.read(client, cutoff=clock(13)))
        client.download_bytes.assert_not_called()
        self.assertEqual(self.read(client, cutoff="2025-09-05T07:20:00+05:30")["counts"]["carried"], 1)
        self.held(client, cutoff="2025-09-08T07:20:00+05:30")
        self.held(client, cutoff=clock(20)[:19])
        self.held(capture(publication=clock(8)))
        self.held(capture(original="2025-09-03"))

    def test_no_wrong_scope_origin_date_identity_or_substituted_member(self):
        for edit in [dict(url=URL.replace("bseindia.com", "example.org")),
                     dict(url=URL.replace("20250904", "20250905")),
                     dict(link=ATTACHMENT + "?x=wrong"), dict(publishable=True),
                     dict(receipt_id="other"), dict(collector_sha256="b"*64), dict(change=True),
                     dict(altered=True), dict(supersedes="f"*64), dict(missing_event=True),
                     dict(dom_url="https://example.org")]:
            with self.subTest(edit=edit):
                self.held(capture(**edit))

    def test_download_limits_and_original_bytes(self):
        for key in ("Plan.json", "Receipt.json", "Capture.zip"):
            client = capture()
            entry, = [v for v in client.list_files("f") if v["name"] == key]
            entry["size"] = str(notices.LIMITS[key]+1)
            self.held(client)
            self.assertNotIn((entry["id"],), [v.args for v in client.download_bytes.call_args_list])
            entry["size"] = str(len(client.raw[entry["id"]]))
            client.raw[entry["id"]] = b"x" * int(entry["size"])
            self.held(client)

    def test_revision_chain_as_of_and_forks(self):
        client = capture()
        newer = client.pointer(16, supersedes=client.head["sha256"])
        self.assertEqual(self.read(client)["sources"]["pointer_id"], newer["id"])
        self.assertEqual(self.read(client, cutoff=clock(15))["sources"]["pointer_id"], client.head["id"])
        client.pointer(18, supersedes=client.head["sha256"])
        self.held(client)
        client = capture()
        client.pointer(16, supersedes=client.head["sha256"], receipt_id="replacement")
        self.held(client)

    def test_positions_reject_equal_count_permutation(self):
        rows = [dict(NEWSID=str(i)) for i in range(52)]
        pages = [(1, 51, rows[1:51]), (2, 52, rows[50:]), (1, 52, rows[:50])]
        notices.check_positions(rows, pages)
        pages[-1] = (1, 52, rows[49::-1])
        with self.assertRaises(notices.Hold):
            notices.check_positions(rows, pages)
