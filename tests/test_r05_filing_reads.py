"""Offline synthetic originals and in-memory storage. No access to external services."""
from datetime import datetime
from hashlib import md5
from time import monotonic
from unittest import TestCase
from unittest.mock import patch

from titan.ingest import filing_archive as archive
from titan.pipeline import filing_subset as subset
from titan.pipeline.review_contract import digest

DAY = "2024-12-23"
PUB = DAY+"T16:00:00"
OBS = DAY+"T19:00:00+05:30"
CAP = DAY+"T19:02:00+05:30"
SNAP = DAY+"T19:06:00+05:30"


def _pdf(n):
    """Minimal single-page synthetic exchange-style letter readable by the actual extractor."""
    lines = [
        "Synthetic example for offline testing only. Scrip 123456, notice " + str(n),
        "On 23 December 2024 we hereby inform the exchange that the",
        "joint venture of the company has commenced commercial production",
        "on 22 December 2024. The installed capacity of 100 tonnes per annum",
        "belongs to this joint venture. Revenue and utilisation figures await a separate release.",
    ]
    body = ("BT /F1 10 Tf 40 700 Td 12 TL " +
            " ".join("("+line+") Tj T*" for line in lines)+" ET").encode()
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Count 1 /Kids [3 0 R] >>",
        b"<< /Type /Page /Parent 2 0 R /Resources << /Font << /F1 4 0 R >> >> "
        b"/MediaBox [0 0 600 800] /Contents 5 0 R >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        b"<< /Length %d >>\nstream\n" % len(body)+body+b"\nendstream"
    ]
    buf = b"%PDF-1.4\n"
    offsets = []
    for i, obj in enumerate(objects, 1):
        offsets.append(len(buf))
        buf += b"%d 0 obj\n" % i + obj + b"\nendobj\n"
    xref = len(buf)
    buf += b"xref\n0 6\n0000000000 65535 f \n"
    buf += b"".join(b"%010d 00000 n \n" % off for off in offsets)
    return buf + b"trailer\n<< /Size 6 /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % xref


class Store:
    root_folder_id = "top"

    def __init__(self):
        self.files, self.objects, self.reads = {}, {}, []

    def previous(self):
        return [], DAY

    def recorded(self, row):
        return False

    def put(self, name, raw):
        assert name not in self.files
        self.files[name] = dict(id=name, name=name, size=str(len(raw)), createdTime=CAP,
                                modifiedTime=CAP, version="1", description=archive.description(raw, name),
                                sha256Checksum=archive.checksum(raw),
                                md5Checksum=md5(raw, usedforsecurity=False).hexdigest())
        self.objects[name] = raw
        assert self.read(name) == raw

    def read(self, name):
        return self.objects[name]

    def list_folders(self, parent):
        return [{"name": {"top": "filing_evidence", "a": "bse_v1"}[parent], "id": "a"}]

    def list_files(self, parent):
        return list(self.files.values())

    def download_bytes(self, name):
        self.reads.append(name)
        return self.read(name)


def fixture(n):
    qs, rows, register, notices = [], [], [], []
    for i in range(n):
        name = str(i)+".pdf"
        subject = "Synthetic Company - 123456 - Commencement of commercial production in joint venture"
        q = dict(source=subset.BSE, source_record_id=str(i), public_time=PUB, decision_id="D"+str(i),
                 security=dict(issuer_name="Synthetic Company", ticker="123456", isin="INE000A00000", exchange="BSE"),
                 event_summary=subject, event_id="E"+str(i), pending_id="P"+str(i), attachment=name,
                 why_it_matters="Distinguish capacity from revenue.", next_checkpoint="Check operating results.",
                 research_priority="Priority", exact_unanswered_question="Has commercial output started?")
        row = dict(news_id=str(i), scrip_code="123456", attachment=name, subject=subject, news_dt=PUB,
                   exchange_summary=subject, isin="INE000A00000")
        qs.append(q)
        rows.append(row)
        register.append(dict(news_id=str(i), file_name=name, evidence=dict(row_sha256=digest(row))))
        notices.append(dict(news=str(i), code="123456", attachment=name, subject=subject,
                            public=PUB+"+05:30", collected=OBS, state="Listed", tier=0, question="Check output.",
                            url="https://www.bseindia.com/xml-data/corpfiling/AttachLive/"+name))
    doc = dict(run_metadata=dict(run_id="run", mode="EVENING_DISCOVERY", session_date=DAY),
               triage_summary=dict(pending_items=qs), incoming_evidence=dict(bse_announcements=dict(rows=rows)))
    packet = dict(slot=dict(run="run", observed=OBS, cutoff=DAY+"T22:00:00+05:30"), gaps=[],
                  observations=dict(rows=register, status="VERIFIED_EXPORT"), queue=dict(active=qs))
    return packet, doc, notices


def simulate(n, *, deny=None, deferred=False):
    pkt, doc, notices = fixture(n)
    store = Store()
    calls, outcomes = [], {}

    def collect(url):
        assert url not in calls
        calls.append(url)
        if len(calls) == deny:
            raise PermissionError("Fixture denial")
        return _pdf(len(calls))

    with patch.object(archive, "stamp", return_value=CAP), patch.object(
            archive, "DEFER_TEXT_BYTES", 1 if deferred else 2048**2):
        status = archive.process(notices, {}, DAY, store, collect, monotonic()+120,
                                 withheld="b"*64, outcomes=outcomes)
    return pkt, doc, store, calls, status, outcomes


def inspect(pkt, doc, store, when=SNAP):
    subset.enrich(pkt, doc, store, clock=lambda:datetime.fromisoformat(when))
    subset.validate(pkt)
    return pkt["filing_subset"]


class ReaderCheck(TestCase):
    def test_all_batches_have_bound_pages_and_no_credit(self):
        pkt, doc, store, calls, status, outcomes = simulate(78)
        sub = inspect(pkt, doc, store)
        self.assertEqual((len(calls), len(set(calls)), len(store.reads)), (78, 78, 78))
        self.assertEqual(sub["counts"], {"Assessed": 78})
        self.assertEqual([x["bodies"] for x in sub["read_window"]["batches"]], [12]*6+[6])
        self.assertEqual(sub["read_window"]["deferred"], [])
        self.assertEqual(pkt["slot"]["observed"], OBS)
        self.assertEqual(sub["read_window"]["snapshot"], SNAP)
        self.assertEqual(len(outcomes), 78)
        self.assertTrue(all(r["attempted"] and r["result"] == "ARCHIVED" for r in outcomes.values()))
        self.assertTrue(all(r["result"]["facts"][0]["page"] == 1 for r in sub["completed"]))
        self.assertFalse(status["publishable"] or sub["forecast_credit"] or sub["decisions_issued"])

    def test_denial_has_no_retries_and_does_not_erase_prior_verified_results(self):
        pkt, doc, store, calls, status, outcomes = simulate(5, deny=3)
        self.assertEqual(status["download_invocations"], 3)
        self.assertEqual(len(calls), 3)
        self.assertEqual(sum(not x["attempted"] for x in outcomes.values()), 2)
        self.assertEqual(inspect(pkt, doc, store)["counts"], {"Assessed": 2, "Pending": 3})

    def test_bad_readback_is_quarantined_individually(self):
        pkt, doc, store, *_ = simulate(4)
        store.objects[next(k for k in store.files if k.endswith(".zip"))] += b"!"
        self.assertEqual(inspect(pkt, doc, store)["counts"], {"Assessed": 3, "Pending": 1})

    def test_snapshot_and_decision_clocks_are_separate(self):
        pkt, doc, store, *_ = simulate(1)
        self.assertEqual(inspect(pkt, doc, store, OBS)["counts"], {"Pending": 1})
        self.assertEqual(inspect(pkt, doc, store)["counts"], {"Assessed": 1})
        with self.assertRaises(ValueError):
            subset.check_time(pkt, datetime.fromisoformat(CAP))
        self.assertEqual(inspect(pkt, doc, store, DAY+"T22:01:00+05:30")["scope"], "UNAVAILABLE")

    def test_deferred_document_requires_matching_checksum_and_text(self):
        pkt, doc, store, *_ = simulate(1, deferred=True)
        self.assertEqual(inspect(pkt, doc, store)["counts"], {"Assessed": 1})
        store.files.pop(next(k for k in store.files if k.endswith(".text.json")))
        self.assertEqual(inspect(pkt, doc, store)["counts"], {"Pending": 1})

    def test_budget_stop_makes_every_deferred_item_visible(self):
        pkt, doc, store, *_ = simulate(5)
        with patch.object(subset, "monotonic", side_effect=[0, 1, 2, 300, 301, 302]):
            sub = inspect(pkt, doc, store)
        self.assertEqual(sub["counts"], {"Assessed": 2, "Pending": 3})
        self.assertEqual(sub["read_window"]["deferred"], ["D2", "D3", "D4"])

    def test_denied_archive_read_stops_remaining_access(self):
        pkt, doc, store, *_ = simulate(4)
        with patch.object(store, "download_bytes", side_effect=PermissionError) as fetch:
            sub = inspect(pkt, doc, store)
        self.assertEqual(fetch.call_count, 1)
        self.assertTrue(sub["read_window"]["stopped"])
        self.assertEqual(sub["counts"], {"Pending": 4})

    def test_qualified_language_remains_pending_with_original_passage(self):
        base = _pdf
        with patch(__name__ + '._pdf', side_effect=lambda n: base(n).replace(
                b"figures await a separate release.", b"have not been disclosed.".ljust(33))):
            pkt, doc, store, *_ = simulate(1)
        sub = inspect(pkt, doc, store)
        self.assertEqual(sub['counts'], {'Pending': 1})
        self.assertEqual(sub['passages']['D0'][0]['page'], 1)
        self.assertIn("commercial production", sub['passages']['D0'][0]['passage'])
        self.assertFalse(sub['original_questions_closed'])

    def test_page_and_clock_tamper_rejected(self):
        pkt, doc, store, *_ = simulate(2)
        sub = inspect(pkt, doc, store)
        sub["verified_reads"]["D0"]["saved"] = SNAP
        sub.pop("content_sha256")
        sub["content_sha256"] = digest(sub)
        with self.assertRaises(ValueError):
            subset.validate(pkt)
