"""Only in-memory fixtures and temporary local files. No exchange traffic."""
from datetime import datetime, timedelta
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import tempfile
from unittest import TestCase

from reportlab.pdfgen.canvas import Canvas

from titan.ingest.filing_bodies import acquire, verified_body


NOW = datetime.fromisoformat("2026-12-18T18:10:00+05:30")
DELTA = timedelta(minutes=1)


def task(key, file=None, stamp=NOW):
    return key, dict(HEADLINE="Contract award", ATTACHMENTNAME=(file or key)+".pdf"), "BSE", stamp


def pdf():
    data = BytesIO()
    c = Canvas(data)
    c.drawString(20, 800, "Dated original, contract INR 4 crore.")
    c.save()
    return data.getvalue()


class AllowanceTest(TestCase):
    def test_new_bse_subjects_require_reading(self):
        from titan.ingest.filing_bodies import eligible
        for text in ("Letter of Acceptance from CPWD", "signs JDA", "U.S. FDA notice",
                     "USFDA inspection", "form 483", "Fire incident", "Reappointment",
                     "Appointment of statutory auditor", "Company secretary",
                     "Compliance officer", "Volume movement", "Right issue committee",
                     "Rights issue", "Change of company name", "Corrigendum",
                     "Repayment of commercial paper", "Redemption of CP"):
            with self.subTest(text=text):
                self.assertTrue(eligible({"HEADLINE":text}))

    def test_no_new_issuer_or_wrapper_trigger(self):
        from titan.ingest.filing_bodies import eligible
        self.assertFalse(eligible({"NEWSSUB":"JDA LTD - 123456 - General"}))
        self.assertFalse(eligible({"HEADLINE":"Closure of trading window"}))
        self.assertFalse(eligible({"HEADLINE":"Attached letter"}))
        self.assertFalse(eligible({"HEADLINE":"AJDAB"}))
        self.assertFalse(eligible({"HEADLINE":"Volume movement"}, "NSE"))

    def test_expanded_coverage_retains_limits(self):
        jobs = [(name, {"HEADLINE":"Letter of Acceptance", "ATTACHMENTNAME":name+".pdf"},
                 "BSE", stamp) for name,stamp in [("old",NOW-timedelta(days=1)),("a",NOW),
                 ("b",NOW),("later",NOW+2*DELTA)]]
        r = self.process(jobs,max_files=1)
        self.assertIn("sha256", r["a"])
        self.assertIn("cache", r["old"]["gap"])
        self.assertIn("budget", r["b"]["gap"])
        self.assertNotIn("later",r)
        self.assertEqual(len(self.calls),1)

    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.calls = []
        self.good = pdf()
        self.cache = self.root / NOW.date().isoformat()

    def process(self, jobs, *, seed=False, fetch=None, **opts):
        target = (self.cache if seed else self.root) / "filing_evidence"
        def received(url, limit):
            self.calls.append((url, limit))
            return fetch(url, limit) if fetch else self.good
        h = acquire(target, jobs, start=NOW-timedelta(days=2), cutoff=NOW+DELTA,
                    fetch=received, clock=opts.pop("clock", lambda: NOW),
                    cache_dirs=() if seed else (self.cache,), **opts)
        if seed:
            m = json.dumps({"session": self.cache.name, "bodies_sha256": h})
            (self.cache / "ingest_summary.json").write_text(json.dumps({"filing_evidence": json.loads(m)}))
            (target / "manifest.json").write_text(m)
            self.calls.clear()
        return json.loads((target / "bodies.json").read_bytes())

    def test_thirty_hits_still_allow_thirty_new_downloads(self):
        hits = [task(str(i)) for i in range(30)]
        self.process(hits, seed=True)
        result = self.process(hits + [task(str(i)) for i in range(30, 61)])
        self.assertEqual(sum(bool(r.get("reused")) for r in result.values()), 30)
        self.assertEqual(sum("sha256" in r for r in result.values()), 60)
        self.assertEqual(len(self.calls), 30)
        self.assertIn("gap", result["60"])

    def test_new_version_same_url_cannot_inherit_a_cached_body(self):
        self.process([task("a")], seed=True)
        result = self.process([task("a"), task("b", "a")], max_files=1)
        self.assertTrue(result["a"]["reused"])
        self.assertNotIn("reused", result["b"])
        self.assertEqual(len(self.calls), 1)

    def test_one_same_window_attempt_and_no_cross_time_copy(self):
        result = self.process([task("a"), task("b","a"), task("c","a",NOW-DELTA)])
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(result["a"], result["b"])
        self.assertIn("gap", result["c"])

    def test_unreadable_pdf_preserved_but_never_accepted_or_overcharged(self):
        bad = b"%PDF-1.4\n"
        result = self.process([task("a"),task("b"),task("c")],
                              fetch=lambda u,n: bad if u.endswith("a.pdf") else self.good,
                              max_bytes=len(self.good)+len(bad))
        self.assertEqual([n for _,n in self.calls], [len(self.good)+len(bad),len(self.good)])
        h = sha256(bad).hexdigest()
        self.assertEqual(result["a"]["unreviewed_sha256"], h)
        self.assertNotIn("sha256", result["a"])
        folder = self.root / "filing_evidence"
        self.assertEqual((folder/(h+".pdf")).read_bytes(),bad)
        self.assertIn("sha256", result["b"])
        self.assertIn("gap", result["c"])
        wrong = dict(result["b"], gap="held")
        with self.assertRaises(ValueError):
            verified_body(folder, wrong, NOW, wrong["url"], NOW)

    def test_interrupted_stream_is_charged_once(self):
        def broken(url, limit):
            raise TimeoutError
        self.process([task("a"),task("b","a"),task("c")], max_bytes=5000, fetch=broken)
        self.assertEqual(len(self.calls),1)

    def test_no_attempt_earlier_than_release_or_historical(self):
        result = self.process([task("a",stamp=NOW+DELTA),task("b",stamp=NOW-timedelta(days=1))])
        self.assertEqual(self.calls, [])
        self.assertTrue(all("gap" in r for r in result.values()))

    def test_late_extraction_fails_closed(self):
        ticks = iter([NOW,NOW,NOW+2*DELTA])
        result = self.process([task("a")],clock=lambda:next(ticks))
        self.assertIn("unreviewed_sha256",result["a"])
        self.assertNotIn("sha256",result["a"])

    def test_stopped_browser_does_not_exhaust_another_venue(self):
        other = ("n", dict(HEADLINE="Contract award",
                 ATTACHMENTNAME="https://nsearchives.nseindia.com/corporate/n.pdf"), "NSE", NOW)
        r = self.process([task("a"),task("b"),other],max_files=1, stopped=lambda v: v=="BSE")
        self.assertEqual(len(self.calls), 1)
        self.assertIn("stopped",r["a"]["gap"])
        self.assertIn("sha256",r["n"])
