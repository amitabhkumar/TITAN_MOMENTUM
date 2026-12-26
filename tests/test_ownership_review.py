"""Synthetic only. No exchange, credentials, scans or delivery inference."""
import hashlib
import io
import unittest
import zipfile
from copy import deepcopy
from datetime import datetime

from titan.ingest.ownership_selection import IST, qualification, header
from titan.ingest.ownership_review import SOURCE, read_master, review_batch, table_evidence

DAY = "2026-12-26"
WHEN = datetime(2026, 12, 26, 15, tzinfo=IST)
ISIN = "INE000A01011"
CODE = "500001"


def sample(suffix="one", period="30-09-2026", kind="Quarterly", event=None, tied=False):
    letter = {"Quarterly": "b", "Capital Restructuring": "c", "Pre-listing": "a"}[kind]
    labels = [["Scrip code", CODE], ["ISIN", ISIN], ["Type of report", kind],
              ["Quarter Ended", period], ["Shareholding pattern filed under", f"Regulation 31 (1) ({letter})"]]
    if event:
        labels.append(["Date of allotment / Listing Date", event])
    counts = [[k, "", "", "", "", "", x, ""] for k, x in
              [("(A)", "6"), ("(B)", "4"), ("(C)", ""), ("(C1)", ""), ("(C2)", ""), ("Total", "10")]]
    tables = [labels, [], counts]
    h = header(tables)
    selection = {"earlier_period": False, "tied_publication": tied,
                 "tied_revision": False, "period_after_publication": False}
    r = dict(scrip_code=CODE, url="https://www.bseindia.com/x/500001_"+suffix+".html",
             index_end_date=h["body_end"], publication_time="2026-12-24T10:00:00",
             selection=selection, ownership_header=h)
    r["qualification"] = qualification(r, h)
    r["table_evidence"] = table_evidence(tables)
    return r, tables


def fixture(extra="", isin=ISIN):
    name = "SCRIP/BSE_EQ_SCRIP_23122026.csv"
    raw = ("FinInstrmId,ISIN\n" + CODE + "," + isin + "\n" + extra).encode()
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(name, raw)
    data = buf.getvalue()
    sha = hashlib.sha256(data).hexdigest()
    return data, dict(dataset="regulatory_files", report_date="2026-12-23",
                      requested_report_date="2026-12-23", status="VALIDATED_DATED_RECORDS",
                      record_dates_match=True, downloads=[dict(file="s.zip", bytes=len(data),
                      retrieved_at="2026-12-24T09:00:00+05:30", source_url=SOURCE, sha256=sha)],
                      archive_members=[dict(archive="s.zip", member=name, bytes=len(raw),
                      sha256=hashlib.sha256(raw).hexdigest(), line_count=len(raw.splitlines()))]), sha, WHEN


def run_rows(*rows, master=None, expected=None):
    m = master or read_master(*fixture())
    return list(review_batch(rows, DAY, master=m, expected=expected).values())


class TestDatedEvidence(unittest.TestCase):
    def test_period_not_position(self):
        r, _ = sample()
        before = deepcopy(r)
        d, = run_rows(r)
        self.assertEqual(d["role"], "quarter_ended")
        self.assertFalse(any(d[k] for k in ("trade_clearance", "current_position_verified",
                                             "settlement_verified", "implementation_verified")))
        self.assertEqual(r, before)

    def test_older_quarter(self):
        self.assertEqual(run_rows(sample(period="30-06-2026")[0])[0]["role"], "previous_period")

    def test_two_periods_same_minute(self):
        x, _ = sample(tied=True)
        y, _ = sample("two", period="30-06-2026", tied=True)
        self.assertEqual([a["role"] for a in run_rows(x, y)], ["quarter_ended", "previous_period"])

    def test_wrong_identity(self):
        m = read_master(*fixture(isin="INE000A01029"))
        self.assertIn("identity_mismatch", run_rows(sample()[0], master=m)[0]["holds"])

    def test_duplicate_code_even_same_isin(self):
        m = read_master(*fixture(extra=CODE+","+ISIN+"\n"))
        self.assertEqual(run_rows(sample()[0], master=m)[0]["role"], "held")

    def test_second_security_different_code(self):
        m = read_master(*fixture(extra="100001,"+ISIN+"\n"))
        self.assertEqual(run_rows(sample()[0], master=m)[0]["role"], "quarter_ended")

    def test_no_missing_identity_waiver(self):
        r, _ = sample()
        self.assertEqual(review_batch([r], DAY)[r["url"]]["role"], "held")

    def test_same_event_tables(self):
        x, _ = sample("one", "17-12-2026", "Capital Restructuring", "16-12-2026", True)
        y, _ = sample("two", "17-12-2026", "Pre-listing", "18-12-2026", True)
        a, b = run_rows(x, y)
        self.assertTrue(a["shared_observation"] and b["shared_observation"])
        self.assertEqual(a["evidence_key"], b["evidence_key"])
        self.assertEqual(a["role"], "event_only")
        self.assertNotEqual(a["event_date_as_filed"], b["event_date_as_filed"])

    def test_conflicting_revision(self):
        x, _ = sample(tied=True)
        y, t = sample("two", tied=True)
        t.append([["New text", "changes scope"]])
        y["table_evidence"] = table_evidence(t)
        self.assertTrue(all("competing_revision" in p["holds"] for p in run_rows(x, y)))

    def test_missing_companion(self):
        x, _ = sample(tied=True)
        y, _ = sample("two", tied=True)
        self.assertEqual(run_rows(x, expected=[x, y])[0]["role"], "held")
        self.assertEqual(run_rows(x)[0]["role"], "held")

    def test_unknown_purpose(self):
        r, t = sample()
        t[0][-1][1] = "Regulation 31 (1) (a)"
        r["table_evidence"] = table_evidence(t)
        self.assertEqual(run_rows(r)[0]["role"], "held")

    def test_later_restructure(self):
        r, _ = sample("three", "12-10-2026", "Capital Restructuring", "13-10-2026")
        self.assertEqual(run_rows(r)[0]["role"], "held")

    def test_current_report_distinct_from_event(self):
        r, _ = sample("three", "12-10-2026", "Capital Restructuring", "22-09-2026")
        self.assertEqual(run_rows(r)[0]["role"], "event_only")

    def test_bad_totals(self):
        r, t = sample()
        t[2][1][6] = "0"
        r["table_evidence"] = table_evidence(t)
        self.assertEqual(run_rows(r)[0]["role"], "held")

    def test_post_cutoff(self):
        r, _ = sample()
        r["publication_time"] = "2026-12-26T15:00:01"
        self.assertIn("after_cutoff", run_rows(r)[0]["holds"])

    def test_wrong_pin(self):
        data, m, _, t = fixture()
        with self.assertRaises(ValueError):
            read_master(data, m, "0"*64, t)

    def test_wrong_member(self):
        data, m, sha, t = fixture()
        m["archive_members"][0]["sha256"] = "f"*64
        with self.assertRaises(ValueError):
            read_master(data, m, sha, t)

    def test_wrong_requested_date(self):
        data, m, sha, t = fixture()
        m["requested_report_date"] = "2026-12-24"
        with self.assertRaises(ValueError):
            read_master(data, m, sha, t)

    def test_reject_repeated_link(self):
        r, _ = sample()
        with self.assertRaises(ValueError):
            run_rows(r, r)

    def test_reject_lookahead_reference(self):
        data, m, sha, _ = fixture()
        with self.assertRaises(ValueError):
            read_master(data, m, sha, datetime(2026, 12, 24, 8, tzinfo=IST))


if __name__ == "__main__":
    unittest.main()
