"""Synthetic, in-memory tests. No issuer data or external clients."""
import gzip
import json
import unittest
from dataclasses import replace
from datetime import date, datetime, timedelta
from hashlib import sha256

from titan.ingest.listing_scope import REGISTER, check, verified_register, read_nse
from titan.ingest.ownership_selection import IST
from titan.ingest.ownership_review import DatedMaster

NOW = datetime(2026, 12, 26, 13, tzinfo=IST)
DAY = date(2026, 12, 23)
ISIN = "INE000A01011"
CODE = "500001"
OLD = "INE000A01029"


def h(s):
    return sha256(s).hexdigest()


def fixture(status="S", isin=ISIN):
    return DatedMaster(DAY, NOW, "0"*64, {CODE: (isin,)}, {CODE: (status,)})


def filing():
    return dict(scrip_code=CODE, issuer="Synthetic Ltd.", filing_nse_symbol="NOTLISTED",
                publication_time="2026-07-10T11:30:00", index_end_date="2026-06-30",
                ownership_header=dict(body_isin=ISIN, body_end="2026-06-30", body_code=CODE))


def nse_fixture(isin=ISIN):
    raw = ("TckrSymb,ISIN,SctySrs\nSYNTH," + isin + ",EQ\n").encode()
    blob = gzip.compress(raw)
    name = "NSE_CM_security_24122026.csv.gz"
    return blob, dict(file_date="2026-12-24", filename=name, status="VALIDATED_DOWNLOAD",
                      source_url="https://nsearchives.nseindia.com/content/cm/" + name,
                      rows=1, bytes=len(blob), sha256=h(blob), csv_bytes=len(raw), csv_sha256=h(raw),
                      retrieved_at="2026-12-24T20:30:00+05:30"), h(blob), NOW


def register(reason="Compulsory Delisting", **kw):
    row = dict(code=CODE, issuer="Synthetic Limited", reason=reason, delisted="2026-09-09")
    row.update(kw)
    buf = json.dumps({"source": REGISTER, "security_type": "Equity",
                      "observed_ist": NOW.isoformat(), "from": "2026-09-01",
                      "through": "2026-12-26", "rows": [row]}).encode()
    return verified_register(buf, h(buf), NOW)


class ListingTests(unittest.TestCase):
    def test_bse_suspension_not_nse_suspension(self):
        scope = check(filing(), fixture(), read_nse(*nse_fixture()), {}, NOW)
        self.assertEqual(scope["bse_disposition"], "suspended")
        self.assertEqual(scope["nse_status"], "isin_present")
        self.assertIn("filing_venue_discrepancy", scope["review_flags"])

    def test_active_does_not_approve(self):
        d = check(filing(), fixture("A"), None, {}, NOW)
        self.assertEqual(d["trading_permission"], "unverified")
        self.assertFalse(d["approved_for_current_ownership"] or d["settlement_verified"])

    def test_code_conflict(self):
        d = check(filing(), fixture("S", OLD), None, {}, NOW)
        self.assertEqual(d["bse_disposition"], "suspended")
        self.assertIn("different_bse_isin", d["review_flags"])
        self.assertFalse(d["identity_auto_substitution"])

    def test_unconfirmed_missing(self):
        d = check(filing(), replace(fixture(), pairs={}), read_nse(*nse_fixture(OLD)), {}, NOW)
        self.assertEqual(d["bse_disposition"], "unverified_listing")
        self.assertEqual(d["nse_status"], "absent")

    def test_compulsory(self):
        d = check(filing(), replace(fixture(), pairs={}), None, register(), NOW)
        self.assertEqual(d["bse_disposition"], "compulsory_delisting")
        self.assertTrue(d["historical_record_retained"])

    def test_merger_never_transfers_position(self):
        d = check(filing(), None, None, register("AMALGAMATION/ MERGER"), NOW)
        self.assertEqual(d["bse_disposition"], "merger_delisting")
        self.assertFalse(d["transfer_to_successor"])

    def test_later_security_master_conflict(self):
        d = check(filing(), fixture("A"), None, register(), NOW)
        self.assertEqual(d["bse_disposition"], "unverified_listing")
        self.assertIn("post_event_security_row", d["review_flags"])

    def test_post_event_filing(self):
        r = filing()
        r["publication_time"] = "2026-10-02T12:00:00"
        r["index_end_date"] = r["ownership_header"]["body_end"] = "2026-09-30"
        self.assertIn("post_event_filing", check(r, None, None, register(), NOW)["review_flags"])

    def test_no_code_reuse(self):
        with self.assertRaises(ValueError):
            check(filing(), None, None, register(issuer="Unrelated Limited"), NOW)

    def test_reject_evidence_observed_later(self):
        with self.assertRaises(ValueError):
            check(filing(), None, None, register(), NOW - timedelta(seconds=1))

    def test_unknown_reason(self):
        with self.assertRaises(ValueError):
            register("Voluntary proposal")

    def test_ticker_change_not_merged(self):
        d = check(dict(filing(), filing_nse_symbol="SYNTH"), None,
                  read_nse(*nse_fixture(OLD)), {}, NOW)
        self.assertIn("different_nse_isin", d["review_flags"])
        self.assertEqual(d["nse_status"], "absent")

    def test_nonunique_bse(self):
        m = replace(fixture(), pairs={CODE: (ISIN, OLD)})
        self.assertEqual(check(filing(), m, None, {}, NOW)["bse_status"], "ambiguous")

    def test_unavailable_bse(self):
        self.assertEqual(check(filing(), None, None, {}, NOW)["bse_status"], "unobserved")

    def test_unrecognised_flag(self):
        self.assertEqual(check(filing(), fixture(""), None, {}, NOW)["bse_status"], "unclassified")

    def test_corrupt_master(self):
        blob, receipt, pin, end = nse_fixture()
        with self.assertRaises(ValueError):
            read_nse(blob + b"x", receipt, pin, end)

    def test_master_after_cutoff(self):
        blob, receipt, pin, end = nse_fixture()
        with self.assertRaises(ValueError):
            read_nse(blob, receipt, pin, end - timedelta(days=2))

    def test_not_an_exchange(self):
        blob, receipt, pin, end = nse_fixture()
        with self.assertRaises(ValueError):
            read_nse(blob, dict(receipt, source_url="https://example.com/master"), pin, end)

    def test_wrong_ownership_header(self):
        with self.assertRaises(ValueError):
            check(dict(filing(), scrip_code="500002"), fixture(), None, {}, NOW)
