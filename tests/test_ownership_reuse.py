"""Weekly capture-to-restore test with a synthetic exchange and storage client."""
import base64
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from test_weekly_ownership import SyntheticDrive, weekly
from test_ownership_review import sample, fixture, read_master, DAY


class Page:
    def __init__(self, data):
        self.requests = []
        self.body = "<h1>Shareholding</h1>" + "".join(
            "<table>" + "".join("<tr>" + "".join("<td>" + c + "</td>" for c in line)
            + "</tr>" for line in table) + "</table>" for table in data)

    def evaluate(self, _, args):
        self.requests.extend(x["url"] for x in args["items"])
        return [dict(url=x["url"], status=200, b64=base64.b64encode(self.body.encode()).decode())
                for x in args["items"]]


class TestWeeklyReuse(unittest.TestCase):
    def test_listing_context_rechecks_modified_reference(self):
        client = SyntheticDrive()
        r, t = sample()
        t[1] = [["Synthetic", "Yes"]]
        page = Page(t)
        item = {k: v for k, v in r.items() if k not in
                ("qualification", "ownership_header", "table_evidence")}
        item.update(issuer="Synthetic Ltd", quarter="September 2026")
        session = (client, weekly._clock()+1900)
        with tempfile.TemporaryDirectory() as td, patch("titan.pipeline.four_levels.load", return_value={}):
            first, err = weekly.collect(session, page, [item], Path(td), DAY,
                                        dated_master=read_master(*fixture()))
            self.assertFalse(err, err)
            self.assertEqual(first[0]["evidence_review"]["role"], "quarter_ended")
            self.assertEqual(first[0]["listing_review"]["bse_status"], "unclassified")
            self.assertFalse(first[0]["listing_review"]["approved_for_current_ownership"])
            self.assertEqual(first[0]["qualification"]["holds"], ["identity_unconfirmed"])
            second, err = weekly.collect(session, page, [item], Path(td), DAY,
                                         dated_master=read_master(*fixture(isin="INE000A01029")))
            self.assertFalse(err, err)
            self.assertEqual(page.requests, [item["url"]])
            self.assertEqual(first[0]["sha256"], second[0]["sha256"])
            self.assertTrue(second[0]["reused_from_run"])
            self.assertIn("different_bse_isin", second[0]["listing_review"]["review_flags"])
            self.assertEqual(second[0]["evidence_review"]["role"], "held")
