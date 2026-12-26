"""Synthetic prior research, with no private task data."""
from datetime import datetime
from types import SimpleNamespace as Obj
import unittest

from titan.pipeline.question_scope import GROUPS, apply_scope, classify, warnings

DAY = "2026-12-08"
END = datetime.fromisoformat(DAY+"T20:00:00+05:30")
A, B = "INE000A01011", "INE000A01029"


def fixture():
    q = dict(id="item", ticker="ONE", isin=A, kind="Ownership", required="Dated holding record",
             source="2026-12-04/bulk_deals/3", question="Whose position changed?")
    ledger = dict(status="LOADED", questions=[q], sha256="f"*64, recorded_at="2026-12-04T18:00:00+05:30",
                  published="2026-12-04T19:00:00+05:30",
                  primary=dict(status="NO_ADMITTED_SOURCE", issues=[], resolved={}))
    report = {k: [] for k in GROUPS}
    report["accounting"] = dict(unique_items=1, raw_items=1)
    report["pending_items"].append(dict(security=dict(isin=B, ticker="TWO")))
    report["momentum_scan"] = dict(signal_session=DAY, listing_count=2, observations=[],
                                   validation=dict(expected_primary=2, supplied=2, signal_session=DAY, held={}))
    staged = Obj(open_questions=ledger, bse_announcements=[], bse_announcement_listings={},
                 bse_announcement_evidence={"status": "VERIFIED_ZERO"}, nse_deals=[], ca_events=[],
                 price_load_errors=[], listing_context=Obj(register_sha="e"*64, conflicts={}, nse=True, bse=True))
    return ledger, report, staged


class TestScope(unittest.TestCase):
    def test_carry_is_not_closure(self):
        ledger, report, staged = fixture()
        held, _ = apply_scope(staged, report, DAY, END)
        self.assertFalse(held)
        self.assertEqual(ledger["report_scope"]["carried"], 1)
        self.assertEqual(ledger["report_scope"]["pending"], 1)
        self.assertEqual(ledger["primary"]["resolved"], {})
        self.assertEqual(warnings(ledger, Obj(ticker="TWO", isin=B)), [])
        self.assertTrue(warnings(ledger, Obj(ticker="CHANGED", isin=A)))
        self.assertTrue(warnings(ledger, Obj(ticker="ONE", isin=B)))

    def test_match_in_any_group_or_signal_reopens(self):
        for group in GROUPS:
            ledger, report, staged = fixture()
            report["pending_items"].clear()
            report[group].append(dict(security=dict(isin=A, ticker="CHANGED")))
            self.assertTrue(apply_scope(staged, report, DAY, END)[0])
        ledger, report, staged = fixture()
        report["momentum_scan"]["observations"].append(dict(evidence=dict(isin=A, ticker="ONE")))
        self.assertTrue(apply_scope(staged, report, DAY, END)[0])

    def test_missing_or_mismatched_parent_and_count(self):
        ledger, report, staged = fixture()
        self.assertTrue(apply_scope(staged, report, DAY, END, morning=True)[0])
        parent = fixture()[1]
        parent["pending_items"][0]["security"]["isin"] = A
        self.assertTrue(apply_scope(staged, report, DAY, END, morning=True, parent=parent)[0])
        report["accounting"]["unique_items"] = 2
        self.assertTrue(apply_scope(staged, report, DAY, END)[0])

    def test_unknown_identity_missing_receipts_and_holds(self):
        for edit in [lambda l,r,s: s.bse_announcement_evidence.update(status="UNAVAILABLE"),
                     lambda l,r,s: s.ca_events.append(dict(symbol="ONE")),
                     lambda l,r,s: s.nse_deals.append(Obj(symbol="ONE")),
                     lambda l,r,s: s.listing_context.conflicts.update(code=(B, A)),
                     lambda l,r,s: r["pending_items"][0]["security"].update(isin="UNRESOLVED"),
                     lambda l,r,s: l["primary"].update(status="SOURCE_HELD"),
                     lambda l,r,s: l["primary"].update(archive_hold="Timeout"),
                     lambda l,r,s: l["primary"].update(issues=["item"]),
                     lambda l,r,s: l["primary"].update(case_intake={"receipts":[{"id":"item"}]}),
                     lambda l,r,s: l["questions"].append(l["questions"][0]),
                     lambda l,r,s: l["questions"][0].update(kind="Settlement"),
                     lambda l,r,s: l["questions"][0].update(kind="Issuer"),
                     lambda l,r,s: l["questions"][0].update(source=DAY+"/block_deals/1")]:
            l, r, s = fixture()
            edit(l,r,s)
            l["report_scope"] = {"blocks_completion":False}
            self.assertTrue(classify(l,r,s,DAY,END)["blocks_completion"])

    def test_no_duplicate_or_foreign_resolution(self):
        l, r, s = fixture()
        p = l["primary"]
        p.update(status="CHECKED", resolved={"item": {"id":"item", "source_sha256":"a"*64}})
        self.assertFalse(apply_scope(s,r,DAY,END)[0])
        self.assertEqual(l["report_scope"]["pending"], 0)
        p["resolved"]["other"] = p["resolved"]["item"]
        self.assertTrue(apply_scope(s,r,DAY,END)[0])
