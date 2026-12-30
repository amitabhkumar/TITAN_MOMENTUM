"""Offline, synthetic, no change to research facts or authority."""
from copy import deepcopy
import json
import unittest

from titan.pipeline.late_research import attach_history_summary, binding


def sample():
    original = [{"decision_id": "before-1"}, {"decision_id": "before-2"}]
    held = dict(scope="RESEARCH_ONLY", trade_clearance=False, forecast_credit=False)
    book = dict(held, parent="sample", parent_sha256="a"*64, sha256="b"*64,
                recorded="2026-01-05T08:59:00+05:30", available="2026-01-05T03:30:00Z",
                queue_sha256=binding(original), published_parent=False,
                counts={"Routine": 1, "Pending": 1},
                open_items=[dict(decision_id="before-2", next_check="Read the amendment.")],
                follow_up=dict(held, updates_original=False, legacy_open=[{"id": "other"}],
                               reviewed_with_warnings=[]))
    return dict(run_metadata=dict(run_id="sample-run", mode="POST_MARKET_REVIEW",
                                  source_coverage=dict(observed_at="2026-01-05T16:10:00+05:30"),
                                  cutoff_time_ist="2026-01-05T16:30:00+05:30"),
                triage_summary=dict(accounting=dict(pending_items=0), pending_items=[]),
                postmarket_continuity=dict(status="PARENT_UNVERIFIED", worker=dict(status="UNVERIFIED"),
                                           frozen_only_pending=original, frozen_only_sha256="a"*64),
                late_research=dict(held, status="VERIFIED_HISTORY_ONLY", records=[book]))


class HistorySummary(unittest.TestCase):
    def render(self, doc):
        initial = deepcopy(doc)
        attach_history_summary(doc)
        summary = doc.pop("historical_research_summary")
        self.assertEqual(doc, initial)
        for key in ("grants_publication", "coverage_complete", "trade_clearance", "forecast_credit"):
            self.assertIs(summary[key], False)
        self.assertEqual(summary["decisions_issued"], 0)
        return summary

    def test_distinguish_zero_current_from_frozen_and_reviewed(self):
        doc = sample()
        summary = self.render(doc)
        self.assertEqual((summary["current_pending"], summary["morning_parent"], summary["morning_worker"]),
                         (0, "PARENT_UNVERIFIED", "UNVERIFIED"))
        anchor = summary["separate_morning_inventory"]
        self.assertEqual(anchor["count"], 2)
        self.assertFalse(anchor["included_in_current"])
        self.assertEqual(anchor["matched_book"], "/late_research/records/0")
        [record] = summary["books"]
        self.assertEqual([record[k] for k in ("frozen_pending", "routine", "assessed",
                                               "still_pending", "legacy_open")], [2, 1, 0, 1, 1])
        self.assertEqual(record["open_questions"], "/late_research/records/0/open_items")
        self.assertEqual(record["legacy"], "/late_research/records/0/follow_up/legacy_open")
        self.assertEqual(record["warnings"], "/late_research/records/0/follow_up/reviewed_with_warnings")

    def test_evening_overlapping_histories_remain_separate(self):
        doc = sample()
        del doc["postmarket_continuity"]
        doc["run_metadata"]["mode"] = "EVENING_DISCOVERY"
        doc["triage_summary"] = dict(accounting=dict(pending_items=1), pending_items=[{"decision_id": "today"}])
        records = doc["late_research"]["records"]
        records.append(dict(records[0], parent="other", parent_sha256="c"*64, sha256="d"*64))
        result = self.render(doc)
        self.assertEqual(result["current_pending"], 1)
        self.assertEqual(len(result["books"]), 2)
        self.assertNotIn("total", result)
        self.assertNotIn("separate_morning_inventory", result)

    def test_reject_unbound_or_late_display(self):
        for change in (dict(available="2026-01-05T16:20:00+05:30"), dict(trade_clearance=True),
                       dict(published_parent=True), dict(counts={"Pending": 2}),
                       dict(queue_sha256="c"*64), dict(sha256="unverified")):
            with self.subTest(change=change):
                doc = sample()
                doc["late_research"]["records"][0].update(change)
                self.assertEqual(self.render(doc)["status"], "SUMMARY_HELD")
        doc = sample()
        doc["postmarket_continuity"]["frozen_only_pending"].reverse()
        self.assertEqual(self.render(doc)["status"], "SUMMARY_HELD")

    def test_held_or_missing_history_does_not_erase_fallback(self):
        doc = sample()
        doc["late_research"]["status"] = "HELD"
        held = self.render(doc)
        self.assertFalse(held["books"])
        self.assertIsNone(held["separate_morning_inventory"]["matched_book"])
        del doc["late_research"]
        result = self.render(doc)
        self.assertEqual(result["status"], "NO_HISTORY_LOADED")
        self.assertEqual(result["separate_morning_inventory"]["count"], 2)
        del doc["postmarket_continuity"]
        before = deepcopy(doc)
        attach_history_summary(doc)
        self.assertEqual(before, doc)

    def test_size_limit_never_truncates_existing_questions(self):
        doc = sample()
        records = doc["late_research"]["records"]
        for i in range(20):
            records.append(dict(records[0], parent=f"book-{i}", parent_sha256=binding([i]),
                                sha256=binding([i, "verified"])))
        result = self.render(doc)
        self.assertEqual(result["status"], "SEE_FULL_RECORDS")
        self.assertNotIn("books", result)
        self.assertLess(len(json.dumps(result).encode()), 6144)
