"""Tests of stable notice identity without copying any production record."""
from unittest import TestCase
from copy import deepcopy
from titan.pipeline.filing_continuity import compare


class Overlap(TestCase):
    def setUp(self):
        self.base = dict(source="BSE_ANNOUNCEMENTS", source_record_id="notice",
                         lineage_id="root", public_time="2025-04-07T14:00:00+05:30",
                         security=dict(isin="INE000001002",series="EQ"),
                         decision_id="evening", exact_unanswered_question="Which segment?",
                         research_priority="Priority", is_consequential=True, why_it_matters="Risk",
                         event_summary="Synthetic", attachment="notice.pdf", pending_id="old")
        self.current = dict(deepcopy(self.base), decision_id="morning", pending_id="new")
        self.data = dict(parent_research=dict(parent_sha256="b"*64, parent_run_id="previous",
                                               carried_open=[self.base]), pending_items=[self.current])

    def test_reordered_rows(self):
        original = deepcopy(self.data)
        r = compare(self.data)
        self.assertEqual(r["same_metadata"]["notice"]["parent"],"evening")
        self.assertEqual(r["same_metadata"]["notice"]["current"],"morning")
        self.assertEqual(self.data, original)
        self.assertFalse(r["clear_pending"] or r["assessment_credit"])

    def test_collision_or_change(self):
        for key, value in (("security", dict(isin="INE000001002",series="BE")),
                           ("lineage_id","changed"), ("attachment","replacement.pdf"),
                           ("event_summary","Updated"), ("public_time",None)):
            data = deepcopy(self.data)
            data["pending_items"][0][key] = value
            self.assertEqual(len(compare(data)["review_separately"]),1)

    def test_unknown(self):
        for row in (self.current,self.base):
            row["security"]["isin"]="UNRESOLVED"
        self.assertEqual(len(compare(self.data)["review_separately"]),1)

    def test_duplicate(self):
        self.data["pending_items"].append(deepcopy(self.current))
        r = compare(self.data)
        self.assertFalse(r["same_metadata"])
        self.assertEqual(len(r["review_separately"]),2)

    def test_new_and_missing(self):
        self.current["source_record_id"]="new"
        self.assertEqual(compare(self.data)["absent_from_parent"],["morning"])
        del self.data["parent_research"]
        self.assertEqual(compare(self.data)["status"],"NO_PARENT")
