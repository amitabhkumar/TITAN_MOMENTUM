"""Metadata can focus research. It cannot certify the underlying event."""
from copy import deepcopy
from unittest import TestCase

from titan.pipeline.bse_triage import classify_bse_notice
from titan.pipeline.notice_handoff import bind


class FilingReviewTopics(TestCase):
    def question(self, text, **extra):
        status, question, relevance, priority = classify_bse_notice(dict(HEADLINE=text, **extra))
        self.assertIsNone(status)
        self.assertTrue(question and relevance)
        return question, priority

    def test_guidance_revision_requires_comparison(self):
        for phrase in ("Revised business and financial outlook update", "Profit warning",
                       "Revisions to margin guidance", "Revised guidance for this year"):
            question, priority = self.question(phrase)
            self.assertTrue(priority)
            self.assertIn("dated guidance", question)

    def test_window_does_not_announce_results(self):
        question, priority = self.question(
            "The trading window for designated persons closes until 48 hours after financial results")
        self.assertTrue(priority)
        self.assertNotIn("What results", question)
        self.assertIn("start year", question)

    def test_critical_window_and_mixed_result_preserved(self):
        question, priority = self.question("Closure of Trading Window", CRITICALNEWS=1)
        self.assertTrue(priority)
        self.assertIn("insider trading", question)
        for row in (dict(SUBCATNAME="Financial Results"), dict(CATEGORYNAME="Result"),
                    dict(MORE="Profit fell this quarter.")):
            question, priority = self.question("Closure of Trading Window", **row)
            self.assertTrue(priority)
            self.assertIn("What results", question)
            self.assertIn("insider trading", question)

    def test_mixed_events_remain_visible(self):
        question, priority = self.question("Trading window. Revised guidance and proposed acquisition.")
        self.assertTrue(priority)
        for phrase in ("insider trading", "the target", "dated guidance"):
            self.assertIn(phrase, question)

    def test_management_is_not_a_generic_update(self):
        question, priority = self.question("Resignation of managing director")
        self.assertTrue(priority)
        self.assertIn("effective date", question)
        self.assertIn("replacement", question)

    def test_authority_and_company_action(self):
        question, priority = self.question("Proposed acquisition of a company", MORE="SEBI order received")
        self.assertTrue(priority)
        self.assertIn("authority", question)
        self.assertIn("the target", question)

    def test_letter_and_price_enquiry(self):
        question, priority = self.question("Letter of acceptance for a new project")
        self.assertTrue(priority)
        self.assertIn("incremental award", question)
        question, priority = self.question("Clarification on price movement")
        self.assertTrue(priority)
        self.assertIn("dated enquiry", question)

    def test_no_automatic_approval(self):
        self.assertIsNotNone(classify_bse_notice({"HEADLINE": "Closure of Trading Window"})[0])
        question, priority = self.question("See letter enclosed.")
        self.assertFalse(priority)
        self.assertIn("primary filing", question)

    def test_late_questions_do_not_mutate_source_or_imply_approval(self):
        from titan.pipeline.corrected_notices import GUARDS
        source = dict(GUARDS, day="2030-06-04", status="PARTIAL_OBSERVATIONS",
                      records=[dict(news_id="one", subject="Revised guidance"),
                               dict(news_id="two", subject="Closure of trading window")],
                      counts=dict(carried=2), gaps=[], sources={})
        original = deepcopy(source)
        ann = dict(rows=[])
        payload = dict(incoming_evidence=dict(bse_announcements=ann), triage_summary={})
        bind(payload, source)
        self.assertEqual(original, source)
        q = ann["corrected_review_questions"]
        self.assertEqual([v["news_id"] for v in q], ["one", "two"])
        self.assertIn("dated guidance", q[0]["question"])
        self.assertIn("signed body", q[1]["question"])
        self.assertEqual([], ann["rows"])
        self.assertEqual(payload["triage_summary"]["corrected_notice_review"]["pending_count"], 2)

