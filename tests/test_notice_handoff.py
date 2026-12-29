"""Correction handoff tests use only fictional records."""
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from titan.pipeline import notice_handoff as handoff
from titan.pipeline.corrected_notices import GUARDS


def result():
    return dict(status="PARTIAL_OBSERVATIONS", sources={}, day="2025-03-11",
                records=[{"news_id": "e1"}], gaps=[{"reason": "INCOMPLETE_CAPTURE"}],
                counts=dict(carried=1, matched_live=0, observed=1), **GUARDS)


def digest():
    return dict(incoming_evidence=dict(bse_announcements=dict(rows=[], total_unique=0)),
                triage_summary=dict(pending_items=[]))


class TestNoticeHandoff(TestCase):
    def test_carry_new_without_changing_native_counts(self):
        payload = digest()
        handoff.bind(payload, result())
        self.assertEqual(payload["incoming_evidence"]["bse_announcements"]["total_unique"], 0)
        self.assertEqual(payload["triage_summary"]["pending_items"], [])
        work = payload["triage_summary"]["corrected_notice_review"]
        self.assertTrue(work["needs_review"])
        self.assertEqual(work["pending_news_ids"], ["e1"])
        self.assertFalse(work["trade_clearance"])

    def test_match_does_not_perpetually_block_later_review(self):
        data = result()
        data.update(records=[], counts=dict(matched_live=1, observed=1, carried=0))
        self.assertFalse(handoff.needs_review(data))
        data["gaps"].append(dict(reason="LIVE_CONFLICT"))
        self.assertTrue(handoff.needs_review(data))

    def test_no_override_or_duplicate(self):
        for kw in [dict(publishable=True), dict(forecast_credit=True),
                   dict(trade_clearance=True), dict(records=[]), dict(status="HELD")]:
            with self.assertRaises(ValueError):
                handoff.bind(digest(), dict(result(), **kw))
        doc = digest()
        doc["incoming_evidence"]["bse_announcements"]["rows"].append(dict(news_id="E1"))
        with self.assertRaises(ValueError):
            handoff.bind(doc, result())

    def test_missing_input_and_comparison(self):
        self.assertIsNone(handoff.prepare(None, None, None, None))
        item = dict(NEWSID="X", HEADLINE="A", SCRIP_CD=123456, NEWS_DT="t")
        with patch.object(handoff.corrected_notices, "load", return_value=result()) as mock:
            out = handoff.prepare(object(), None, None, SimpleNamespace(bse_announcements=[item]))
            self.assertEqual(mock.call_args.args[-1][0]["scrip_code"], "123456")
            self.assertEqual(out["comparison_scope"], "ADMITTED_ROWS")
            self.assertEqual(handoff.prepare(object(), None, None, None)["comparison_scope"],
                             "NO_LIVE_ROWS_TO_COMPARE")

