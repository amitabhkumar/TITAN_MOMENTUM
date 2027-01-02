"""Synthetic linked evidence. No Drive access and no production forecasts."""
from datetime import datetime
from types import SimpleNamespace as N
from unittest import TestCase

from titan.outcomes.recall import evaluate_missed_mover_recall
from titan.pipeline.weekly import (PreCutoffBaselineCandidate, build_same_cutoff_rvol20_baseline,
                                   generate_weekly_strategy_review)
from titan.pipeline.weekly_evidence import AM, EV, capture, weekly_inputs
from titan.schemas.sop_v3_models import FreezeRecord, PdfDeliveryState
from titan.storage.frozen_history import FrozenHistory, PdfPublicationReceipt, _Header, _index_header, _index_key
from tests.test_recall_publication import entry, decision

D = "2026-01-08"
PREV = "2026-01-07"
EXAM = "2026-01-10"
MORNING = D + "T08:05:00+05:30"
EVENING = D + "T21:01:00+05:30"
DAY_BEFORE = PREV + "T21:01:00+05:30"


def inputs(h):
    return weekly_inputs(h, "2026-01-05", EXAM, datetime.fromisoformat(EXAM + "T07:23:00+05:30"), [])


def freeze(h, mode, timestamp, key, *, base=None, entries=(), scored=False):
    day = timestamp[:10]
    gate = N(session_date=day, is_trading_day=True, is_special_session=False)
    triage = N(headline_decisions=[decision()] if scored else [], flagged_decisions=[])
    name = f"TITAN_V3.0_{day}_{mode.value}_RUN{key}"
    screen = evaluate_missed_mover_recall(session_date=day, market_entries=list(entries),
                                          assessed_decisions=[], require_verified_issuance=True)
    evidence = capture(name=name, gate=gate, mode=mode, cutoff=datetime.fromisoformat(timestamp),
                       history=h, triage=triage, baseline=base, entries=entries, screen=screen,
                       two_venues=True)
    rec = FreezeRecord(artifact_basename=name, json_state="Verified", json_file_id=key, json_sha256=key*64,
                       durably_frozen=True, issued_at_ist=timestamp, verified_at_ist=timestamp,
                       pdf_state="Linked", pdf_file_id="pdf", pdf_link="https://example.invalid/pdf",
                       weekly_evidence=evidence)
    h.freeze_records.append(rec)
    return rec


def fixtures():
    h = FrozenHistory(target_date=EXAM)
    bar = entry()
    baseline = build_same_cutoff_rvol20_baseline(
        session_date=D, cutoff_time_ist=D+"T08:30:00+05:30", created_at_ist=DAY_BEFORE,
        candidates=[PreCutoffBaselineCandidate(issuer_name="Example", ticker=bar.ticker, exchange="NSE",
                    series="EQ", isin=bar.isin, prior_return_pct=1., rvol20=4.)])
    freeze(h, EV, DAY_BEFORE, "a", base=baseline)
    am = freeze(h, AM, MORNING, "b", scored=True)
    h.publications[am.artifact_basename] = PdfPublicationReceipt(
        response_id="example", published_at=D+"T08:40:00+05:30", evidence_source="chatgpt_export",
        evidence_sha256="b"*64, pdf_sha256="c"*64, pdf_link=am.pdf_link)
    freeze(h, EV, EVENING, "c", entries=(bar,))
    return h


class Learning(TestCase):
    def test_verified_scores_survive_round_trip_without_mutation(self):
        h = FrozenHistory.model_validate_json(fixtures().model_dump_json())
        before = h.model_dump_json()
        bases, recalls, days = inputs(h)
        self.assertEqual(before, h.model_dump_json())
        self.assertAlmostEqual(bases[0].top5_positive[0].realized_signed_return_pct, 8.)
        self.assertEqual(recalls[0].top20_gainers_recall.headline_hits, 1)
        self.assertEqual(days[D]["morning"]["gainers"]["expanded_hits"], 1)
        self.assertEqual(days[D]["evening"], "UNVERIFIED")
        self.assertEqual(days["2026-01-09"]["baseline"], "UNAVAILABLE")
        r = generate_weekly_strategy_review(
            review_run_id="WK", review_date_saturday=EXAM, week_start_date="2026-01-05",
            week_end_date="2026-01-09", all_session_dates=[D], all_observations=[],
            all_baselines=bases, all_recall_reports=recalls, all_failures=[], all_freeze_records=h.freeze_records)
        self.assertEqual(r.weekly_summary.top20_gainers_opportunities, 1)
        self.assertEqual(r.cumulative_summary.baseline_scored_count, 1)
        self.assertEqual(r.cumulative_summary.baseline_by_side["Positive"]["hit_rate_pct"], 100)
        self.assertIsNone(r.cumulative_summary.edge_vs_baseline_hit_rate_pp)

    def test_standalone_or_missing_files_cannot_score(self):
        self.assertEqual(inputs(None)[:2], (None, None))

    def test_diagnostic_movers_retained_without_issuance(self):
        h = fixtures()
        h.publications.clear()
        _, recall, days = inputs(h)
        self.assertIsNone(recall)
        self.assertEqual(days[D]["screen"]["gainers"], [entry().isin])

    def test_late_or_foreign_response(self):
        h = fixtures()
        pub = next(iter(h.publications.values()))
        pub.published_at = datetime.fromisoformat(D+"T09:15:00+05:30")
        self.assertIsNone(inputs(h)[1])
        pub.published_at = datetime.fromisoformat(MORNING)
        pub.pdf_link = "https://example.invalid/other"
        self.assertIsNone(inputs(h)[1])

    def test_no_hindsight_or_foreign_session(self):
        for key, value in [("session_date", PREV), ("created_at_ist", EVENING),
                           ("is_backfilled_after_outcomes", True)]:
            h = fixtures()
            h.freeze_records[0].weekly_evidence["baseline"][key] = value
            self.assertIsNone(inputs(h)[0])
        h = fixtures()
        h.freeze_records[0].weekly_evidence["baseline"]["top5_positive"][0]["realized_daily_return_pct"] = 8
        self.assertIsNone(inputs(h)[0])

    def test_missing_close_and_wrong_prior_source(self):
        h = fixtures()
        result = h.freeze_records[2].weekly_evidence["realized"]
        result["source_sha256"] = "d"*64
        self.assertIsNone(inputs(h)[0])
        result.update(source_sha256="a"*64, prices={})
        self.assertIsNone(inputs(h)[0])

    def test_duplicate_or_unverified_session(self):
        h = fixtures()
        h.freeze_records.append(h.freeze_records[2])
        self.assertEqual(inputs(h)[:2], (None, None))
        h = fixtures()
        h.unknown_json.append(h.freeze_records[2].artifact_basename)
        self.assertEqual(inputs(h)[:2], (None, None))

    def test_modified_index_rejected(self):
        row = fixtures().freeze_records[0]
        header = _Header(source_id="a", revision="1", basename=row.artifact_basename, final=True,
                         record=row.model_copy(update={"pdf_state":PdfDeliveryState.SAVED}))
        key = _index_key(header)
        self.assertIsNotNone(_index_header(dict(name=key, description=header.model_dump_json())))
        header.record.weekly_evidence["baseline"]["top5_positive"][0]["rvol20"] = 900
        self.assertIsNone(_index_header(dict(name=key, description=header.model_dump_json())))

    def test_actual_chat_list_before_pdf(self):
        from titan.pipeline.weekly_evidence import PostedDecisions
        h = fixtures()
        h.publications.clear()
        h.freeze_records[1].weekly_evidence["cards"] = []
        h.freeze_records[1].pdf_state = PdfDeliveryState.PENDING
        posted = PostedDecisions(source_sha256="b"*64, decision_sha256="e"*64, evidence_sha256="f"*64,
                                 response_id="original", published_at=D+"T08:40:00+05:30",
                                 session_date=D, mode=AM,
                                 cards=[("stable-id", entry().isin, "Bullish", "Flagged")])

        def review():
            return weekly_inputs(h, "2026-01-05", EXAM, datetime.fromisoformat(EXAM + "T07:23:00+05:30"),
                                 [], fetch_verified_list=lambda day, mode, source: posted if mode == AM else None)
        _, recall, days = review()
        self.assertEqual(recall[0].top20_gainers_recall.headline_hits, 0)
        self.assertEqual(recall[0].top20_gainers_recall.expanded_hits, 1)
        self.assertEqual(days[D]["morning"]["publication"]["kind"], "POSTED_DECISIONS")
        posted.source_sha256 = "a"*64
        self.assertIsNone(review()[1])


    def test_wrong_snapshot_date(self):
        h = fixtures()
        h.target_date = "2026-01-09"
        self.assertEqual(inputs(h)[:2], (None, None))

    def test_inaccessible_adapter_does_not_change_the_baseline(self):
        def missing(*args):
            raise OSError("unavailable")
        h = fixtures()
        bases, recalls, days = weekly_inputs(
            h, "2026-01-05", EXAM, datetime.fromisoformat(EXAM + "T07:23:00+05:30"), [],
            fetch_verified_list=missing,
        )
        self.assertIsNone(recalls)
        self.assertEqual(len(bases), 1)
        self.assertEqual(days[D]["morning"], "UNVERIFIED")
