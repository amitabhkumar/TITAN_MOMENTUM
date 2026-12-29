"""Offline weekly publication, timing and attribution checks."""
from datetime import datetime, timedelta
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from titan.pipeline.publication_sync import NAMES
from titan.pipeline.weekly_release import coverage, release
from titan.schemas.sop_v3_models import JsonFreezeState, CohortType

DAY = "2026-01-10"
START = datetime.fromisoformat(DAY+"T06:50:00+05:30")


def fixture():
    meta = dict(mode="WEEKLY_REVIEW", run_id="run", session_date=DAY,
                completion_time_ist=(START + timedelta(minutes=25)).isoformat())
    review = dict(review_date_saturday=DAY, review_run_id="run",
                  generated_at_ist=(START+timedelta(minutes=23)).isoformat(),
                  six_weekly_questions=[{}]*6)
    doc = dict(run_metadata=meta, weekly_review=review,
               generated_at_ist=(START+timedelta(minutes=26)).isoformat())
    return doc


def stage(doc):
    raw = {NAMES[1]: json.dumps(doc).encode()}
    return SimpleNamespace(sync_up=Mock(), _daily_snapshot=("target", raw), client=Mock(),
                           _publication_versions={})


@patch("titan.pipeline.withheld_review.preserve")
@patch("titan.pipeline.publication_sync.commit")
class WeeklyPublication(unittest.TestCase):
    def test_weekly_failed_upstream_preserves_only(self, commit, preserve):
        sync = stage(fixture())
        release(sync, "run-weekly", DAY, START, True, False)
        sync.sync_up.assert_called_once()
        preserve.assert_called_once()
        commit.assert_not_called()
        self.assertIsNone(sync._daily_snapshot)

    def test_dated_replay_cannot_replace_a_newer_snapshot(self, commit, preserve):
        sync = stage(fixture())
        self.assertEqual(release(sync, "pipeline-weekly", DAY, START+timedelta(days=7), False, True), 0)
        sync.sync_up.assert_called_once()
        commit.assert_not_called()
        preserve.assert_not_called()
        self.assertIsNone(sync._daily_snapshot)

    def test_weekly_current_handoff_once(self, commit, preserve):
        sync = stage(fixture())
        release(sync, "run-weekly", DAY, START, True, True)
        commit.assert_called_once()
        preserve.assert_not_called()
        self.assertIsNone(sync._daily_snapshot)

    def test_weekly_wrong_date_run_clock_questions(self, commit, preserve):
        for key, value in (("review_date_saturday","2026-01-03"), ("review_run_id","other"),
                           ("generated_at_ist",(START-timedelta(seconds=1)).isoformat()),
                           ("six_weekly_questions",[])):
            doc = fixture()
            doc["weekly_review"][key] = value
            with self.assertRaises(ValueError):
                release(stage(doc), "run-weekly", DAY, START, True, True)
        commit.assert_not_called()
        self.assertEqual(preserve.call_count, 4)

    def test_incomplete_cloud_commit_is_preserved(self, commit, preserve):
        commit.side_effect = OSError()
        with self.assertRaises(OSError):
            release(stage(fixture()), "run-weekly", DAY, START, True, True)
        commit.assert_called_once()
        preserve.assert_called_once()


class WeeklyEvidence(unittest.TestCase):
    def test_timing_not_issuance(self):
        def row(mode, stamp, sid):
            return SimpleNamespace(artifact_basename="TITAN_V3.0_2026-01-09_"+mode+"_"+sid,
                                   durably_frozen=True, json_state=JsonFreezeState.VERIFIED,
                                   json_sha256="a"*64, json_file_id="id",
                                   verified_at_ist="2026-01-09T"+stamp+"+05:30")
        rows = [row("MORNING_SCAN","08:30:00","a"), row("EVENING_DISCOVERY","22:00:01","b"),
                row("POST_MARKET_REVIEW","16:20:00","c"), row("POST_MARKET_REVIEW","16:32:00","d")]
        report = coverage(DAY, rows)
        self.assertFalse(report["forecast_credit"])
        self.assertEqual(report["counts"],dict(NO_VERIFIED_RECORD=15, AMBIGUOUS=1,
                                               FROZEN_BY_CUTOFF=1, FROZEN_LATE=1))
        self.assertEqual(coverage(DAY, rows, [rows[0].artifact_basename])["counts"]["UNVERIFIED"],1)

    def test_outcome_lacks_original_labels(self):
        from titan.pipeline.weekly import V3OutcomeObservation, generate_weekly_strategy_review
        from titan.outcomes.reconcile import OutcomeRecord
        record = OutcomeRecord.model_construct(signal_date="2026-01-09", cohort=CohortType.PRE_OPEN_ISSUED)
        obs = V3OutcomeObservation.model_construct(outcome=record, setup_type=None, confidence=None)
        from titan.pipeline.weekly import _aggregate_window
        empty = _aggregate_window(window_label="Weekly", session_dates=[], observations=[], baselines=None,
                                  recall_reports=None, failures=[], freeze_records=[])
        with patch("titan.pipeline.weekly._aggregate_window", return_value=empty):
            review = generate_weekly_strategy_review(
                review_run_id="run", review_date_saturday=DAY, week_start_date="2026-01-05",
                week_end_date="2026-01-09", all_session_dates=["2026-01-09"], all_observations=[obs],
                all_baselines=None, all_recall_reports=None, all_failures=[], all_freeze_records=[])
        self.assertIn("unknown setup=1", review.six_weekly_questions[1].answer_summary)
        self.assertIn("Event=0", review.six_weekly_questions[1].answer_summary)
