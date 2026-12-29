"""Synthetic recall continuity tests. No issuance, ranking, network or publication."""
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from titan.outcomes.recall import MissedMoverRecallReport, RecallMetricSummary
from titan.pipeline.digest_exporter import _prior_recall, _recall_row, _rolling_recall


DAY = "2025-09-04"
PRIOR = "2025-09-03"


def sample(day, available):
    hits = 0 if available else None
    metric = RecallMetricSummary(label="Synthetic", denominator=1, headline_hits=hits,
                                 expanded_hits=hits, headline_recall_display="0/1" if available else "N/A",
                                 expanded_recall_display="0/1" if available else "N/A")
    return MissedMoverRecallReport(
        session_date=day, eligible_unique_issuers=1, recall_available=available,
        top20_gainers_recall=metric, top20_losers_recall=metric,
        secondary_abs_move_ge_5pct_positive=metric, secondary_abs_move_ge_5pct_negative=metric,
        secondary_rvol20_ge_3_positive=metric, secondary_rvol20_ge_3_negative=metric)


class TestRecallEvidenceRetention(TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root / "summary.json"
        self.stage = self.root / "pipeline-postmarket" / DAY / "recall_report.json"
        self.stage.parent.mkdir(parents=True)
        self.old = _recall_row(sample(PRIOR, True))
        self.earlier = sample(DAY, True)
        self.unavailable = sample(DAY, False)
        self.row = _recall_row(self.earlier)

    def write(self, rows, **kwargs):
        self.path.write_text(json.dumps(dict(rolling_sessions_history=rows, **kwargs)), encoding="utf-8")
        return _prior_recall(self.path)

    def test_same_day_is_preserved_without_awarding_credit(self):
        doc, ref = self.write([self.old, self.row], latest_postmarket_recall=self.earlier.model_dump())
        self.stage.write_text(self.unavailable.model_dump_json(), encoding="utf-8")
        rows, evidence = _rolling_recall(self.root, doc, ref, DAY, self.unavailable, False)
        self.assertEqual(rows, [self.old])
        self.assertEqual(doc["rolling_sessions_history"], [self.old, self.row])
        self.assertFalse(self.unavailable.recall_available)
        self.assertIsNone(self.unavailable.top20_gainers_recall.headline_hits)
        self.assertFalse(evidence["forecast_credit"])
        self.assertFalse(evidence["trade_clearance"])
        retained, = evidence["records"]
        self.assertEqual(retained["observation"], self.row)
        self.assertEqual(retained["source_sha256"], sha256(self.path.read_bytes()).hexdigest())
        self.assertEqual(retained["reason"], "CURRENT_RECALL_UNAVAILABLE")
        saved, digest = self.write(rows, withheld_recall_history=evidence)
        self.assertEqual(_rolling_recall(self.root, saved, digest, DAY, None, False), (rows, evidence))

    def test_latest_only_and_missing_today(self):
        doc, ref = self.write([self.old], latest_postmarket_recall=self.earlier.model_dump())
        rows, evidence = _rolling_recall(self.root, doc, ref, DAY, None, True)
        self.assertEqual(rows, [self.old])
        held, = evidence["records"]
        self.assertEqual(held["source"], "prior_latest_report")
        self.assertEqual(held["observation"], self.row)

    def test_zero_is_preserved_when_available(self):
        doc, ref = self.write([self.old])
        rows, evidence = _rolling_recall(self.root, doc, ref, DAY, self.earlier, False)
        self.assertEqual(rows, [self.row, self.old])
        self.assertEqual(rows[0]["top20_gainers_headline"], "0/1")
        self.assertFalse(evidence["records"])

    def test_standalone_or_legacy_report_never_confers_credit(self):
        self.assertEqual(_prior_recall(self.path), ({}, None))
        doc = self.earlier.model_dump()
        for state, reason in ((True, "UNBOUND_STAGED_REPORT"), (None, "AVAILABILITY_UNVERIFIED")):
            if state is None:
                del doc["recall_available"]
            self.stage.write_text(json.dumps(doc), encoding="utf-8")
            rows, evidence = _rolling_recall(self.root, {}, None, DAY, None, False)
            self.assertEqual(rows, [])
            retained, = evidence["records"]
            self.assertEqual(retained["reason"], reason)
            self.assertEqual(retained["source_sha256"], sha256(self.stage.read_bytes()).hexdigest())

    def test_conflicting_disk_input_cannot_replace_prior(self):
        doc, ref = self.write([self.row])
        changed = self.earlier.model_copy(update={"eligible_unique_issuers": 2})
        self.stage.write_text(changed.model_dump_json(), encoding="utf-8")
        rows, evidence = _rolling_recall(self.root, doc, ref, DAY, None, False)
        self.assertEqual(rows, [self.row])
        self.assertEqual(evidence["records"][0]["reason"], "HISTORY_CONFLICT")

    def test_malformed_prior_remains_unchanged(self):
        for payload in (b"{", b"null", b"{}", b'{"rolling_sessions_history": null}',
                        b'{"rolling_sessions_history": [], "rolling_sessions_history": []}',
                        json.dumps(dict(rolling_sessions_history=[{"session_date": DAY}])).encode(),
                        json.dumps(dict(rolling_sessions_history=[self.old, self.old])).encode()):
            with self.subTest(payload=payload):
                self.path.write_bytes(payload)
                with self.assertRaisesRegex(ValueError, "Prior recall summary held"):
                    _prior_recall(self.path)
                self.assertEqual(self.path.read_bytes(), payload)

    def test_damaged_or_misdated_staged_input_is_held(self):
        for payload in ("{", sample(PRIOR, True).model_dump_json()):
            self.stage.write_text(payload, encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Staged recall history held"):
                _rolling_recall(self.root, {}, None, DAY, self.unavailable, True)

    def test_calendar_reference_never_supplies_performance(self):
        pointer = {"session_date": PRIOR}
        self.path.write_text(json.dumps(dict(latest_postmarket_recall=pointer,
                                             rolling_sessions_history=[pointer, {"session_date": DAY}])))
        prior, digest = _prior_recall(self.path, closed=True)
        rows, evidence = _rolling_recall(self.root, prior, digest, DAY, None, True)
        self.assertEqual(rows, [pointer])
        self.assertFalse(evidence["records"])
        doc, ref = _prior_recall(self.path)
        self.assertEqual(doc["calendar_dates_only"], sorted([PRIOR, DAY]))
        self.assertIsNone(doc["latest_postmarket_recall"])
        self.assertEqual(_rolling_recall(self.root, doc, ref, DAY, None, False)[0], [])
