"""SOP V3 Rev 1 safeguards at research, export and persistence boundaries."""
from datetime import datetime
import json

import pytest

from test_reference_c import _sample_decision
from titan.freeze.freezer import LocalFilesystemStorage, freeze_and_verify_report
from titan.ingest.nse_access import reconciled_record_to_access_status
from titan.pipeline.digest_exporter import _access_label_str
from titan.pipeline.discovery import run_discovery_triage
from titan.pipeline.staged_loader import load_staged_session_data
from titan.pipeline.weekly import PreCutoffBaselineCandidate, build_same_cutoff_rvol20_baseline
from titan.schemas.research import InheritedRejection
from titan.schemas.sop_v3_models import AccessLabel, AccessStatus, AssessedDecision, DecisionBucket
from tests.test_pdf_render_regressions import _report


@pytest.mark.parametrize("bucket", [DecisionBucket.HEADLINE, DecisionBucket.FLAGGED])
def test_ranked_access_warning_and_no_permission(bucket):
    raw = _sample_decision(bucket=bucket).model_dump()
    raw["access_status"] = dict(label="No known special constraint", checks_complete=False, permission_claim=True)
    record = AssessedDecision.model_validate(raw)
    assert _access_label_str(record.access_status) == "Unknown"
    assert not record.access_status.permission_claim
    assert any("Access Unknown" in s for s in record.inherited_open_warnings)
    raw["access_status"] = dict(label="Unavailable", checks_complete=True)
    with pytest.raises(ValueError, match="Unavailable"):
        AssessedDecision.model_validate(raw)


def test_access_exact_cash_scope_and_unknown():
    assert {s.value for s in AccessLabel} == {"Unknown", "Constrained", "Unavailable", "No known special constraint"}
    assert _access_label_str(AccessStatus(label="Unknown", checks_complete=True)) == "Unknown"
    row = dict(trading_access="Blocked", series="EQ", fno_ban_only=True)
    assert reconciled_record_to_access_status(row).label == "Unknown"
    row.update(master_snapshot={"blockers": ["MASTER_NORMAL_MARKET_SUSPENDED"]})
    assert reconciled_record_to_access_status(row).label == "Unavailable"
    row = dict(trading_access="Unknown", checks_complete=True, band_effective_status="ROW_MATCH_VERIFIED",
               master_snapshot={"symbol": "A"}, band_snapshot_status="OK", target_date="2026-12-15", series="EQ")
    assert reconciled_record_to_access_status(row).label == "Unknown"
    row.update(trading_access="Permitted", checks_complete=False)
    assert reconciled_record_to_access_status(row).label == "Unknown"


@pytest.mark.parametrize("reason", ["No available slots", "Capacity reached", "Overflow"])
def test_capacity_cannot_be_frozen_as_rejection(tmp_path, reason):
    report = _report()
    report.rejected_thesis_items = [_sample_decision(bucket=DecisionBucket.REJECTED_THESIS,
                                                     rejection_reason=reason, decision_id="Other")]
    card = report.rejected_thesis_items[0]
    card.invalidated_premise = "Management signed a binding contract"
    card.rejection_evidence_ids = ["annexure.1"]
    with pytest.raises(ValueError, match="capacity"):
        freeze_and_verify_report(report, storage=LocalFilesystemStorage(tmp_path))
    assert not list(tmp_path.iterdir())


def test_distinct_rejected_premise_needs_evidence():
    item = dict(parent=dict(ledger_id="ledger.1", decision_id="dec.17"), event_ids=["event.6"],
                rejection=dict(reason_code="Contradicted premise", premise="Award is binding",
                               why_invalid_or_unsupported="Exchange correction states non-binding",
                               evidence_ids=["correction.7"]))
    assert InheritedRejection.model_validate(item).model_dump() == item
    item["rejection"]["evidence_ids"] = []
    with pytest.raises(ValueError, match="evidence"):
        InheritedRejection.model_validate(item)


@pytest.mark.parametrize("side", [1, -1])
def test_same_cutoff_breaks_ties_by_reported_turnover_and_identifier(side):
    rows = [PreCutoffBaselineCandidate(ticker=f"A{i}", issuer_name="Issuer", isin=f"INE{i:03d}A01018",
            exchange="NSE", series="EQ", prior_return_pct=side*i, rvol20=vol, reported_turnover_inr=turnover)
            for i, vol, turnover in [(2, 3, 200), (1, 3, 200), (5, 3, None), (4, 4, 50), (3, 3, 100)]]
    stamp = "2026-12-15T08:30:00+05:30"
    for order in (rows, rows[::-1]):
        saved = build_same_cutoff_rvol20_baseline(session_date="2026-12-15", cutoff_time_ist=stamp,
                                                  created_at_ist=stamp, candidates=order)
        assert [r.ticker for r in saved.top5_positive + saved.top5_negative] == ["A4", "A1", "A2", "A3", "A5"]


def test_late_deal_is_excluded_and_retrieval_is_completion(tmp_path):
    from hashlib import sha256
    day = "2026-12-14"
    folder = tmp_path / "ingest-eod" / day / "nse_deals"
    folder.mkdir(parents=True)
    raw = (b"Date,Symbol,Security Name,Client Name,Buy / Sell,Quantity Traded,Trade Price / Wght. Avg. Price,Remarks\n"
           b"14-DEC-2026,EX,Example Ltd,Fund A,SELL,1000,58.25,-\n")
    (folder / "bulk_deals_14122026.csv").write_bytes(raw)
    proof = dict(dataset="bulk_deals", requested_date=day, sha256=sha256(raw).hexdigest(),
                 attempt_started_utc=day+"T13:00:00+00:00", retrieval_time_utc=day+"T13:01:04+00:00")
    (folder / "manifest.json").write_text(json.dumps(dict(datasets=[proof], finished_at=day+"T13:01:05+00:00")))

    def load(time):
        return load_staged_session_data(staging_root=tmp_path, ingest_job="ingest-eod", session_date=day,
                                        disclosure_cutoff=datetime.fromisoformat(day+"T"+time+"+00:00"))

    assert not load("13:01:03").nse_deals
    report = run_discovery_triage(load("13:02:00"), session_date=day, run_id="test")
    [p] = report.pending_items
    assert p.provenance.retrieved_at.isoformat() == proof["retrieval_time_utc"]
    assert p.direction == "Pending" and p.deal.side == "SELL" and p.deal.value_inr == "58250.00"
    assert p.security.isin is None and p.security.identity_state == "Unresolved"
