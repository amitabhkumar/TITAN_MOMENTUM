from io import BytesIO

import pytest
from pypdf import PdfReader

from test_reference_c import _full_nine_routes, _sample_decision
from titan.common.calendar_gate import evaluate_calendar_gate
from titan.render.pdf_delivery import render_titan_report_pdf_bytes, verify_persisted_pdf
from titan.schemas.sop_v3_models import (
    DecisionBucket, Direction, EveningActionStatus, EveningParentStatus, FreezeRecord, JsonFreezeState,
    PendingItem, ReportCompleteness, RunMode, TitanRunReport, UniqueItemAccounting,
)


def _report():
    mode = RunMode.MORNING_SCAN
    first = _sample_decision(inherited_open_warnings=["Check the restriction notice"])
    second = _sample_decision(
        decision_id="DEC-002", event_id="EVT-002", ticker="SECOND",
        direction=Direction.BEARISH, bucket=DecisionBucket.FLAGGED,
    )
    pending = PendingItem(
        pending_id="P-NEWS", decision_id="D-NEWS", event_id="E-NEWS",
        security=second.security, event_summary="Terms await confirmation", public_time="08:05",
        source="BSE", exact_unanswered_question="Which agreement terms are binding?",
        why_it_matters="Terms determine exposure.", next_checkpoint="Review the annexure",
    )
    return TitanRunReport(
        run_id="M01", mode=mode, calendar_gate=evaluate_calendar_gate(mode, "2026-12-08"),
        watermarks=[], routes_coverage=_full_nine_routes(), completeness=ReportCompleteness.PRELIMINARY,
        accounting=UniqueItemAccounting(raw_items=3, unique_items=3, assessed_items=2,
                                        pending_items=1, routine_items=0, candidate_signals_separate=2),
        pending_items=[pending], headline_decisions=[first], flagged_decisions=[second],
        evening_parent_statuses=[EveningParentStatus(
            parent_run_id="EVE01", decision_id=first.decision_id, event_id=first.event_id,
            ticker=first.security.ticker, thesis_status="Unchanged", action_status="Watch",
            inherited_open_warnings=["Confirm price-band restriction"],
        )],
        freeze_record=FreezeRecord(
            artifact_basename="TITAN_V3.0_2026-12-08_MORNING_SCAN_M01",
            json_state=JsonFreezeState.VERIFIED, durably_frozen=True,
        ),
    )


def test_large_pdf_keeps_entire_carry_forward_and_report_after_page_breaks():
    report = _report()
    outstanding = [f"TITAN_V3.0_2026-12-08_MORNING_SCAN_RUN-{i:05}" for i in range(256)]
    long_warnings = [f"Restriction notice annexure {i:04}" for i in range(210)]
    report.evening_parent_statuses[0].inherited_open_warnings = long_warnings
    pdf = render_titan_report_pdf_bytes(report, carry_forward_ids=outstanding)
    pages = PdfReader(BytesIO(pdf)).pages
    assert len(pages) > 3
    text = "".join("".join(page.extract_text().split()) for page in pages)
    assert all(record_id in text for record_id in outstanding)
    parent_header = "ParentRunDecision+EventIDTickerThesis/ActionInheritedOpenWarnings"
    warning_text = text.replace(parent_header, "")
    assert all("".join(warning.split()) in warning_text for warning in long_warnings)
    assert "Whichagreementtermsarebinding?" in text and "DEC-002" in text
    assert verify_persisted_pdf(pdf, report, carry_forward_ids=outstanding) == []


@pytest.mark.parametrize("changed", [
    "version", "bucket", "direction", "warning", "parent status", "parent warning",
    "freeze status", "pending question",
])
def test_readback_rejects_same_run_with_changed_frozen_content(changed):
    report = _report()
    other = report.model_copy(deep=True)
    if changed == "version":
        other.sop_version = "V3.0_Rev2"
    elif changed == "bucket":
        other.headline_decisions, other.flagged_decisions = other.flagged_decisions, other.headline_decisions
    elif changed == "direction":
        other.headline_decisions[0].direction = Direction.BEARISH
        other.flagged_decisions[0].direction = Direction.BULLISH
    elif changed == "warning":
        other.flagged_decisions[0].inherited_open_warnings = other.headline_decisions[0].inherited_open_warnings
        other.headline_decisions[0].inherited_open_warnings = []
    elif changed == "parent status":
        other.evening_parent_statuses[0].action_status = EveningActionStatus.ACTIVE
    elif changed == "parent warning":
        other.evening_parent_statuses[0].inherited_open_warnings = []
    elif changed == "freeze status":
        other.freeze_record.json_state = JsonFreezeState.UNVERIFIED
        other.freeze_record.durably_frozen = False
    else:
        other.pending_items[0].exact_unanswered_question = "Has the restriction ended?"
    pdf = render_titan_report_pdf_bytes(other)
    assert verify_persisted_pdf(pdf, report)


def test_corrupt_page_readback_returns_a_delivery_error():
    assert verify_persisted_pdf(b"%PDF-1.7\nbroken file\n%%EOF", _report())


def test_legacy_pdf_reuse_requires_matching_original_content_and_cannot_bypass_source_hash():
    report = _report()
    report.freeze_record.json_sha256 = "a" * 64
    historical = render_titan_report_pdf_bytes(report, _legacy_template=True)
    assert verify_persisted_pdf(historical, report, legacy=True) == []
    assert verify_persisted_pdf(historical, report)
    wrong = report.model_copy(deep=True)
    wrong.headline_decisions[0].verified_facts = "Different announcement for the same session"
    assert verify_persisted_pdf(historical, wrong, legacy=True)

    current = render_titan_report_pdf_bytes(report)
    assert verify_persisted_pdf(current, report) == []
    wrong.freeze_record.json_sha256 = "b" * 64
    assert verify_persisted_pdf(current, wrong, legacy=True)


def test_rupee_amount_and_indian_issuer_survive_pdf_readback():
    report = _report()
    report.headline_decisions[0].security.issuer_name = "भारत Industries"
    warning = "Confirm whether the ₹25 crore cap applies."
    report.headline_decisions[0].inherited_open_warnings = [warning]
    raw = render_titan_report_pdf_bytes(report)
    text = "".join("".join(page.extract_text().split()) for page in PdfReader(BytesIO(raw)).pages)
    # Minimal local installs can expose exact Unicode code points for absent
    # fonts. The production Chromium image provides FreeSans for these glyphs.
    assert ("भारतIndustries" in text or "[U+092D][U+093E][U+0930][U+0924]Industries" in text)
    assert ("₹25crore" in text or "[U+20B9]25crore" in text)
    assert verify_persisted_pdf(raw, report) == []
