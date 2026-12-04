from __future__ import annotations

from pathlib import Path
import pytest
from pydantic import ValidationError

from titan.cli import main as cli_main
from titan.common.calendar_gate import evaluate_calendar_gate, mark_completed
from titan.features.market_metrics import (
    DailyOhlcvBar,
    compute_signal_day_metrics,
)
from titan.features.restrictions import (
    circuit_print_proves_fill,
    evaluate_access_restrictions,
)
from titan.features.universe import (
    UnverifiedLead,
    UniverseRegistry,
    compute_release_lineage_id,
)
from titan.freeze.freezer import (
    LocalFilesystemStorage,
    freeze_and_verify_report,
)
from titan.ingest.coverage import (
    NineRouteCoverageBuilder,
    determine_report_completeness,
)
from titan.ledger.watermarks import WatermarkLedger, deduplicate_records
from titan.outcomes.failures import (
    FailureLedger,
    classify_directional_miss,
    classify_missed_mover,
)
from titan.outcomes.recall import (
    MarketMoverEntry,
    evaluate_missed_mover_recall,
)
from titan.outcomes.reconcile import (
    ActualTradeMetrics,
    DirectionalVerdict,
    HorizonStatus,
    OutcomeLedger,
    reconcile_decision_outcome,
    summarize_cohort_performance,
)
from titan.pipeline.morning import (
    MorningAdditionRecord,
    PreOpenObservation,
    merge_inherited_warnings,
    reconcile_evening_continuity,
    resolve_parent_evening_run,
)
from titan.pipeline.weekly import (
    PreCutoffBaselineCandidate,
    V3OutcomeObservation,
    build_same_cutoff_rvol20_baseline,
    generate_weekly_strategy_review,
)
from titan.render.pdf_delivery import (
    LocalPdfStorage,
    deliver_and_verify_pdf,
    extract_carry_forward_deliveries,
)
from titan.schemas.sop_v3_models import (
    AccessLabel,
    AccessStatus,
    AssessedDecision,
    CohortType,
    ConfidenceLevel,
    DecisionBucket,
    Direction,
    EveningActionStatus,
    EveningParentStatus,
    EveningThesisStatus,
    ExtensionReview,
    FreezeRecord,
    JsonFreezeState,
    MarketAndSectorContext,
    MaterialityLevel,
    MorningAdditionClass,
    PdfDeliveryState,
    PeerReturnWindow,
    PendingItem,
    PriceQuality,
    ReportCompleteness,
    RouteStatus,
    RoutineItem,
    RunMode,
    SOP_VERSION_LOCK,
    ScheduledEventStatus,
    SecurityIdentifier,
    SetupType,
    SurpriseStatus,
    TitanRunReport,
    UNREVIEWED_CALL_EXACT_STRING,
    UniqueItemAccounting,
)


def _sample_decision(
    *,
    decision_id: str = "DEC-001",
    event_id: str = "EVT-001",
    ticker: str = "ACME",
    isin: str = "INE100A01010",
    bucket: DecisionBucket = DecisionBucket.HEADLINE,
    direction: Direction = Direction.BULLISH,
    cohort: CohortType = CohortType.PRE_OPEN_ISSUED,
    anchor_price_q: float | None = None,
    rejection_reason: str = "",
    inherited_open_warnings: list[str] | None = None,
    prior_rise_pct: float = 1.5,
    extension_assessment: str = "",
    scheduled_event: ScheduledEventStatus | None = None,
) -> AssessedDecision:
    return AssessedDecision(
        decision_id=decision_id,
        event_id=event_id,
        lineage_id=compute_release_lineage_id(
            isin=isin, event_date="2026-12-04", normalized_subject=f"Filing {event_id}"
        ),
        security=SecurityIdentifier(
            issuer_name=f"{ticker} Industries Ltd",
            exchange="NSE",
            ticker=ticker,
            series="EQ",
            isin=isin,
        ),
        bucket=bucket,
        setup_type=SetupType.EVENT,
        direction=direction,
        verified_facts="Verified NSE/BSE corporate filing with disclosed contract value.",
        public_timing="2026-12-03T19:15:00+05:30",
        economic_flow_mechanism="Order execution expands FY26 revenue visibility and operating leverage.",
        prior_price_response="Closed +1.5% on normal volume prior to filing.",
        strongest_opposing_case="Working-capital intensity and execution timeline risk.",
        unresolved_evidence="Margin guidance on upcoming analyst call.",
        materiality_level=MaterialityLevel.HIGH,
        materiality_denominator="16.5% of trailing 12M consolidated revenue",
        surprise_status=SurpriseStatus.CONFIRMED,
        market_sector_context=MarketAndSectorContext(
            nifty50_ret_1d_pct=0.35,
            midcap_index_name="NIFTY MIDCAP 150",
            midcap_ret_1d_pct=0.52,
            smallcap_index_name="NIFTY SMALLCAP 250",
            smallcap_ret_1d_pct=0.41,
            breadth_summary="1480 advances / 860 declines",
            volatility_summary="India VIX 13.1 (-2.1%)",
            sector_name="Capital Goods",
            sector_ret_1d_pct=0.70,
            sector_ret_3d_pct=1.40,
            sector_ret_5d_pct=2.10,
            sector_ret_20d_pct=5.40,
            peers=[
                PeerReturnWindow(
                    peer_ticker="PEER_A",
                    status="Available",
                    ret_1d_pct=0.4,
                    ret_3d_pct=1.1,
                    ret_5d_pct=1.8,
                    ret_20d_pct=4.9,
                ),
                PeerReturnWindow(peer_ticker="PEER_B", status="Missing"),
            ],
            company_vs_sector_explanation="Idiosyncratic order win outpaces sector peers.",
        ),
        scheduled_event=scheduled_event,
        extension_review=ExtensionReview(
            prior_rise_pct=prior_rise_pct,
            extension_assessment=extension_assessment,
        ),
        access_status=AccessStatus(
            label=AccessLabel.NO_KNOWN_CONSTRAINT,
            price_band="20%",
            instrument_scope="CASH_EQUITY",
        ),
        confidence=ConfidenceLevel.HIGH,
        confidence_reason="Primary exchange filing with concrete revenue denominator.",
        ranking_tradeoff_and_displacement="Selected ahead of lower-materiality momentum setups.",
        rejection_reason=rejection_reason,
        inherited_open_warnings=inherited_open_warnings or [],
        cohort=cohort,
        anchor_price_q=anchor_price_q,
    )


def _full_nine_routes(window: str = "2026-12-04T22:00:00+05:30"):
    builder = NineRouteCoverageBuilder(default_window=window)
    for rid in range(1, 10):
        builder.record_route(rid, status=RouteStatus.DONE, source=f"Verified Source Route {rid}")
    return builder.build_matrix()


# ==============================================================================
# Reference C — Scenario 1: Control Plane, Calendar Gate & Fail-Closed Watermarks
# ==============================================================================
def test_ref_c_01_control_plane_calendar_and_watermarks(tmp_path: Path) -> None:
    assert SOP_VERSION_LOCK == "V3.0_Rev1"

    # Special session without verified trigger must fail closed (SOP-02)
    with pytest.raises(ValidationError):
        evaluate_calendar_gate(
            RunMode.SPECIAL_SESSION,
            "2026-12-06",
            is_special_session=True,
            special_session_trigger_verified=False,
        )

    # Verified special session succeeds and tracks start != completion time
    gate = mark_completed(
        evaluate_calendar_gate(
            RunMode.SPECIAL_SESSION,
            "2026-12-06",
            is_special_session=True,
            special_session_trigger_verified=True,
        )
    )
    assert gate.is_trading_day is True
    assert gate.completion_time_ist is not None

    # Watermark advances on Done and strictly retains older timestamp on Unavailable (SOP-03)
    wl = WatermarkLedger(tmp_path / "watermarks.jsonl")
    w_ok = wl.record_attempt(
        "NSE_ANNOUNCEMENTS",
        status=RouteStatus.DONE,
        new_covered_through_ist="2026-12-04T21:20:00+05:30",
        overlap_minutes=30,
    )
    w_fail = wl.record_attempt(
        "NSE_ANNOUNCEMENTS",
        status=RouteStatus.UNAVAILABLE,
        attempted_at_ist="2026-12-05T08:05:00+05:30",
    )
    assert w_fail.last_successful_coverage == w_ok.last_successful_coverage

    unique_rows, dups = deduplicate_records([{"id": "A"}, {"id": "A"}, {"id": "B"}], lambda x: x["id"])
    assert len(unique_rows) == 2 and dups == 1


# ==============================================================================
# Reference C — Scenario 2: 9-Route Discovery Matrix & Completeness Gate
# ==============================================================================
def test_ref_c_02_nine_route_coverage_and_preliminary_gate() -> None:
    b = NineRouteCoverageBuilder(default_window="2026-12-04T22:00:00+05:30")
    for rid in range(1, 9):
        b.record_route(rid, status=RouteStatus.DONE, source="Verified Feed")
    # Route 9 omitted -> defaults fail-closed to Unavailable -> PRELIMINARY
    matrix_partial = b.build_matrix()
    assert len(matrix_partial) == 9
    assert matrix_partial[-1].status == RouteStatus.UNAVAILABLE
    assert determine_report_completeness(matrix_partial, []) == ReportCompleteness.PRELIMINARY

    # All 9 Done + consequential pending item -> still PRELIMINARY
    b.record_route(9, status=RouteStatus.DONE, source="REG1 Feed")
    matrix_all_done = b.build_matrix()
    pend = PendingItem(
        pending_id="P-01",
        decision_id="DEC-P1",
        event_id="EVT-P1",
        security=SecurityIdentifier(
            issuer_name="Pending Ltd", exchange="NSE", ticker="PEND", series="EQ", isin="INE200A01010"
        ),
        event_summary="Board outcome filed without annexure",
        public_time="2026-12-04T21:10:00+05:30",
        source="NSE Filings",
        exact_unanswered_question="What is the exact preferential issue price and allottee list?",
        why_it_matters="Determines equity dilution %",
        next_checkpoint="08:05 IST morning scan",
        is_consequential=True,
    )
    assert determine_report_completeness(matrix_all_done, [pend]) == ReportCompleteness.PRELIMINARY
    assert determine_report_completeness(matrix_all_done, []) == ReportCompleteness.COMPLETE


# ==============================================================================
# Reference C — Scenario 3: Universe Preservation, Price Separation & Accounting
# ==============================================================================
def test_ref_c_03_universe_preservation_and_unique_item_accounting() -> None:
    reg = UniverseRegistry()
    # Cross-listed ordinary equity preserves distinct NSE and BSE prices
    reg.register_listing(
        issuer_name="Dual Listed Ltd",
        exchange="NSE",
        ticker="DUAL",
        series="EQ",
        isin="INE300A01010",
        has_nse_listing=True,
        has_bse_listing=True,
        close_price=250.0,
    )
    reg.register_listing(
        issuer_name="Dual Listed Ltd",
        exchange="BSE",
        ticker="500300",
        series="A",
        isin="INE300A01010",
        has_nse_listing=True,
        has_bse_listing=True,
        close_price=251.5,
    )
    # SME, RecentListing (<20 sessions), BSEOnly, and Restricted are all preserved
    sme = reg.register_listing(
        issuer_name="SME Tech Ltd",
        exchange="NSE",
        ticker="SMETECH",
        series="SM",
        isin="INE301A01010",
        has_nse_listing=True,
        has_bse_listing=False,
    )
    ipo = reg.register_listing(
        issuer_name="Recent IPO Ltd",
        exchange="NSE",
        ticker="NEWIPO",
        series="EQ",
        isin="INE302A01010",
        has_nse_listing=True,
        has_bse_listing=False,
        sessions_listed=6,
    )
    bse_only = reg.register_listing(
        issuer_name="BSE Only Corp",
        exchange="BSE",
        ticker="512345",
        series="B",
        isin="INE303A01010",
        has_nse_listing=False,
        has_bse_listing=True,
    )
    restricted = reg.register_listing(
        issuer_name="TFT Corp",
        exchange="NSE",
        ticker="TFTCORP",
        series="BE",
        isin="INE304A01010",
        has_nse_listing=True,
        has_bse_listing=False,
    )
    # Non-ordinary ETF (INF*) excluded
    etf = reg.register_listing(
        issuer_name="Nifty ETF",
        exchange="NSE",
        ticker="NIFTYBEES",
        series="EQ",
        isin="INF204KB14I2",
        has_nse_listing=True,
        has_bse_listing=False,
    )

    assert reg.unique_issuer_count() == 5
    assert reg.get_exchange_record("INE300A01010", "NSE").close_price == 250.0
    assert reg.get_exchange_record("INE300A01010", "BSE").close_price == 251.5
    assert sme is not None and sme.security.segment == "SME"
    assert ipo is not None and ipo.security.segment == "RecentListing"
    assert bse_only is not None and bse_only.security.segment == "BSEOnly"
    assert restricted is not None and restricted.security.segment == "Restricted"
    assert etf is None

    # Prior AI/user observation marked strictly as unverified lead
    lead = UnverifiedLead(
        lead_id="L-1",
        lead_origin="PriorAIReport",
        isin="INE300A01010",
        summary="Prior report mentioned capex",
    )
    assert lead.requires_primary_verification is True
    assert lead.is_independent_market_evidence is False

    # Unique-item accounting invariant (SOP-06)
    with pytest.raises(ValidationError):
        UniqueItemAccounting(
            raw_items=20,
            unique_items=15,
            routine_items=10,
            assessed_items=3,
            pending_items=1,  # 10 + 3 + 1 = 14 != 15
            candidate_signals_separate=2,
        )


# ==============================================================================
# Reference C — Scenario 4: Triage, Extension >=5% Review & Unreviewed Call String
# ==============================================================================
def test_ref_c_04_triage_extension_review_and_scheduled_events() -> None:
    # Routine item requires specific non-empty reason (SOP-07)
    with pytest.raises(ValidationError):
        RoutineItem(
            item_id="R-1",
            lineage_id="LIN-1",
            security=SecurityIdentifier(
                issuer_name="Routine Ltd", exchange="NSE", ticker="ROUT", series="EQ", isin="INE400A01010"
            ),
            headline="Trading window closure notice",
            specific_routine_reason="   ",
        )

    # Prior rise >= 5% without extension_assessment fails validation (SOP-08)
    with pytest.raises(ValidationError):
        _sample_decision(prior_rise_pct=6.4, extension_assessment="")

    # Prior rise >= 5% with explicit extension_assessment succeeds (never auto-rejected)
    sched = ScheduledEventStatus(
        event_type="Earnings Concall",
        scheduled_time_ist="2026-12-04T17:30:00+05:30",
        status="UnreviewedPassed",
        commentary_summary="Attempting to guess commentary",
    )
    assert sched.commentary_summary == UNREVIEWED_CALL_EXACT_STRING

    card = _sample_decision(
        prior_rise_pct=6.4,
        extension_assessment="Prior +6.4% rise reflected sector beta; fresh order win adds incremental earnings surprise.",
        scheduled_event=sched,
    )
    assert card.extension_review.requires_extension_review is True
    assert card.scheduled_event is not None
    assert card.scheduled_event.commentary_summary == UNREVIEWED_CALL_EXACT_STRING


# ==============================================================================
# Reference C — Scenario 5: Access Labels, ASM != Ban, TFT & F&O Ban Isolation
# ==============================================================================
def test_ref_c_05_access_and_restriction_rules() -> None:
    assert circuit_print_proves_fill() is False

    # Unverified notice feed -> Unknown
    acc_unknown = evaluate_access_restrictions(
        exchange="NSE", series="EQ", notice_feed_verified=False
    )
    assert acc_unknown.label == AccessLabel.UNKNOWN

    # ASM Stage I + BE series -> Constrained (never auto-ban) + TFT gross delivery
    acc_asm_tft = evaluate_access_restrictions(
        exchange="NSE", series="BE", asm_stage="Stage I", price_band="5%"
    )
    assert acc_asm_tft.label == AccessLabel.CONSTRAINED
    assert acc_asm_tft.tft_gross_delivery is True

    # F&O ban (fo_secban) on cash equity -> No known special constraint (cash equity unblocked)
    acc_fno_cash = evaluate_access_restrictions(
        exchange="NSE", series="EQ", instrument_scope="CASH_EQUITY", in_fno_ban=True, price_band="10%"
    )
    assert acc_fno_cash.label == AccessLabel.NO_KNOWN_CONSTRAINT
    assert acc_fno_cash.fno_ban_only is True

    # Circuit-locked -> Unavailable
    acc_circuit = evaluate_access_restrictions(
        exchange="BSE", series="B", circuit_locked=True, price_band="20%"
    )
    assert acc_circuit.label == AccessLabel.UNAVAILABLE
    assert acc_circuit.circuit_locked is True


# ==============================================================================
# Reference C — Scenario 6: Placement Caps & Decision ID + Event ID Card Separation
# ==============================================================================
def test_ref_c_06_placement_caps_and_id_separation() -> None:
    gate = mark_completed(evaluate_calendar_gate(RunMode.EVENING_DISCOVERY, "2026-12-04"))
    routes = _full_nine_routes()

    # > 5 Headline decisions rejected (SOP-12)
    six_headlines = [
        _sample_decision(
            decision_id=f"DEC-{i}",
            event_id=f"EVT-{i}",
            ticker=f"T{i}",
            isin=f"INE50{i}A01010",
        )
        for i in range(6)
    ]
    with pytest.raises(ValidationError):
        TitanRunReport(
            run_id="RUN-CAP",
            mode=RunMode.EVENING_DISCOVERY,
            calendar_gate=gate,
            watermarks=[],
            routes_coverage=routes,
            completeness=ReportCompleteness.COMPLETE,
            accounting=UniqueItemAccounting(
                raw_items=6,
                unique_items=6,
                routine_items=0,
                assessed_items=6,
                pending_items=0,
                candidate_signals_separate=6,
            ),
            headline_decisions=six_headlines,
            freeze_record=FreezeRecord(
                artifact_basename="TITAN_V3.0_2026-12-04_EVENING_DISCOVERY_RUN-CAP",
                json_state=JsonFreezeState.UNVERIFIED,
                durably_frozen=False,
            ),
        )

    # Same ticker with distinct (Decision ID, Event ID) in Headline and RejectedThesis coexists cleanly
    selected_card = _sample_decision(
        decision_id="DEC-SEL", event_id="EVT-ORDER", ticker="DUALEVENT", bucket=DecisionBucket.HEADLINE
    )
    rejected_card = _sample_decision(
        decision_id="DEC-REJ",
        event_id="EVT-RUMOR",
        ticker="DUALEVENT",
        bucket=DecisionBucket.REJECTED_THESIS,
        rejection_reason="Unconfirmed media rumor without exchange corroboration.",
    )
    flagged_uncertain = _sample_decision(
        decision_id="DEC-FLG",
        event_id="EVT-MIXED",
        ticker="MIXEDCO",
        isin="INE599A01010",
        bucket=DecisionBucket.FLAGGED,
        direction=Direction.UNCERTAIN,
    )
    rep = TitanRunReport(
        run_id="RUN-OK",
        mode=RunMode.EVENING_DISCOVERY,
        calendar_gate=gate,
        watermarks=[],
        routes_coverage=routes,
        completeness=ReportCompleteness.COMPLETE,
        accounting=UniqueItemAccounting(
            raw_items=3,
            unique_items=3,
            routine_items=0,
            assessed_items=3,
            pending_items=0,
            candidate_signals_separate=2,
        ),
        headline_decisions=[selected_card],
        flagged_decisions=[flagged_uncertain],
        rejected_thesis_items=[rejected_card],
        freeze_record=FreezeRecord(
            artifact_basename="TITAN_V3.0_2026-12-04_EVENING_DISCOVERY_RUN-OK",
            json_state=JsonFreezeState.UNVERIFIED,
            durably_frozen=False,
        ),
    )
    assert len(rep.headline_decisions) == 1
    assert len(rep.rejected_thesis_items) == 1


# ==============================================================================
# Reference C — Scenario 7: Morning Continuity & Non-Erasable Open Warnings
# ==============================================================================
def test_ref_c_07_morning_continuity_and_warning_inheritance() -> None:
    # Missing parent evening run detected
    missing_res = resolve_parent_evening_run(expected_parent_date="2026-12-03", candidate_reports=[])
    assert missing_res.found is False

    # Cancel strictly requires Contradicted (SOP-13)
    with pytest.raises(ValidationError):
        EveningParentStatus(
            parent_run_id="EV01",
            decision_id="DEC-001",
            event_id="EVT-001",
            ticker="ACME",
            thesis_status=EveningThesisStatus.WEAKER,
            action_status=EveningActionStatus.CANCEL,
        )

    # Empty morning warnings array can never erase inherited parent open warnings
    ev_card = _sample_decision(
        decision_id="DEC-001",
        event_id="EVT-001",
        inherited_open_warnings=["ASM Stage I", UNREVIEWED_CALL_EXACT_STRING],
    )
    parent_rep = TitanRunReport(
        run_id="EV01",
        mode=RunMode.EVENING_DISCOVERY,
        calendar_gate=mark_completed(evaluate_calendar_gate(RunMode.EVENING_DISCOVERY, "2026-12-04")),
        watermarks=[],
        routes_coverage=_full_nine_routes(),
        completeness=ReportCompleteness.COMPLETE,
        accounting=UniqueItemAccounting(
            raw_items=1,
            unique_items=1,
            routine_items=0,
            assessed_items=1,
            pending_items=0,
            candidate_signals_separate=1,
        ),
        headline_decisions=[ev_card],
        freeze_record=FreezeRecord(
            artifact_basename="TITAN_V3.0_2026-12-04_EVENING_DISCOVERY_EV01",
            json_state=JsonFreezeState.VERIFIED,
            durably_frozen=True,
        ),
    )

    morning_card = _sample_decision(
        decision_id="DEC-001",
        event_id="EVT-001",
        inherited_open_warnings=[],  # Empty in morning draft
    )
    ev_review = EveningParentStatus(
        parent_run_id="EV01",
        decision_id="DEC-001",
        event_id="EVT-001",
        ticker="ACME",
        thesis_status=EveningThesisStatus.UNCHANGED,
        action_status=EveningActionStatus.ACTIVE,
        inherited_open_warnings=[],
    )
    enriched_reviews, enriched_cards = reconcile_evening_continuity(
        parent_report=parent_rep,
        evening_reviews=[ev_review],
        morning_decisions=[morning_card],
    )
    assert enriched_reviews[0].inherited_open_warnings == ["ASM Stage I", UNREVIEWED_CALL_EXACT_STRING]
    assert enriched_cards[0].inherited_open_warnings == ["ASM Stage I", UNREVIEWED_CALL_EXACT_STRING]
    assert merge_inherited_warnings(["Warn A"], []) == ["Warn A"]

    # 08:30 IST cutoff enforces no observed Indian pre-open; Late call gets zero pre-issuance credit
    po = PreOpenObservation(cutoff_time_ist="2026-12-05T08:30:00+05:30", pre_open_observed=False)
    assert po.pre_open_observed is False

    with pytest.raises(ValidationError):
        MorningAdditionRecord(
            decision_id="DEC-LATE",
            event_id="EVT-LATE",
            ticker="LATECO",
            addition_class=MorningAdditionClass.GENUINELY_NEW,
            issued_at_ist="2026-12-05T09:45:00+05:30",
            cohort=CohortType.LATE,
            pre_issuance_credit_allowed=True,
        )


# ==============================================================================
# Reference C — Scenario 8: Durable JSON Freeze Readback & Mandatory PDF Delivery
# ==============================================================================
def test_ref_c_08_freeze_readback_and_mandatory_pdf_delivery(tmp_path: Path) -> None:
    holiday_gate = mark_completed(evaluate_calendar_gate(RunMode.EVENING_DISCOVERY, "2026-12-06"))
    assert holiday_gate.is_trading_day is False

    rep = TitanRunReport(
        run_id="HOL01",
        mode=RunMode.EVENING_DISCOVERY,
        calendar_gate=holiday_gate,
        watermarks=[],
        routes_coverage=_full_nine_routes("2026-12-06T22:00:00+05:30"),
        completeness=ReportCompleteness.COMPLETE,
        accounting=UniqueItemAccounting(
            raw_items=0,
            unique_items=0,
            routine_items=0,
            assessed_items=0,
            pending_items=0,
            candidate_signals_separate=0,
        ),
        freeze_record=FreezeRecord(
            artifact_basename="TITAN_V3.0_2026-12-06_EVENING_DISCOVERY_HOL01",
            json_state=JsonFreezeState.UNVERIFIED,
            durably_frozen=False,
        ),
    )

    frozen_rep, freeze_res = freeze_and_verify_report(
        rep, storage=LocalFilesystemStorage(tmp_path / "frozen")
    )
    assert freeze_res.durably_frozen is True
    assert freeze_res.json_state == JsonFreezeState.VERIFIED

    # Mandatory PDF generated even on non-trading holiday with 0 selections
    linked_rep, pdf_res = deliver_and_verify_pdf(
        frozen_rep, storage=LocalPdfStorage(tmp_path / "pdf")
    )
    assert pdf_res.pdf_state == PdfDeliveryState.LINKED
    assert linked_rep.freeze_record.pdf_link.startswith("file://")

    # Failed PDF delivery sets PDF NOT DELIVERED and carries record ID into next run
    class BrokenLinkPdfStore(LocalPdfStorage):
        def write_pdf_bytes(self, filename: str, data: bytes) -> tuple[str, str]:
            fid, _ = super().write_pdf_bytes(filename, data)
            return fid, ""

    failed_rep, fail_res = deliver_and_verify_pdf(
        frozen_rep, storage=BrokenLinkPdfStore(tmp_path / "pdf_fail")
    )
    assert fail_res.pdf_state == PdfDeliveryState.FAILED
    assert "PDF NOT DELIVERED" in fail_res.status_banner
    assert extract_carry_forward_deliveries([failed_rep]) == [
        "TITAN_V3.0_2026-12-06_EVENING_DISCOVERY_HOL01"
    ]


# ==============================================================================
# Reference C — Scenario 9: Cohort Separation, Reference A Math, H1-H5 & Revisions
# ==============================================================================
def test_ref_c_09_cohort_isolation_reference_a_and_append_only_ledger(tmp_path: Path) -> None:
    # Bad OHLC quarantined without crashing; RVOL20 < 20 prior sessions -> Unavailable
    bad_m = compute_signal_day_metrics(
        DailyOhlcvBar(session_date="2026-12-04", open=100, high=102, low=101, close=101, volume=1000),
        [],
    )
    assert bad_m.validation.is_quarantined is True

    short_hist = [
        DailyOhlcvBar(session_date=f"2026-11-{d:02d}", open=100, high=101, low=99, close=100, volume=1000)
        for d in range(1, 10)
    ]
    ipo_m = compute_signal_day_metrics(
        DailyOhlcvBar(session_date="2026-12-04", open=100, high=105, low=99, close=104, volume=2000),
        short_hist,
    )
    assert ipo_m.rvol20 is None and "Unavailable" in ipo_m.rvol20_status

    # Daily OHLC alone cannot validate an executed actual trade without verified fill proof
    with pytest.raises(ValidationError):
        ActualTradeMetrics(
            trade_executed=True,
            verified_fill_proof=False,
            entry_price=100.0,
            exit_price=105.0,
            position_sizing="1R",
            brokerage_and_costs=20.0,
            taxes_amount=15.0,
            slippage_pct=0.05,
            borrow_verified=True,
        )

    pre_card = _sample_decision(decision_id="D-PRE", event_id="E-PRE", cohort=CohortType.PRE_OPEN_ISSUED)
    late_card = _sample_decision(
        decision_id="D-LATE", event_id="E-LATE", cohort=CohortType.LATE, anchor_price_q=104.0
    )
    sig_bar = DailyOhlcvBar(session_date="2026-12-04", open=101, high=106, low=100.5, close=105, volume=50000)
    h1_bar = DailyOhlcvBar(session_date="2026-12-07", open=105, high=108, low=104.5, close=107, volume=45000)

    out_pre_r1 = reconcile_decision_outcome(
        decision=pre_card,
        run_id="POST01",
        signal_date="2026-12-04",
        prev_close=100.0,
        signal_bar=sig_bar,
        price_quality=PriceQuality.PROVISIONAL,
        subsequent_bars=[h1_bar],
    )
    assert out_pre_r1.follow_through["H1"].status == HorizonStatus.FINAL
    assert out_pre_r1.follow_through["H2"].status == HorizonStatus.PENDING

    out_pre_r2 = reconcile_decision_outcome(
        decision=pre_card,
        run_id="POST01",
        signal_date="2026-12-04",
        prev_close=100.0,
        signal_bar=sig_bar,
        price_quality=PriceQuality.FINAL,
        subsequent_bars=[h1_bar],
        revision=2,
        supersedes_outcome_id=out_pre_r1.outcome_id,
        correction_reason="Official NSE EOD bhavcopy replaced provisional close",
    )
    out_late = reconcile_decision_outcome(
        decision=late_card,
        run_id="POST01",
        signal_date="2026-12-04",
        prev_close=100.0,
        signal_bar=sig_bar,
        price_quality=PriceQuality.FINAL,
    )
    assert pytest.approx(out_late.daily_repricing.signed_return_pct or 0.0, rel=1e-3) == (105.0 - 104.0) / 104.0 * 100.0

    ledger = OutcomeLedger(tmp_path / "outcomes.jsonl")
    ledger.append_record(out_pre_r1)
    ledger.append_record(out_pre_r2)
    ledger.append_record(out_late)
    assert len(ledger.load_all_records()) == 3
    assert len(ledger.load_latest_by_decision_event()) == 2

    cohort_summary = summarize_cohort_performance([out_pre_r2, out_late])
    assert cohort_summary[CohortType.PRE_OPEN_ISSUED]["directional_scored"] == 1
    assert cohort_summary[CohortType.LATE]["directional_scored"] == 1
    assert cohort_summary[CohortType.FROZEN_UNISSUED]["directional_scored"] == 0


# ==============================================================================
# Reference C — Scenario 10: Top-20 Recall, 9 Failure Categories, Weekly & CLI
# ==============================================================================
def test_ref_c_10_recall_failures_weekly_governance_and_cli(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    entries = [
        MarketMoverEntry(
            issuer_name="Win Co",
            exchange="NSE",
            ticker="WINCO",
            series="EQ",
            isin="INE701A01010",
            prev_close=100.0,
            signal_bar=DailyOhlcvBar(session_date="2026-12-04", open=102, high=110, low=101, close=109, volume=50000),
            rvol20=4.5,
        ),
        MarketMoverEntry(
            issuer_name="Late Surge Co",
            exchange="NSE",
            ticker="LATESURGE",
            series="EQ",
            isin="INE702A01010",
            prev_close=100.0,
            signal_bar=DailyOhlcvBar(session_date="2026-12-04", open=100, high=114, low=99, close=113, volume=80000),
            rvol20=5.2,
            post_cutoff_information=True,
            post_cutoff_event_note="14:10 IST exchange order filing",
        ),
    ]
    pre_win = _sample_decision(decision_id="D-WIN", event_id="E-WIN", ticker="WINCO", isin="INE701A01010")
    late_call = _sample_decision(
        decision_id="D-LATE2",
        event_id="E-LATE2",
        ticker="LATESURGE",
        isin="INE702A01010",
        cohort=CohortType.LATE,
        anchor_price_q=111.0,
    )

    recall_rep = evaluate_missed_mover_recall(
        session_date="2026-12-04",
        market_entries=entries,
        assessed_decisions=[pre_win, late_call],
    )
    assert recall_rep.top20_gainers_recall.denominator == 2
    assert recall_rep.top20_gainers_recall.headline_hits == 1
    assert recall_rep.top20_losers_recall.recall_pct if False else recall_rep.top20_losers_recall.headline_recall_pct is None
    assert recall_rep.top20_losers_recall.headline_recall_display == "N/A (0/0)"
    assert recall_rep.late_issued_excluded_count == 1
    assert len(recall_rep.missed_top20_gainers) == 1

    # Missed post-cutoff mover -> 'information released later'
    fail_rec = classify_missed_mover(
        candidate=recall_rep.missed_top20_gainers[0],
        run_id="POST01",
        pre_cutoff_evidence="No pre-cutoff filing or abnormal RVOL",
        sources_checked=["NSE Filings", "BSE Filings", "NSE Bhavcopy"],
        next_check="Check order margin terms in Q3 commentary",
    )
    assert fail_rec.category.value == "information released later"

    # Known warning + directional loss -> weighting question, not oversight
    loss_card = _sample_decision(
        decision_id="D-LOSS",
        event_id="E-LOSS",
        ticker="LOSSCO",
        isin="INE703A01010",
        inherited_open_warnings=["ASM Stage I"],
    )
    loss_out = reconcile_decision_outcome(
        decision=loss_card,
        run_id="POST01",
        signal_date="2026-12-04",
        prev_close=100.0,
        signal_bar=DailyOhlcvBar(session_date="2026-12-04", open=100, high=101, low=94, close=95, volume=40000),
        price_quality=PriceQuality.FINAL,
    )
    dir_miss = classify_directional_miss(
        outcome=loss_out,
        thesis_summary="Bullish thesis failed under ASM Stage I supply",
        pre_cutoff_evidence="ASM Stage I warning carried into morning digest",
        sources_checked=["NSE Filings", "NSE Bhavcopy"],
        next_check="Review ASM weighting impact at Saturday review",
        known_open_warnings=loss_card.inherited_open_warnings,
    )
    assert dir_miss.is_weighting_question_not_oversight is True

    fl = FailureLedger(tmp_path / "failures.jsonl")
    fl.append_record(fail_rec)
    fl.append_record(dir_miss)
    assert len(fl.load_all_records()) == 2

    # Same-cutoff RVOL20 baseline + Saturday Weekly Review + Governance Floors
    base = build_same_cutoff_rvol20_baseline(
        session_date="2026-12-04",
        cutoff_time_ist="2026-12-04T08:30:00+05:30",
        created_at_ist="2026-12-04T08:22:00+05:30",
        candidates=[
            PreCutoffBaselineCandidate(
                issuer_name="Win Co",
                exchange="NSE",
                ticker="WINCO",
                series="EQ",
                isin="INE701A01010",
                prior_return_pct=2.0,
                rvol20=4.5,
            )
        ],
    )
    weekly = generate_weekly_strategy_review(
        review_run_id="WEEK-TEST",
        review_date_saturday="2026-12-05",
        week_start_date="2026-11-30",
        week_end_date="2026-12-04",
        all_session_dates=["2026-12-04"],
        all_observations=[
            V3OutcomeObservation(setup_type=SetupType.EVENT, confidence="High", outcome=loss_out)
        ],
        all_baselines=[base],
        all_recall_reports=[recall_rep],
        all_failures=[fail_rec, dir_miss],
        all_freeze_records=[],
    )
    assert len(weekly.six_weekly_questions) == 6
    assert weekly.governance_floors.human_approval_required is True
    assert weekly.governance_floors.autonomous_rule_mutation_forbidden is True
    assert weekly.legacy_versions_excluded == ["V1.3", "V1.4", "V2.0", "V2.1", "V2.2", "V2.3"]

    # Standard SOP-20 CLI handover commands execute cleanly
    assert cli_main(["--job", "reconcile", "--date", "2026-12-04"]) == 0
    assert cli_main(["--job", "audit-missed-mover", "--date", "2026-12-04"]) == 0
    assert cli_main(["--job", "trace-source", "--ticker", "RELIANCE", "--date", "2026-12-04"]) == 0
    _ = capsys.readouterr()
