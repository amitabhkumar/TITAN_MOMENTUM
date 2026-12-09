from __future__ import annotations

import io
from pathlib import Path
from typing import Protocol
from xml.sax.saxutils import escape
from pypdf import PdfReader
from pydantic import BaseModel, Field
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

from titan.schemas.sop_v3_models import (
    AssessedDecision,
    FreezeRecord,
    PdfDeliveryState,
    TitanRunReport,
)

PDF_NOT_DELIVERED_LABEL = "PDF NOT DELIVERED"


class PdfStorageBackend(Protocol):
    """Storage abstraction supporting local disk now and Google Drive in production."""

    def write_pdf_bytes(self, filename: str, data: bytes) -> tuple[str, str]:
        """Persist PDF bytes and return (pdf_file_id, verified_clickable_link)."""
        ...

    def read_pdf_bytes(self, file_id: str) -> bytes:
        """Read persisted PDF bytes back using pdf_file_id."""
        ...


class LocalPdfStorage:
    """Local filesystem PDF storage backend returning a verified file:// URI."""

    def __init__(self, base_dir: Path = Path("output_local/pdf")) -> None:
        self.base_dir = base_dir
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def write_pdf_bytes(self, filename: str, data: bytes) -> tuple[str, str]:
        target = (self.base_dir / filename).resolve()
        target.write_bytes(data)
        return str(target), target.as_uri()

    def read_pdf_bytes(self, file_id: str) -> bytes:
        return Path(file_id).read_bytes()


def _p(text: str, style: ParagraphStyle) -> Paragraph:
    return Paragraph(escape(str(text)), style)


def render_titan_report_pdf_bytes(
    report: TitanRunReport,
    *,
    carry_forward_ids: list[str] | None = None,
) -> bytes:
    """
    SOP-12 & SOP-15: Render a complete, readable PDF for any formal TITAN V3.0 run
    (including holiday/non-trading, no-selection, partial/preliminary, or blocked runs).
    """
    buf = io.BytesIO()
    doc = SimpleDocTemplate(
        buf,
        pagesize=A4,
        leftMargin=14 * mm,
        rightMargin=14 * mm,
        topMargin=14 * mm,
        bottomMargin=14 * mm,
        title=report.freeze_record.artifact_basename,
        author="TITAN MOMENTUM SOP V3.0 (Rev 1)",
    )

    styles = getSampleStyleSheet()
    title_style = ParagraphStyle(
        "TitanTitle",
        parent=styles["Heading1"],
        fontSize=13,
        leading=16,
        spaceAfter=4,
    )
    h2_style = ParagraphStyle(
        "TitanH2",
        parent=styles["Heading2"],
        fontSize=10.5,
        leading=13,
        spaceBefore=8,
        spaceAfter=4,
        textColor=colors.HexColor("#102A43"),
    )
    body_style = ParagraphStyle(
        "TitanBody",
        parent=styles["BodyText"],
        fontSize=8.5,
        leading=11,
        spaceAfter=3,
    )
    card_style = ParagraphStyle(
        "TitanCard",
        parent=styles["BodyText"],
        fontSize=8.2,
        leading=10.8,
        leftIndent=6,
        spaceAfter=4,
    )

    story: list[object] = []

    # 1. Header & Three Independent States (SOP-14 / SOP-15)
    story.append(
        _p(
            f"TITAN MOMENTUM — Master SOP {report.sop_version} | {report.mode.value}",
            title_style,
        )
    )
    meta_rows = [
        ["Artifact Basename", report.freeze_record.artifact_basename],
        ["Run ID / Session Date", f"{report.run_id} | {report.calendar_gate.session_date}"],
        [
            "Trading Day / Cutoff IST",
            f"{'YES' if report.calendar_gate.is_trading_day else 'NO (Holiday/Weekend)'} | {report.calendar_gate.cutoff_time_ist}",
        ],
        [
            "Start vs Completion IST",
            f"{report.calendar_gate.start_time_ist} -> {report.calendar_gate.completion_time_ist or 'IN_PROGRESS'}",
        ],
        [
            "3 Independent States",
            f"Research={report.completeness.value} | JSON={report.freeze_record.json_state.value} "
            f"(Frozen={report.freeze_record.durably_frozen}) | PDF=GENERATING",
        ],
        [
            "Unique-Item Accounting",
            f"Raw={report.accounting.raw_items} -> Unique={report.accounting.unique_items} "
            f"(Routine={report.accounting.routine_items}, Assessed={report.accounting.assessed_items}, "
            f"Pending={report.accounting.pending_items}) | SeparateCandidates={report.accounting.candidate_signals_separate}",
        ],
    ]
    if carry_forward_ids:
        meta_rows.append(
            ["Carried-Forward Unresolved PDFs", ", ".join(carry_forward_ids)]
        )

    meta_table = Table(
        [[_p(k, body_style), _p(v, body_style)] for k, v in meta_rows],
        colWidths=[48 * mm, 134 * mm],
    )
    meta_table.setStyle(
        TableStyle(
            [
                ("GRID", (0, 0), (-1, -1), 0.4, colors.grey),
                ("BACKGROUND", (0, 0), (0, -1), colors.HexColor("#F0F4F8")),
                ("VALIGN", (0, 0), (-1, -1), "TOP"),
                ("PADDING", (0, 0), (-1, -1), 4),
            ]
        )
    )
    story.append(meta_table)
    story.append(Spacer(1, 5))

    # 2. 9-Route Discovery Coverage Matrix (SOP-04)
    story.append(_p("1. Discovery Coverage Matrix (All 9 Routes)", h2_style))
    route_rows = [
        [
            _p("ID", body_style),
            _p("Workstream", body_style),
            _p("Route", body_style),
            _p("Status", body_style),
            _p("Source", body_style),
        ]
    ]
    for r in report.routes_coverage:
        route_rows.append(
            [
                _p(str(r.route_id), body_style),
                _p(r.workstream.value, body_style),
                _p(r.route_name, body_style),
                _p(r.status.value, body_style),
                _p(r.source, body_style),
            ]
        )
    route_table = Table(route_rows, colWidths=[10 * mm, 32 * mm, 42 * mm, 24 * mm, 74 * mm])
    route_table.setStyle(
        TableStyle(
            [
                ("GRID", (0, 0), (-1, -1), 0.4, colors.grey),
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#D9E2EC")),
                ("VALIGN", (0, 0), (-1, -1), "TOP"),
                ("PADDING", (0, 0), (-1, -1), 3),
            ]
        )
    )
    story.append(route_table)

    # 3. Morning Continuity Evening-Status Table (SOP-13)
    if report.evening_parent_statuses:
        story.append(_p("2. Morning Continuity — Evening Parent Status Table", h2_style))
        ev_rows = [
            [
                _p("Parent Run", body_style),
                _p("Decision + Event ID", body_style),
                _p("Ticker", body_style),
                _p("Thesis / Action", body_style),
                _p("Inherited Open Warnings", body_style),
            ]
        ]
        for ev in report.evening_parent_statuses:
            ev_rows.append(
                [
                    _p(ev.parent_run_id, body_style),
                    _p(f"{ev.decision_id} / {ev.event_id}", body_style),
                    _p(ev.ticker, body_style),
                    _p(f"{ev.thesis_status.value} / {ev.action_status.value}", body_style),
                    _p("; ".join(ev.inherited_open_warnings) or "None", body_style),
                ]
            )
        ev_table = Table(ev_rows, colWidths=[28 * mm, 42 * mm, 24 * mm, 36 * mm, 52 * mm])
        ev_table.setStyle(
            TableStyle(
                [
                    ("GRID", (0, 0), (-1, -1), 0.4, colors.grey),
                    ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#D9E2EC")),
                    ("PADDING", (0, 0), (-1, -1), 3),
                ]
            )
        )
        story.append(ev_table)

    # 4. Prominent Pending Queue (SOP-07)
    story.append(_p(f"3. Pending Queue ({len(report.pending_items)} items)", h2_style))
    if not report.pending_items:
        story.append(_p("No pending items in queue for this run.", body_style))
    else:
        for p_item in report.pending_items:
            story.append(
                _p(
                    f"[{p_item.pending_id} | Decision={p_item.decision_id} | Event={p_item.event_id}] "
                    f"{p_item.security.ticker} ({p_item.security.exchange}/{p_item.security.series}) — "
                    f"Public={p_item.public_time} | Source={p_item.source} | "
                    f"Question: {p_item.exact_unanswered_question} | Why: {p_item.why_it_matters} | "
                    f"Next Check: {p_item.next_checkpoint}",
                    card_style,
                )
            )

    # 5. Assessed Cards by Bucket (SOP-08, SOP-09, SOP-10, SOP-11, SOP-12)
    def _append_bucket(section_title: str, cards: list[AssessedDecision]) -> None:
        story.append(_p(f"{section_title} ({len(cards)})", h2_style))
        if not cards:
            story.append(_p("No selections in this bucket for this run.", body_style))
            return
        for c in cards:
            sched_txt = (
                f" | Scheduled={c.scheduled_event.event_type} ({c.scheduled_event.status}): "
                f"{c.scheduled_event.commentary_summary}"
                if c.scheduled_event
                else ""
            )
            ext_txt = (
                f" | ExtensionReview(>=5%): {c.extension_review.extension_assessment}"
                if c.extension_review.requires_extension_review
                else ""
            )
            rej_txt = f" | RejectionReason: {c.rejection_reason}" if c.rejection_reason else ""
            warn_txt = (
                f" | OpenWarnings: {'; '.join(c.inherited_open_warnings)}"
                if c.inherited_open_warnings
                else ""
            )
            peer_txt = ", ".join(
                f"{pr.peer_ticker}[1D={pr.ret_1d_pct},3D={pr.ret_3d_pct},5D={pr.ret_5d_pct},20D={pr.ret_20d_pct}]"
                for pr in c.market_sector_context.peers
            )
            card_line = (
                f"DecisionID={c.decision_id} | EventID={c.event_id} | Lineage={c.lineage_id} | "
                f"{c.security.issuer_name} ({c.security.exchange}:{c.security.ticker}/{c.security.series}, "
                f"ISIN={c.security.isin}, Segment={c.security.segment}) | "
                f"Setup={c.setup_type.value} | Direction={c.direction.value} | "
                f"Confidence={c.confidence.value} ({c.confidence_reason}) | "
                f"Access={c.access_status.label.value} ({c.access_status.notes}) | "
                f"Facts={c.verified_facts} | Mechanism={c.economic_flow_mechanism} | "
                f"OpposingCase={c.strongest_opposing_case} | "
                f"Materiality={c.materiality_level.value} ({c.materiality_denominator}) | "
                f"Surprise={c.surprise_status.value} | Sector={c.market_sector_context.sector_name} "
                f"(1D={c.market_sector_context.sector_ret_1d_pct}) | Peers={peer_txt} | "
                f"TradeOff={c.ranking_tradeoff_and_displacement}"
                f"{sched_txt}{ext_txt}{rej_txt}{warn_txt}"
            )
            story.append(_p(card_line, card_style))

    _append_bucket("4. Headline Decisions (Max 5)", report.headline_decisions)
    _append_bucket("5. Flagged Decisions (Max 5)", report.flagged_decisions)
    _append_bucket("6. Developing / Restriction Register", report.developing_restriction_items)
    _append_bucket("7. Rejected Thesis Register", report.rejected_thesis_items)

    # 6. Explicit Holiday / Non-Trading / No-Selection Notice
    if not report.calendar_gate.is_trading_day or (
        not report.headline_decisions
        and not report.flagged_decisions
        and not report.pending_items
    ):
        story.append(_p("8. Run Notice", h2_style))
        story.append(
            _p(
                f"Formal SOP V3.0 artifact generated for {report.calendar_gate.session_date} "
                f"({report.calendar_gate.notes}).",
                body_style,
            )
        )

    doc.build(story)
    return buf.getvalue()


def verify_persisted_pdf(
    persisted_bytes: bytes,
    report: TitanRunReport,
) -> list[str]:
    """
    SOP-15: Read back persisted PDF, verify it opens cleanly, has >=1 page,
    and renders core run metadata matching the JSON report.
    """
    errors: list[str] = []
    if not persisted_bytes or not persisted_bytes.startswith(b"%PDF"):
        return ["Persisted file does not start with valid %PDF header."]

    try:
        reader = PdfReader(io.BytesIO(persisted_bytes))
    except Exception as exc:
        return [f"pypdf failed to open persisted PDF: {exc}"]

    if len(reader.pages) < 1:
        return ["Persisted PDF contains 0 pages."]

    extracted_text = "\n".join((page.extract_text() or "") for page in reader.pages)
    if not extracted_text.strip():
        return ["Persisted PDF rendered 0 extractable characters."]

    for expected_token in (
        report.run_id,
        report.mode.value,
        report.calendar_gate.session_date,
        report.completeness.value,
    ):
        if expected_token not in extracted_text:
            errors.append(f"Rendered PDF text missing expected token '{expected_token}'.")

    return errors


class PdfDeliveryResult(BaseModel):
    """Outcome summary of SOP-15 mandatory PDF generation, readback, and link verification."""

    pdf_filename: str
    pdf_state: PdfDeliveryState
    status_banner: str
    pdf_file_id: str = ""
    pdf_link: str = ""
    failure_reason: str = ""
    carry_forward_record_id: str = ""
    final_response_footer: str
    errors: list[str] = Field(default_factory=list)


def deliver_and_verify_pdf(
    report: TitanRunReport,
    *,
    storage: PdfStorageBackend,
    carry_forward_ids: list[str] | None = None,
) -> tuple[TitanRunReport, PdfDeliveryResult]:
    """
    SOP-15: Render, save, read back, and verify clickable PDF link for every formal run.
    State transitions: Pending -> Saved -> Linked (or Failed with PDF NOT DELIVERED + carry-forward ID).
    """
    basename = report.freeze_record.artifact_basename
    pdf_filename = f"{basename}.pdf"

    # Stage 1: Pending
    pending_freeze = report.freeze_record.model_copy(
        update={
            "pdf_state": PdfDeliveryState.PENDING,
            "pdf_file_id": "",
            "pdf_link": "",
            "pdf_failure_reason": "",
            "carry_forward_record_id": "",
        }
    )

    try:
        pdf_bytes = render_titan_report_pdf_bytes(
            report, carry_forward_ids=carry_forward_ids
        )
        pdf_file_id, raw_link = storage.write_pdf_bytes(pdf_filename, pdf_bytes)
        persisted_bytes = storage.read_pdf_bytes(pdf_file_id)
    except Exception as exc:
        reason = f"PDF render/write/readback exception: {exc}"
        failed_freeze = pending_freeze.model_copy(
            update={
                "pdf_state": PdfDeliveryState.FAILED,
                "pdf_failure_reason": reason,
                "carry_forward_record_id": basename,
            }
        )
        updated = report.model_copy(update={"freeze_record": failed_freeze})
        return updated, PdfDeliveryResult(
            pdf_filename=pdf_filename,
            pdf_state=PdfDeliveryState.FAILED,
            status_banner=f"{PDF_NOT_DELIVERED_LABEL}: {reason}",
            failure_reason=reason,
            carry_forward_record_id=basename,
            final_response_footer=(
                f"{PDF_NOT_DELIVERED_LABEL} | Reason: {reason} | "
                f"Carry-Forward Record ID: {basename}"
            ),
            errors=[reason],
        )

    # Verify persisted PDF opens, renders, and matches report
    check_errors = verify_persisted_pdf(persisted_bytes, report)
    if check_errors:
        reason = "; ".join(check_errors)
        failed_freeze = pending_freeze.model_copy(
            update={
                "pdf_state": PdfDeliveryState.FAILED,
                "pdf_file_id": pdf_file_id,
                "pdf_failure_reason": reason,
                "carry_forward_record_id": basename,
            }
        )
        updated = report.model_copy(update={"freeze_record": failed_freeze})
        return updated, PdfDeliveryResult(
            pdf_filename=pdf_filename,
            pdf_state=PdfDeliveryState.FAILED,
            status_banner=f"{PDF_NOT_DELIVERED_LABEL}: {reason}",
            pdf_file_id=pdf_file_id,
            failure_reason=reason,
            carry_forward_record_id=basename,
            final_response_footer=(
                f"{PDF_NOT_DELIVERED_LABEL} | Reason: {reason} | "
                f"Carry-Forward Record ID: {basename}"
            ),
            errors=check_errors,
        )

    # Stage 2: Saved (readback verified, checking clickable link)
    saved_freeze = pending_freeze.model_copy(
        update={
            "pdf_state": PdfDeliveryState.SAVED,
            "pdf_file_id": pdf_file_id,
        }
    )

    clean_link = (raw_link or "").strip()
    if not clean_link or not clean_link.startswith(("https://", "http://", "file://")):
        reason = "PDF saved and verified on readback, but clickable delivery link was missing/invalid."
        failed_freeze = saved_freeze.model_copy(
            update={
                "pdf_state": PdfDeliveryState.FAILED,
                "pdf_failure_reason": reason,
                "carry_forward_record_id": basename,
            }
        )
        updated = report.model_copy(update={"freeze_record": failed_freeze})
        return updated, PdfDeliveryResult(
            pdf_filename=pdf_filename,
            pdf_state=PdfDeliveryState.FAILED,
            status_banner=f"{PDF_NOT_DELIVERED_LABEL}: {reason}",
            pdf_file_id=pdf_file_id,
            failure_reason=reason,
            carry_forward_record_id=basename,
            final_response_footer=(
                f"{PDF_NOT_DELIVERED_LABEL} | Reason: {reason} | "
                f"Carry-Forward Record ID: {basename}"
            ),
            errors=[reason],
        )

    # Stage 3: Linked
    linked_freeze = saved_freeze.model_copy(
        update={
            "pdf_state": PdfDeliveryState.LINKED,
            "pdf_file_id": pdf_file_id,
            "pdf_link": clean_link,
        }
    )
    updated = report.model_copy(update={"freeze_record": linked_freeze})
    return updated, PdfDeliveryResult(
        pdf_filename=pdf_filename,
        pdf_state=PdfDeliveryState.LINKED,
        status_banner="PDF DELIVERED & LINKED",
        pdf_file_id=pdf_file_id,
        pdf_link=clean_link,
        final_response_footer=f"Verified PDF Link: [{pdf_filename}]({clean_link})",
    )


def extract_carry_forward_deliveries(prior_reports: list[TitanRunReport]) -> list[str]:
    """
    SOP-15: Collect unresolved PDF record IDs from prior runs that failed delivery
    so they are explicitly carried into the next actual TITAN run.
    """
    return carry_forward_freeze_records([report.freeze_record for report in prior_reports])


def carry_forward_freeze_records(records: list[FreezeRecord]) -> list[str]:
    unresolved: list[str] = []
    seen: set[str] = set()
    for fr in records:
        if fr.pdf_state != PdfDeliveryState.LINKED:
            rec_id = fr.carry_forward_record_id or fr.artifact_basename
            if rec_id and rec_id not in seen:
                seen.add(rec_id)
                unresolved.append(rec_id)
    return unresolved
