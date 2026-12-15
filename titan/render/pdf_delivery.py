from __future__ import annotations

import hashlib
import io
import re
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import NamedTuple, Protocol
from unicodedata import name as unicode_name
from urllib.parse import parse_qs, urlsplit
from xml.sax.saxutils import escape
from pypdf import PdfReader, PdfWriter
from pydantic import BaseModel, Field
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

from titan.schemas.sop_v3_models import (
    AssessedDecision,
    FreezeRecord,
    JsonFreezeState,
    PdfDeliveryState,
    TitanRunReport,
)

PDF_NOT_DELIVERED_LABEL = "PDF NOT DELIVERED"


class ExistingPdf(NamedTuple):
    """Receipt for an existing file that the storage backend left untouched."""

    file_id: str
    link: str


class PdfStorageBackend(Protocol):
    """Storage abstraction supporting local disk now and Google Drive in production."""

    def write_pdf_bytes(self, filename: str, data: bytes) -> tuple[str, str]:
        """Persist PDF bytes and return (file_id, native sharing URL if available)."""
        ...

    def read_pdf_bytes(self, file_id: str) -> bytes:
        """Read persisted PDF bytes back using pdf_file_id."""
        ...

    def find_pdf(self, filename: str) -> tuple[str, str] | None:
        """Find a previously written PDF by its unique run filename."""
        ...


class LocalPdfStorage:
    """Local filesystem PDF storage for readback and offline use."""

    def __init__(self, base_dir: Path = Path("output_local/pdf")) -> None:
        self.base_dir = base_dir
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def write_pdf_bytes(self, filename: str, data: bytes) -> tuple[str, str]:
        target = (self.base_dir / filename).resolve()
        with TemporaryDirectory(dir=target.parent) as directory:
            staged = Path(directory) / "report.pdf"
            staged.write_bytes(data)
            try:
                target.hardlink_to(staged)
            except FileExistsError:
                return ExistingPdf(str(target), target.as_uri())
        return str(target), target.as_uri()

    def read_pdf_bytes(self, file_id: str) -> bytes:
        return Path(file_id).read_bytes()

    def find_pdf(self, filename: str) -> tuple[str, str] | None:
        target = (self.base_dir / filename).resolve()
        return (str(target), target.as_uri()) if target.is_file() else None


_DECISION_SECTIONS = (
    ("4. Headline Decisions (Max 5)", "headline_decisions"),
    ("5. Flagged Decisions (Max 5)", "flagged_decisions"),
    ("6. Developing / Restriction Register", "developing_restriction_items"),
    ("7. Rejected Thesis Register", "rejected_thesis_items"),
)


def render_titan_report_pdf_bytes(
    report: TitanRunReport,
    *,
    carry_forward_ids: list[str] | None = None,
    _legacy_template: bool = False,
) -> bytes:
    """
    SOP-12 & SOP-15: Render a complete, readable PDF for any formal TITAN V3.0 run
    (including holiday/non-trading, no-selection, partial/preliminary, or blocked runs).
    """
    def printable_unicode(match: re.Match) -> str:
        chars = match.group()
        try:
            chars.encode("cp1252")  # Standard built-in Helvetica glyphs.
            return chars
        except UnicodeEncodeError:
            pass
        # Playwright's Debian image installs FreeSans. Different offline hosts
        # can provide DejaVu or a script-specific Noto font instead.
        script = unicode_name(chars[0], "").split(" ")[0].title()
        for relative in (
            "freefont/FreeSans.ttf", "dejavu/DejaVuSans.ttf",
            f"noto/NotoSans{script}-Regular.ttf", "noto/NotoSansSymbols2-Regular.ttf",
        ):
            path = Path("/usr/share/fonts/truetype") / relative
            if not path.is_file():
                continue
            if path.stem not in pdfmetrics.getRegisteredFontNames():
                pdfmetrics.registerFont(TTFont(path.stem, str(path)))
            glyphs = pdfmetrics.getFont(path.stem).face.charToGlyph
            if all(ord(char) in glyphs for char in chars):
                return f'<font name="{path.stem}">{chars}</font>'
        # Retain literal Unicode code points if the host has no usable glyph.
        # Quietly painting a missing-glyph box would lose the original evidence.
        return "".join(f"[U+{ord(char):04X}]" for char in chars)

    def _p(value: str, style: ParagraphStyle) -> Paragraph:
        text = escape(str(value))
        if not _legacy_template and not text.isascii():
            text = re.sub(r"[^\x00-\x7f]+", printable_unicode, text)
        return Paragraph(text, style)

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
        subject=(
            "(unspecified)" if _legacy_template
            else f"Frozen JSON SHA-256: {report.freeze_record.json_sha256 or 'unavailable'}"
        ),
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
    pdf_state = "PDF=GENERATING" if _legacy_template else "PDF at render=Pending"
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
            f"(Frozen={report.freeze_record.durably_frozen}) | {pdf_state}",
        ],
        [
            "Unique-Item Accounting",
            f"Raw={report.accounting.raw_items} -> Unique={report.accounting.unique_items} "
            f"(Routine={report.accounting.routine_items}, Assessed={report.accounting.assessed_items}, "
            f"Pending={report.accounting.pending_items}) | SeparateCandidates={report.accounting.candidate_signals_separate}",
        ],
    ]
    if not _legacy_template:
        meta_rows.append(["Carried-Forward Unresolved PDFs", str(len(carry_forward_ids or []))])
    elif carry_forward_ids:
        meta_rows.append(["Carried-Forward Unresolved PDFs", ", ".join(carry_forward_ids)])

    meta_table = Table(
        [[_p(k, body_style), _p(v, body_style)] for k, v in meta_rows],
        colWidths=["26%", "74%"], splitInRow=1,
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
    if not _legacy_template:
        for record_id in carry_forward_ids or []:
            story.append(_p(record_id, body_style))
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
    route_table = Table(
        route_rows, colWidths=["5%", "18%", "23%", "14%", "40%"], repeatRows=1, splitInRow=1
    )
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
        count = "" if _legacy_template else f" ({len(report.evening_parent_statuses)})"
        story.append(_p("2. Morning Continuity — Evening Parent Status Table" + count, h2_style))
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
            warn_count = "" if _legacy_template else f"({len(ev.inherited_open_warnings)}) "
            ev_rows.append(
                [
                    _p(ev.parent_run_id, body_style),
                    _p(f"{ev.decision_id or ev.pending_id} / {ev.event_id}", body_style),
                    _p(ev.ticker, body_style),
                    _p(f"{ev.thesis_status.value if ev.thesis_status else ev.review_state} / {ev.action_status.value if ev.action_status else 'Pending'}", body_style),
                    _p(warn_count + ("; ".join(ev.inherited_open_warnings) or "None"), body_style),
                ]
            )
        ev_table = Table(
            ev_rows, colWidths=["16%", "23%", "12%", "19%", "30%"], repeatRows=1, splitInRow=1
        )
        ev_table.setStyle(
            TableStyle(
                [
                    ("GRID", (0, 0), (-1, -1), 0.4, colors.grey),
                    ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#D9E2EC")),
                    ("VALIGN", (0, 0), (-1, -1), "TOP"),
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
            sec = p_item.security
            identity = (
                f"{sec.ticker} ({sec.exchange}/{sec.series}) — "
                if _legacy_template else
                f"{sec.issuer_name} ({sec.exchange}:{sec.ticker}/{sec.series}, ISIN={sec.isin}) | {p_item.event_summary} | "
            )
            story.append(
                _p(
                    f"{_pending_ref(p_item)} "
                    f"{identity}"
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
            warn_txt = f" | OpenWarnings ({len(c.inherited_open_warnings)}): " + (
                "; ".join(c.inherited_open_warnings) or "None"
            )
            if _legacy_template:
                warn_txt = f" | OpenWarnings: {'; '.join(c.inherited_open_warnings)}" if c.inherited_open_warnings else ""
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

    for title, field in _DECISION_SECTIONS:
        _append_bucket(title, getattr(report, field))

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
    *,
    carry_forward_ids: list[str] | None = None,
    legacy: bool = False,
) -> list[str]:
    """Read and compare the visible, ordered report and its recorded frozen JSON identity."""
    if not persisted_bytes or not persisted_bytes.startswith(b"%PDF"):
        return ["Persisted file does not start with valid %PDF header."]

    try:
        reader = PdfReader(io.BytesIO(persisted_bytes))
        if not reader.pages:
            return ["Persisted PDF contains 0 pages."]
        if not reader.metadata or reader.metadata.title != report.freeze_record.artifact_basename:
            return ["PDF title does not match the frozen artifact basename."]
        old_template = legacy and reader.metadata.subject == "(unspecified)" and (
            reader.metadata.author == "TITAN MOMENTUM SOP V3.0 (Rev 1)"
        )
        if not old_template and reader.metadata.subject != (
            f"Frozen JSON SHA-256: {report.freeze_record.json_sha256 or 'unavailable'}"
        ):
            return ["PDF does not identify the expected frozen JSON SHA-256."]
        pages = [page.extract_text() or "" for page in reader.pages]
    except Exception as exc:
        return [f"Failed to read persisted PDF pages: {exc}"]
    if any(not page.strip() for page in pages):
        return ["Persisted PDF contains an empty or unreadable page."]

    # A wrapped identifier can span lines or pages. Table column labels may repeat
    # inside the text of a long row when that row continues on the next page.
    def compact(value: str) -> str:
        def read_codepoint(match):
            point = int(match[1], 16)
            return chr(point) if point <= 0x10FFFF else match[0]

        compacted = "".join(value.split())
        if not old_template and "[U+" in compacted:
            return re.sub(r"\[U\+([0-9A-F]{4,6})\]", read_codepoint, compacted)
        return compacted

    def normalized_pages(page_texts):
        text = compact("".join(page_texts))
        for header in (
            "ID Workstream Route Status Source",
            "Parent Run Decision + Event ID Ticker Thesis / Action Inherited Open Warnings",
        ):
            text = text.replace(compact(header), "")
        return text

    text = normalized_pages(pages)
    if old_template:
        # Older PDFs have no source-hash metadata. Verify every visible field
        # against the same original report using its previous print format.
        previous_ids = carry_forward_ids
        if previous_ids is None:
            start = compact("Carried-Forward Unresolved PDFs")
            end = compact("1. Discovery Coverage Matrix (All 9 Routes)")
            if start in text:
                previous_ids = text.partition(start)[2].partition(end)[0].split(",")
        try:
            reference = render_titan_report_pdf_bytes(
                report, carry_forward_ids=previous_ids, _legacy_template=True
            )
            baseline = PdfReader(io.BytesIO(reference))
            expected = normalized_pages(page.extract_text() or "" for page in baseline.pages)
        except Exception as exc:
            return [f"Failed to verify previous PDF template against frozen record: {exc}"]
        if text != expected:
            return ["Previous PDF content differs from the verified original report."]
        return []

    def expected_fields():
        yield "SOP version and mode", f"Master SOP {report.sop_version} | {report.mode.value}"
        yield "artifact", f"Artifact Basename {report.freeze_record.artifact_basename} Run ID / Session Date"
        yield "run and session", f"{report.run_id} | {report.calendar_gate.session_date} Trading Day / Cutoff IST"
        yield "cutoff", report.calendar_gate.cutoff_time_ist
        yield "report states", (
            f"Research={report.completeness.value} | JSON={report.freeze_record.json_state.value} "
            f"(Frozen={report.freeze_record.durably_frozen}) | PDF at render=Pending"
        )
        counts = report.accounting
        yield "accounting", (
            f"Raw={counts.raw_items} -> Unique={counts.unique_items} (Routine={counts.routine_items}, "
            f"Assessed={counts.assessed_items}, Pending={counts.pending_items}) | "
            f"SeparateCandidates={counts.candidate_signals_separate}"
        )
        if carry_forward_ids is not None:
            yield "outstanding PDFs", (
                f"Carried-Forward Unresolved PDFs {len(carry_forward_ids)} "
                + " ".join(carry_forward_ids) + " 1. Discovery Coverage Matrix (All 9 Routes)"
            )
        for route in report.routes_coverage:
            yield f"route {route.route_id}", f"{route.route_id}{route.workstream.value}{route.route_name}{route.status.value}"
        if report.evening_parent_statuses:
            yield "parent count", f"Evening Parent Status Table ({len(report.evening_parent_statuses)})"
        for ev in report.evening_parent_statuses:
            yield f"parent {ev.decision_id or ev.pending_id}", (
                f"{ev.parent_run_id}{ev.decision_id or ev.pending_id} / {ev.event_id}{ev.ticker}"
                f"{ev.thesis_status.value if ev.thesis_status else ev.review_state} / {ev.action_status.value if ev.action_status else 'Pending'} ({len(ev.inherited_open_warnings)}) "
                + ("; ".join(ev.inherited_open_warnings) or "None")
            )
        yield "pending count", f"3. Pending Queue ({len(report.pending_items)} items)"
        for item in report.pending_items:
            yield item.pending_id, _pending_ref(item)
            yield item.pending_id, f"Question: {item.exact_unanswered_question} | Why:"
        for title, field in _DECISION_SECTIONS:
            cards = getattr(report, field)
            yield title, f"{title} ({len(cards)})"
            for card in cards:
                sec = card.security
                yield card.decision_id, (
                    f"DecisionID={card.decision_id} | EventID={card.event_id} | Lineage={card.lineage_id} | "
                    f"{sec.issuer_name} ({sec.exchange}:{sec.ticker}/{sec.series}, ISIN={sec.isin}, Segment={sec.segment}) | "
                    f"Setup={card.setup_type.value} | Direction={card.direction.value} | Confidence={card.confidence.value} ("
                )
                yield "access", f"Access={card.access_status.label.value} ({card.access_status.notes}) | Facts="
                if card.scheduled_event:
                    sched = card.scheduled_event
                    yield "scheduled event", f"Scheduled={sched.event_type} ({sched.status}): {sched.commentary_summary}"
                if card.extension_review.requires_extension_review:
                    yield "extension review", f"ExtensionReview(>=5%): {card.extension_review.extension_assessment}"
                yield f"warnings for {card.decision_id}", f"OpenWarnings ({len(card.inherited_open_warnings)}): " + (
                    "; ".join(card.inherited_open_warnings) or "None"
                )

    cursor = 0
    for label, value in expected_fields():
        expected = compact(value)
        pos = text.find(expected, cursor)
        if pos == -1:
            return [f"Persisted PDF does not match the frozen report ({label})."]
        cursor = pos + len(expected)
    return []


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


def is_delivery_link(raw_link: str, file_id: str) -> bool:
    """Accept native Drive viewer URLs that identify the exact file read back."""
    if not isinstance(raw_link, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", file_id or ""):
        return False
    if any(c.isspace() or ord(c) < 32 or c in "<>()\\\"" for c in raw_link):
        return False
    try:
        url = urlsplit(raw_link)
    except ValueError:
        return False
    if url.scheme != "https" or url.netloc.lower() != "drive.google.com":
        return False
    return (
        url.path == f"/file/d/{file_id}/view"
        or (url.path == "/open" and parse_qs(url.query).get("id") == [file_id])
    )


def _printed_pages(raw: bytes) -> bytes:
    # Retain complete pages, fonts, annotations and dimensions, excluding document timestamps.
    writer = PdfWriter()
    for page in PdfReader(io.BytesIO(raw)).pages:
        writer.add_page(page)
    output = io.BytesIO()
    writer.write(output)
    return output.getvalue()


def deliver_and_verify_pdf(
    report: TitanRunReport,
    *,
    storage: PdfStorageBackend,
    carry_forward_ids: list[str] | None = None,
) -> tuple[TitanRunReport, PdfDeliveryResult]:
    """Verify the saved PDF and prepare its handoff for the actual user response."""
    basename = report.freeze_record.artifact_basename
    filename = f"{basename}.pdf"
    file_id, link = "", ""
    state = PdfDeliveryState.FAILED
    errors: list[str] = []
    stage = "generation"
    try:
        intended = render_titan_report_pdf_bytes(report, carry_forward_ids=carry_forward_ids)
        stage = "save"
        recovered = None
        receipt = None
        try:
            receipt = storage.write_pdf_bytes(filename, intended)
            file_id, raw_link = receipt
        except Exception as write_error:
            # A lost upload response can still mean Drive committed the file.
            try:
                recovered = storage.find_pdf(filename)
            except Exception as lookup_error:
                raise RuntimeError(f"{write_error}; save status unknown: {lookup_error}") from write_error
            if recovered is None:
                raise
            file_id, raw_link = recovered
        if not file_id:
            raise ValueError("storage returned no file ID")
        stage = "readback"
        persisted = storage.read_pdf_bytes(file_id)
        stage = "verification"
        if persisted != intended:
            freeze = report.freeze_record
            existing_original = (isinstance(receipt, ExistingPdf) and freeze.durably_frozen
                                 and freeze.json_state == JsonFreezeState.VERIFIED
                                 and re.fullmatch(r"[0-9a-f]{64}", freeze.json_sha256))
            if not existing_original or _printed_pages(persisted) != _printed_pages(intended):
                errors.append("Persisted PDF bytes differ from the rendered report.")
        if not errors:
            errors.extend(verify_persisted_pdf(persisted, report, carry_forward_ids=carry_forward_ids))
        if not errors:
            state = PdfDeliveryState.SAVED
            stage = "sharing-link lookup"
            # Drive names need not be unique. Confirm that the exact filename
            # resolves to this ID before offering the URL in a user response.
            existing = recovered if recovered is not None else storage.find_pdf(filename)
            if existing is None or existing[0] != file_id:
                errors.append("Saved PDF could not be uniquely located by its original filename.")
            else:
                for candidate in (existing[1], raw_link):
                    if isinstance(candidate, str) and is_delivery_link(candidate.strip(), file_id):
                        link = candidate.strip()
                        break
                if not link:
                    errors.append("Saved PDF has no verified, user-accessible Drive link.")
    except Exception as exc:
        errors.append(f"PDF {stage} failed: {exc}")

    reason = "; ".join(errors)
    if errors:
        banner = f"{PDF_NOT_DELIVERED_LABEL}: {reason}"
        footer = f"{banner} | Carry-Forward Record ID: {basename}"
    else:
        banner = "PDF SAVED | Ready for user-facing response"
        footer = f"Verified PDF Link: [{filename}]({link})"
    freeze = report.freeze_record.model_copy(update={
        "pdf_state": state,
        "pdf_file_id": file_id,
        "pdf_md5": hashlib.md5(persisted).hexdigest() if state == PdfDeliveryState.SAVED else "",
        "pdf_link": link,
        "pdf_failure_reason": reason,
        "carry_forward_record_id": basename,
    })
    return report.model_copy(update={"freeze_record": freeze}), PdfDeliveryResult(
        pdf_filename=filename,
        pdf_state=state,
        status_banner=banner,
        pdf_file_id=file_id,
        pdf_link=link,
        failure_reason=reason,
        carry_forward_record_id=basename,
        final_response_footer=footer,
        errors=errors,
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


def _pending_ref(item):
    old = f" | Decision={item.legacy_reference}" if item.legacy_reference else ""
    return f"[{item.pending_id}{old} | Event={item.event_id}]"
