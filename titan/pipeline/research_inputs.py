"""Lossless exchange observations before routine classification or any human decision."""
from dataclasses import dataclass
from datetime import datetime
from decimal import localcontext

from titan.common.identity import NseDeal, bse_disclosure, nse_deals
from titan.pipeline.bse_triage import classify_bse_notice
from titan.pipeline.filing_evidence import attach, nse_items, reconcile_copies
from titan.pipeline.filing_reviews import eligible_review
from titan.pipeline.listings import deal_security, instant, unresolved
from titan.pipeline.staged_loader import _announcement_public_time
from titan.schemas.research import DealEvidence, Provenance
from titan.schemas.sop_v3_models import PendingItem, RoutineItem


@dataclass
class Observation:
    item: PendingItem
    notice: dict | None = None
    technical: bool = False


def disclosures(staged, detected, cutoff, reviews):
    proof = staged.bse_announcement_evidence
    retrieved = instant(proof.get("retrieved_at"))
    versions = {}
    for row in staged.bse_announcements:
        title = next((str(row[k]).strip() for k in ("HEADLINE", "NEWSSUB", "MORE")
                      if str(row.get(k) or "").strip()), "")
        attachment = str(row.get("ATTACHMENTNAME") or "").strip()
        try:
            key = bse_disclosure(row)
        except ValueError:
            staged.price_load_errors.append("BSE disclosure quarantined: missing scrip or NEWSID")
            continue
        code, news = key.scrip_code, str(row["NEWSID"]).strip()
        public = _announcement_public_time(row)
        if cutoff and public and public > cutoff:
            continue
        sec = staged.bse_announcement_listings.get(code) or unresolved(
            "BSE", code, row.get("SLONGNAME"), "No unambiguous eligible BSE scrip to ISIN match")
        time_text = str(row.get("DissemDT") or row.get("NEWS_DT") or row.get("DT_TM") or "Unknown")
        review = eligible_review(reviews or {}, news_id=news, scrip_code=code, isin=sec.isin,
                                 attachment=attachment, public_time=time_text, cutoff=cutoff) if sec.isin else None
        provenance = Provenance(
            source_identity=key.source_identity, version_id=key.version_id, detected_at=detected,
            earliest_public_at=public, retrieved_at=retrieved, available_at=retrieved,
            reviewed_at=review.reviewed_at if review else None, source_url=proof.get("source_url"),
            locator=review.document_locator if review else attachment or news,
            read_level="Original read" if review else "Headline only")
        item = PendingItem(
            pending_id=f"pending.{key.event_id}", event_id=key.event_id, security=sec,
            event_summary=title or "Exchange filing without a subject", public_time=time_text,
            source="BSE_ANNOUNCEMENTS", source_record_id=news, attachment=attachment,
            lineage_id=key.lineage_id, provenance=provenance,
            review_evidence=review.assessment_fields() if review else {},
            exact_unanswered_question="", why_it_matters="", next_checkpoint="Next filing review")
        attach(staged, item, row, "BSE", cutoff)
        versions.setdefault(key.event_id, []).append(Observation(item, row))
    for item, row in nse_items(staged, detected, cutoff):
        versions.setdefault(item.event_id, []).append(Observation(item, row))
    reconcile_copies(versions, staged)
    return versions


def deals(staged, detected):
    yield from venue_deals(staged, detected, "NSE", staged.nse_deals)
    yield from venue_deals(staged, detected, "BSE", getattr(staged, "bse_deals", []))


def bse_trade_security(staged, code, name):
    index = getattr(staged, "bse_trade_listings", {})
    sec = index.get(code)
    if (sec and sec.exchange == "BSE" and sec.identity_state == "Verified"
            and sec.ticker == code and sec.isin and sec.series and sec.scrip_code == code):
        return sec
    return unresolved("BSE", code, name, "No unique BSE trade listing for this code and series",
                      conflict=code in index)


def venue_deals(staged, detected, venue, rows):
    # The validated parser keeps the decimal as published, including fractional paise.
    records = [NseDeal(d.deal_date, d.deal_type, d.symbol, d.client_name, d.side,
                       d.quantity, d.trade_price, security_name=d.security_name, remarks=d.remarks)
               for d in rows]
    for d, key in zip(rows, nse_deals(records, venue=venue), strict=True):
        proof = staged.deal_receipts.get(("BSE_" if venue == "BSE" else "") + d.deal_type, {})
        # Historical retrieval_time_utc was the attempt start. Never upgrade it to a completed retrieval.
        retrieved = instant(proof.get("retrieval_time_utc")) if proof.get("attempt_started_utc") else None
        validated = instant(proof.get("validated_at"))
        sec = (deal_security(staged, d.symbol, d.security_name) if venue == "NSE" else
               bse_trade_security(staged, d.symbol, d.security_name))
        with localcontext() as ctx:
            ctx.prec = len(d.trade_price.as_tuple().digits) + len(str(d.quantity)) + 1
            amount = format(d.trade_price * d.quantity, "f")
        kind = d.deal_type.split("_")[0].title()
        deal = DealEvidence(type=kind, trade_date=d.deal_date, client=d.client_name, side=d.side,
                            quantity_shares=d.quantity, price_inr=format(d.trade_price, "f"), value_inr=amount)
        question = (f"How material is {d.client_name}'s {d.side} of {d.quantity:,} {d.symbol} shares "
                    f"on {d.deal_date} relative to float, offsetting trades and price response?")
        if sec.identity_gap:
            question += " Which dated series and ISIN match the trade?"
        yield Observation(PendingItem(
            pending_id=f"pending.{key.event_id}", event_id=key.event_id, lineage_id=key.lineage_id,
            security=sec, source=venue+"_BULK_BLOCK_DEALS", source_record_id=key.source_identity,
            public_time=f"Trade date {d.deal_date}. Publication time unverified.",
            event_summary=f"{kind} {d.symbol} {d.client_name} {d.side} {d.quantity:,} shares @ {d.trade_price}",
            provenance=Provenance(source_identity=key.source_identity, version_id=key.version_id,
                detected_at=detected, retrieved_at=retrieved, available_at=validated or retrieved,
                source_url=proof.get("url"), source_sha256=proof.get("sha256"),
                read_level="Report read", locator=d.deal_type + " " + d.deal_date),
            deal=deal, exact_unanswered_question=question,
            why_it_matters="Gross transaction side alone cannot establish net ownership or conviction.",
            next_checkpoint="Reconcile both sides and the dated ownership disclosures"))


def triage_notice(observation, bodies=None):
    item = observation.item
    reason, question, why, priority = classify_bse_notice(observation.notice)
    body = (bodies or {}).get(item.provenance.version_id)
    if body and not item.provenance.reviewed_at and not priority:
        import json
        from titan.pipeline.bse_triage import procedural_body
        reason = procedural_body(observation.notice, json.loads(body[1])["pages"])
    if reason and not item.security.identity_gap and (not item.review_evidence or body and not priority):
        return RoutineItem(item_id=f"routine.{item.event_id}", event_id=item.event_id,
            provenance=item.provenance, security=item.security, lineage_id=item.lineage_id,
            source_record_id=item.source_record_id, attachment=item.attachment,
            headline=item.event_summary, specific_routine_reason=reason, source=item.source)
    if item.review_evidence:
        if item.provenance.reviewed_at:
            question = "How do the reviewed facts change the thesis after the price response and countercase?"
        else:
            question = (question or "What binding terms did the filing establish?") + (
                " Verify the cited passages, conditions and original basis for comparison.")
        why = why or "Documentary evidence requires assessment of incremental economic impact."
        priority = True
    if not question:
        question = "Which eligible security does this procedural filing concern?"
    if item.security.identity_gap:
        question += f" Which verified listing matches {item.security.scrip_code or item.security.ticker}?"
        why = why or item.security.identity_gap
    from titan.pipeline.bse_triage import procedural_pending
    procedural_open = procedural_pending(observation.notice)
    if procedural_open and not priority and not item.review_evidence:
        question = "What are the effective closure and reopening dates for designated insiders?"
        why = "The exchange identifies a trading-window closure but the notice gives no dates."
    subject = observation.notice.get("SUBCATNAME") or observation.notice.get("NEWSSUB") or item.event_summary
    if subject in ("General", "Others"):
        subject = item.event_summary
    question = f"{item.security.ticker} / {item.source_record_id} ({subject}) — {question}"
    # Unclear procedural notices remain open. Ambiguous economic significance is never demoted.
    consequential = bool(priority or item.review_evidence or item.security.identity_gap
                         or not procedural_open)
    return item.model_copy(update=dict(exact_unanswered_question=question, why_it_matters=why,
        next_checkpoint=f"Verify document {item.source_record_id} at the next evidence review",
        is_consequential=consequential, research_priority="Priority" if priority else "Standard"))
