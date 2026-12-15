"""Attach source passages without treating an extracted document as a completed assessment."""
from collections import defaultdict
import json

from titan.common.identity import bse_disclosure, nse_disclosure
from titan.ingest.announcements import nse_row
from titan.ingest.filing_bodies import document_url, verified_body
from titan.pipeline.listings import deal_security, instant, unresolved
from titan.schemas.research import Provenance
from titan.schemas.sop_v3_models import PendingItem


def attach(staged, item, raw, venue, cutoff):
    proof = item.provenance
    expected = document_url(venue, item.attachment)
    if expected:
        proof.source_url = expected
    entry = staged.filing_cache.get(proof.version_id)
    if not entry or not cutoff:
        return
    try:
        pdf, text = verified_body(staged.staging_dir / "filing_evidence", entry, cutoff,
                                   expected, proof.earliest_public_at)
        extract = json.loads(text)
        passages = extract["source_passages"]
        if not extract.get("pages") or not all(isinstance(p, str) for p in extract["pages"]):
            raise ValueError("No verifiable text pages")
        reader = bse_disclosure if venue == "BSE" else nse_disclosure
        identity = reader(raw, body_sha256=entry["sha256"])
    except (ValueError, KeyError, TypeError, OSError) as exc:
        staged.price_load_errors.append(f"{item.source_record_id} filing unavailable. {entry.get('gap', str(exc))}")
        return
    proof.version_id = identity.version_id
    proof.retrieved_at = instant(entry["retrieved_at"])
    proof.available_at = max(t for t in (proof.available_at, instant(entry["available_at"])) if t)
    proof.source_sha256 = entry["sha256"]
    staged.notice_bodies[identity.version_id] = (pdf, text)
    if not item.review_evidence:
        # Text extraction is not an analyst sign-off.
        proof.read_level = "Headline only"
        proof.locator = f"{item.attachment} / extracted passages with page references"
    for i, fact in enumerate(passages):
        item.review_evidence[f"page {fact['page']} passage {i+1}"] = fact["text"]


def nse_items(staged, detected, cutoff):
    receipt = staged.nse_announcement_evidence
    for raw in staged.nse_announcements:
        identity, notice, public = nse_row(raw)
        symbol = raw["symbol"].strip().upper()
        sec = deal_security(staged, symbol, raw.get("sm_name"))
        if raw.get("isin") and sec.isin and str(raw["isin"]).strip().upper() != sec.isin:
            sec = unresolved("NSE", symbol, raw.get("sm_name"), "Filing ISIN differs from master", True)
        attachment = notice.get("ATTACHMENTNAME") or ""
        retrieved = instant(receipt.get("retrieved_at"))
        if not retrieved or cutoff and retrieved > cutoff:
            continue
        item = PendingItem(pending_id="pending."+identity.event_id, event_id=identity.event_id,
            security=sec, event_summary=notice["HEADLINE"] or "NSE filing without a subject",
            source="NSE_ANNOUNCEMENTS", source_record_id=str(raw.get("seq_id") or raw.get("seqId")),
            public_time=public.isoformat(), attachment=attachment, lineage_id=identity.lineage_id,
            exact_unanswered_question="", why_it_matters="", next_checkpoint="Next filing review",
            provenance=Provenance(source_identity=identity.source_identity, version_id=identity.version_id,
                detected_at=detected, retrieved_at=retrieved, available_at=retrieved, earliest_public_at=public,
                source_url=receipt["source_url"], locator=attachment or identity.source_identity,
                read_level="Headline only"))
        attach(staged, item, raw, "NSE", cutoff)
        yield item, notice


def reconcile_copies(groups, data):
    # Match one-to-one only. Repeated attachments within a venue may represent separate premises.
    matches = defaultdict(lambda: defaultdict(list))
    for key, items in groups.items():
        item = items[0].item
        if len(items) == 1 and item.security.isin and item.provenance.source_sha256:
            matches[item.security.isin, item.provenance.source_sha256][item.source].append(key)
    for pair in matches.values():
        if len(pair) != 2 or any(len(keys) != 1 for keys in pair.values()):
            continue
        left, right = sorted((keys[0] for keys in pair.values()), key=lambda k: (
            groups[k][0].item.provenance.earliest_public_at, k))
        source = groups.pop(right)[0].item
        data.linked_releases[left] = source.model_dump(mode="json")
