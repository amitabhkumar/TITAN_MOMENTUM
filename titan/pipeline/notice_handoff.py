"""Prepare corrected observations before freezing, then bind them to the same digest."""
from titan.pipeline import corrected_notices


def live_facts(ann):
    def value(*keys):
        return str(next((ann[k] for k in keys if ann.get(k)), "")).strip()

    return dict(news_id=value("NEWSID"), scrip_code=value("SCRIP_CD"),
                company_name=value("SLONGNAME"),
                news_dt=value("DissemDT", "NEWS_DT", "DT_TM"),
                subject=value("NEWSSUB", "HEADLINE"),
                exchange_summary=value("MORE", "HEADLINE"),
                category=value("CATEGORYNAME"), attachment=value("ATTACHMENTNAME"))


def prepare(client, cutoff, day, staged):
    if client is None:
        return None
    rows = [live_facts(ann) for ann in getattr(staged, "bse_announcements", ()) or ()]
    result = corrected_notices.load(client, cutoff, day, rows)
    if result:
        result["comparison_scope"] = "ADMITTED_ROWS" if rows else "NO_LIVE_ROWS_TO_COMPARE"
    return result


def needs_review(result):
    if not result:
        return False
    if result["records"] or result["status"] == "HELD":
        return True
    # A complete independent match can retire the carry-forward work. It does
    # not change the old capture status or satisfy any live coverage check.
    counts = result["counts"]
    return (counts.get("matched_live", 0) != counts.get("observed") or
            any(gap["reason"] != "INCOMPLETE_CAPTURE" for gap in result["gaps"]))


def bind(payload, result):
    """Add only uncredited review work. Never inflate native totals or alter the live queue."""
    if result is None:
        return
    if any(result.get(k) is not False for k in corrected_notices.GUARDS if k != "scope") or (
            result.get("scope") != "RESEARCH_ONLY"):
        raise ValueError("Invalid corrected notice authority")
    announcements = payload["incoming_evidence"]["bse_announcements"]
    existing = {r["news_id"].strip().lower() for r in announcements["rows"]}
    carried = [r["news_id"].strip().lower() for r in result["records"]]
    if (not all(carried) or len(set(carried)) != len(carried) or set(carried) & existing
            or len(carried) != result["counts"].get("carried", 0)
            or (result["status"] == "HELD" and carried)):
        raise ValueError("Invalid corrected notice inventory")
    # Add questions only to separately labelled, uncredited evidence. The
    # authenticated material, rows, counts and publication gates stay intact.
    from titan.pipeline.bse_triage import classify_bse_notice
    review = []
    for item in result["records"]:
        if not (item.get("subject") or item.get("exchange_summary")):
            continue
        routine, question, why, priority = classify_bse_notice({
            "NEWSSUB": item.get("subject"), "HEADLINE": item.get("exchange_summary"),
            "CATEGORYNAME": item.get("category")})
        if routine:
            question = "Does the signed body contain a separate decision, correction or conflicting effective date?"
            why = "A procedural label does not verify the contents of an unread filing."
        review.append(dict(news_id=item["news_id"], question=question, why=why,
                           priority="Priority" if priority else "Standard"))
    if review:
        announcements["corrected_review_questions"] = review
    announcements["corrected_observations"] = result
    payload["triage_summary"]["corrected_notice_review"] = dict(
        date=result["day"], status=result["status"], needs_review=needs_review(result),
        pending_news_ids=carried, pending_count=len(carried), gaps=result["gaps"],
        pointer_sha256=result["sources"].get("pointer_sha256"),
        instruction="Check issuer, original evidence, conflicts and materiality before assessment. "
                    "These observations do not establish live coverage, trade eligibility or a forecast.",
        **corrected_notices.GUARDS)
