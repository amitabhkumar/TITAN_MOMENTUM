"""Pre-triage BSE notice metadata. Research decisions require evidence from the filing."""
import re


# The exchange prefixes NEWSSUB with issuer name and six-digit scrip code.
_ISSUER_PREFIX = re.compile(r"^.*?\s+-\s+\d{6}\s+-\s+")
_WINDOW = (
    r"(?:intimation (?:of|regarding) (?:the )?)?"
    r"(?:closure of (?:the )?trading window|trading window closure|"
    r"(?:the )?trading window (?:is|will (?:be|remain)|shall (?:be|remain)) closed)"
    r"(?: (?:ahead of|pending|until|till) (?:48 hours after )?"
    r"(?:(?:the )?(?:declaration|publication|announcement) of )?"
    r"(?:the )?(?:quarterly |annual |audited |unaudited )*(?:financial )?results)?"
)
_CERTIFICATE = (
    r"(?:(?:intimation|notice|newspaper advertisement) (?:of|regarding) )?"
    r"(?:(?:loss of|lost|issuance of duplicate|issue of duplicate) (?:a )?share certificates?"
    r"|share certificates? (?:lost|reported lost))"
)
_SHARE_TRANSFER = (
    r"(?:(?:copy of )?newspaper (?:publication|clippings?|advertisement)|intimation|advertisement)"
    r" (?:regarding|for|relating to|related with) (?:the )?(?:opening of )?(?:a )?special window "
    r"for (?:transfer and demateriali[sz]ation of physical (?:shares|securities)|"
    r"re-?lodgement of physical shares)"
)
_ANALYST = r"(?:institutional )?(?:investors?|analysts?)(?:\s*/\s*(?:institutional )?(?:investors?|analysts?))?"
_SCHEDULE = (
    rf"(?:intimation of (?:schedule of )?|schedule of ){_ANALYST} (?:meet|meetings?)"
    r"(?: scheduled for [a-z]{3,9} \d{1,2}, \d{4})?"
)
_ROUTINE = (
    (_WINDOW, (), "The notice only specifies the closure of the insiders’ trading window."),
    (_CERTIFICATE, (), "The notice only reports a lost or replacement shareholder certificate."),
    (_SHARE_TRANSFER, (), "The publication only explains the transfer or dematerialisation window for physical shareholders."),
    (_SCHEDULE, ("analyst / investor meet", "announcement under regulation 30 (lodr)-analyst / investor meet - intimation"),
     "The notice only schedules an analyst or investor meeting."),
)
# Wrappers carry no independent description. At least one substantive field must
# positively describe the procedural event before it can be classified as routine.
_WRAPPERS = {
    "general", "newspaper publication",
    "announcement under regulation 30 (lodr)-newspaper publication",
}

# Specific questions are queued for the primary filing; no price inputs are needed.
_RESEARCH = (
    (r"\b(?:penalt\w*|fine imposed|defaults?|show[- ]cause|notices? of demand|demand orders?|"
     r"tax demand|tribunal|court order|(?:regulatory|sebi|rbi) (?:orders?|actions?|approvals?|decisions?)|insolvency|"
     r"credit rating|downgrad\w*|suspension|surrender of (?:its |the )?(?:licen[cs]e|registration|cor))\b",
     "What did the authority or rating agency decide, when does it apply, and what exposure is affected?",
     "Legal or credit action can change operating permissions, funding costs or cash obligations."),
    (r"\b(?:financial results?|quarterly results?|annual results?|earnings|guidance|"
     r"profits?|revenues?|monthly business updates?|dividends?)\b",
     "What results, guidance or distribution did the issuer disclose, and how do the figures compare with the prior period or stated expectation?",
     "The figures and timing can change expected earnings or cash distributions."),
    (r"\b(?:orders?|contracts?|tenders?|letters? of (?:award|intent)|projects? awarded|"
     r"memorandum of understanding|commissioning|capacity (?:addition|expansion)|capex|"
     r"strikes?|lockouts?|shutdowns?)\b",
     "What commitment or operational change is confirmed, on what timetable, and at what scale versus revenue or capacity?",
     "Contract terms, execution risk and scale determine the earnings exposure."),
    (r"\b(?:acqui[rs]\w*|transactions?|mergers?|amalgamation|joint ventures?|buy[- ]?backs?|"
     r"open offers?|allotments?|preferential issue|rights issue|issue of securities|qip|"
     r"qualified institutions? placement|fund[- ]?raising|rais(?:e|ing) (?:of )?(?:funds|capital)|"
     r"placements?|sast|restructuring|scheme of arrangement|stock split|disinvestment)\b",
     "What transaction or financing is proposed or binding, on what terms, and how large is it relative to the issuer?",
     "The terms can change ownership, dilution, control or funding."),
    (r"\b(?:board meeting outcome|outcome of (?:the )?board meeting|outcome without intimation|"
     r"(?:change in|resignation of) (?:management|directorate|director|chief financial officer|"
     r"statutory auditor)|investor presentation|earnings call transcript)\b",
     "What decision or new information does the filing disclose, when is it effective, and what changes for the issuer?",
     "A board decision, management change or presentation can contain a time-sensitive development."),
)


# A question guides document review. It cannot establish a fact or a prediction.
_FOLLOW_UP = (
    (r"\b(?:financial outlook|business (?:and financial )?outlook|revis\w* (?:the )?outlook|"
     r"profit warning|guidance (?:revision|cut|update)|margin guidance|revised guidance|"
     r"withdraw\w* .{0,10}guidance)\b",
     "What changed versus the previous dated guidance? Check the period, scope, sales, margins, cash, one-offs and prior response.",
     "A changed outlook can alter expected earnings even before price or volume responds."),
    (r"\b(?:proposed acquisition|acquisition of|investment in|investment restructuring|"
     r"preferential allotment|scheme of arrangement|disinvestment|demerger|equity infusion)\b",
     "What transaction or financing is proposed or binding? Verify the target, earlier terms, consideration, approvals, dilution, control and funding.",
     "Consideration, attribution, control and funding determine exposure."),
    (r"\b(?:resignation|resigned|director appointment|auditor change)\b",
     "Which officer, director or auditor changed? Check the role, acceptance, effective date, reason, replacement and conflicting notices.",
     "Leadership, governance and reporting continuity may be affected."),
    (r"(?:clarification|clarify).{0,100}(?:movement|spurt|price|volume|media)|"
     r"(?:volume|price).{0,35}clarification",
     "Which dated enquiry does the signed response address? What does the issuer confirm or deny and did it issue an amendment?",
     "The response may change the interpretation of unusual activity."),
    (r"\b(?:contracts? awarded|orders? (?:worth|for (?:the )?supply)|export orders?|"
     r"letters? of (?:acceptance|award|intent)|work orders?|purchase orders?|bagging)\b",
     "Is this a bid, acceptance or binding incremental award? Compare attributable value, taxes, duration and annual sales with prior disclosures.",
     "Execution, timing and attribution determine the scale of the commitment."),
)
_WINDOW_CHECK = (
    "Does the filing only restrict insider trading? Verify the reporting period, start year, reopening condition and any conflicting dates. Check for a separate result or binding decision.",
    "A reference to results can describe the reopening condition. The underlying document may contain additional business.",
)


def _specific_review(metadata, broad, parts, default):
    """Retain mixed disclosures and existing priority without inferring a result from a date."""
    window = bool(re.search(r"\btrading window\b|\bwindow for (?:dealing|trading)", metadata))
    topics = [(q, why) for pattern, q, why in _FOLLOW_UP if re.search(pattern, metadata)]
    if not (window or topics):
        return default
    actions = [entry for entry in _RESEARCH if re.search(entry[0], metadata)]
    # An independently signalled authority action, reported result or financing
    # remains visible even when a more specific question takes precedence.
    for pattern, question, reason in actions:
        if question == _RESEARCH[0][1]:
            if not re.search(r"\b(?:penalt\w*|tax|court|tribunal|sebi order|regulatory action|"
                             r"rating|rbi|insolvency|show[- ]cause|demand|licen[sc]e|default\w*)\b", metadata):
                continue
        elif question == _RESEARCH[1][1]:
            if (window and broad not in {"result", "financial results"}
                    and not any(p in {"result", "financial results", "quarterly results"} for p in parts)
                    and not re.search(r"\b(?:revenue|profit|ebitda|guidance|dividends?|"
                                      r"approved|adopted|announced results)\b", metadata)):
                continue
        elif question == _RESEARCH[2][1]:
            if any(q == _FOLLOW_UP[4][1] for q, _ in topics):
                continue
        elif question == _RESEARCH[3][1]:
            if any(q == _FOLLOW_UP[1][1] for q, _ in topics):
                continue
        elif not re.search(r"\b(?:board meeting outcome|outcome of (?:the )?board meeting|"
                           r"investor presentation|earnings call transcript)\b", metadata):
            continue
        topics.append((question, reason))
    priority = default[3] or bool(topics)
    if window:
        topics.append(_WINDOW_CHECK)
    return None, " ".join(q for q, _ in topics), " ".join(why for _, why in topics), priority



def classify_bse_notice(ann: dict) -> tuple[str | None, str, str, bool]:
    """Return routine reason, unanswered question, relevance, and research priority."""
    parts = []
    for key in ("NEWSSUB", "HEADLINE", "MORE"):
        value = " ".join(str(ann.get(key) or "").casefold().split())
        if key == "NEWSSUB":
            value = _ISSUER_PREFIX.sub("", value)
        value = value.removesuffix(".").strip()
        if value and value not in _WRAPPERS:
            parts.append(value)

    has_description = bool(parts)
    category = " ".join(str(ann.get("SUBCATNAME") or "").casefold().split())
    if category and category not in _WRAPPERS:
        parts.append(category)
    # These are substantive exchange categories even when the subject is procedural.
    broad = str(ann.get("CATEGORYNAME") or "").strip().casefold()
    if broad in {"result", "financial results", "corp. action", "corp action", "board meeting", "new listing"}:
        parts.append("financial results" if broad == "result" else broad)
    critical = str(ann.get("CRITICALNEWS") or "").strip() == "1"
    if has_description and not critical:
        for pattern, labels, reason in _ROUTINE:
            specifics = [part for part in parts if part not in labels]
            if specifics and all(re.fullmatch(pattern, part) for part in specifics):
                return reason, "", "", False

    metadata = " ".join(parts)
    for pattern, question, relevance in _RESEARCH:
        if re.search(pattern, metadata):
            return _specific_review(metadata, broad, parts, (None, question, relevance, True))
    default = (
        None,
        "What event and effective date does the primary filing establish, and could it change the issuer's outlook?",
        "The available description does not establish the event's effect on the issuer.",
        critical or broad in {"corp. action", "corp action", "board meeting", "new listing"},
    )
    return _specific_review(metadata, broad, parts, default)
