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

# Procedural classification requires a positively identified, single-purpose notice.
# Any competing material disclosure overrides the routine rule, including in MORE.
_SENSITIVE = re.compile(
    r"\b(?:earnings|call transcript|presentations?|results?|guidance|order\w*|transaction\w*|"
    r"acquisition\w*|allot\w*|dividend\w*|restructur\w*|issue of|funds?|capital|esop\w*|"
    r"penalty|show cause|default\w*|regulatory|court|litigation|tax|credit|rating\w*|"
    r"insolvency|suspension|merger|buyback|approval\w*|profit\w*|sales|revenue|"
    r"pledge\w*|voting|outcome|board meeting|revis\w*|amend\w*|cancel\w*|update|"
    r"transcript|recording|proceedings|resignation|change in|disposal|investments?)\b|₹|%",
    re.I)
_PARTY = r"(?:(?:institutional |financial )?(?:institutions?|analysts?|investors?)(?:['’]+s?)?(?:\(s\))?)"
_DAY = (r"(?:(?:[a-z]+day, )?(?:[a-z]{3,9} \d{1,2}(?:st|nd|rd|th)?|"
        r"\d{1,2}(?:st|nd|rd|th)?[./ -](?:[a-z]{3,9}|\d{1,2}))[.,/ -]+20\d\d)")
_MEET = re.compile(
    r"(?:(?:we hereby (?:submit|disclose) |please find (?:enclosed|attached) |"
    r"[a-z .&-]{2,70} limited has informed the exchange about ))?"
    r"(?:(?:advance )?intimation (?:of |for |regarding )?)?"
    r"(?:(?:the )?schedules? (?:of|for) )?"
    rf"(?:(?:{_PARTY}(?:(?: ?/ ?| and | or ){_PARTY}){{0,4}} meet(?:ings?)?)|"
    r"participation in investor conference|details of meeting scheduled with analysts ?/ ?institutional investors)"
    rf"(?: (?:(?:(?:scheduled |to be held )?on |- ){_DAY}))?"
    r"(?: on one[- ]to[- ]one basis)?[,]?")
_PROCEDURE = (
    (_MEET, "The exchange text only announces a meeting schedule. Check subsequent commentary separately."),
    (re.compile(r"(?:please find attached herewith )?(?:intimation (?:of|for) )?(?:the )?closure of trading window(?: for dealing in (?:shares|securities) of the company)?"),
     "The notice concerns insider trading-window administration only."),
    (re.compile(r"(?:submission of )?certificate under (?:regulation|reg\.?) 74\s*\(5\) of sebi "
                r"\(depositories and participants\) regulations,? 2018(?: for the quarter ended .{1,22})?"),
     "The notice records the depository reconciliation certificate only."),
)
_NEUTRAL = {"analyst / investor meet", "analyst / investor meet - intimation",
            "announcement under regulation 30 (lodr)-analyst / investor meet - intimation",
            "closure of trading window", "general"}


def procedural(row, parts):
    if str(row.get("CRITICALNEWS")) == "1" or _SENSITIVE.search(" ".join(parts)):
        return None
    broad = str(row.get("CATEGORYNAME") or "").lower()
    if broad == "insider trading / sast" and str(row.get("SUBCATNAME")).lower() == "closure of trading window":
        broad = "others"
    if broad not in {"", "company update", "others"}:
        return None
    headline = " ".join(str(row.get("HEADLINE") or "").lower().split()).rstrip(".")
    for pattern, reason in _PROCEDURE:
        if headline and pattern.fullmatch(headline) and all(
            part in _NEUTRAL or pattern.fullmatch(part) for part in parts
        ):
            return f"{reason} Exchange text: {headline}"
    return None


# Specific questions are queued for the primary filing; no price inputs are needed.
_RESEARCH = (
    (r"\b(?:postal ballot|scrutini[sz]er|egm|voting)\b",
     "Which resolutions were proposed or passed, and do they affect ownership, capital or related-party terms?",
     "The substance and voting outcome determine whether a proposal can proceed."),
    (r"\b(?:encumbrance|pledges?|sast|insider trading)\b",
     "Who changed ownership or encumbrance, by how many shares and what percentage before and after?",
     "Promoter exposure and free float can change even when gross turnover is small."),
    (r"\b(?:analyst|investor|conference) (?:meet\w*|calls?)\b",
     "Is this only a schedule, or did management publish new guidance, slides or commentary?",
     "A schedule alone does not establish any management statement."),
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
        reason = procedural(ann, parts)
        if reason:
            return reason, "", "", False
        for pattern, labels, reason in _ROUTINE:
            specifics = [part for part in parts if part not in labels]
            if specifics and all(re.fullmatch(pattern, part) for part in specifics):
                return reason, "", "", False

    metadata = " ".join(parts)
    for pattern, question, relevance in _RESEARCH:
        if re.search(pattern, metadata):
            return None, question, relevance, True
    return (
        None,
        "What event and effective date does the primary filing establish, and could it change the issuer's outlook?",
        "The available description does not establish the event's effect on the issuer.",
        critical or broad in {"corp. action", "corp action", "board meeting", "new listing"},
    )


def procedural_pending(row):
    category = str(row.get("SUBCATNAME") or "").casefold()
    text = " ".join(str(row.get(k) or "") for k in ("NEWSSUB", "HEADLINE", "MORE"))
    subject = _ISSUER_PREFIX.sub("", str(row.get("NEWSSUB") or "").casefold())
    if (category == subject == "closure of trading window" and not row.get("MORE")
            and str(row.get("CRITICALNEWS")) != "1"
            and str(row.get("CATEGORYNAME") or "").casefold() in {"", "company update", "others", "insider trading / sast"}
            and str(row.get("HEADLINE") or "").casefold().strip() in {"letter attached", "please refer enclosed file"}):
        return True
    return False


def procedural_body(row, pages):
    """Recognize only a complete single-purpose exchange enclosure, with a page citation."""
    if len(pages) != 1 or str(row.get("CRITICALNEWS")) == "1":
        return None
    metadata = " ".join(str(row.get(k) or "") for k in (
        "CATEGORYNAME", "SUBCATNAME", "HEADLINE", "NEWSSUB", "MORE"))
    text = " ".join(pages[0].split()).strip(" .")
    if (_SENSITIVE.search(metadata + " " + text) or not text or len(text) > 1400
            or str(row.get("CATEGORYNAME") or "").lower() not in {"", "others", "company update"}):
        return None
    # Require the whole page to match, including any applicable quarter or notice date.
    title = text.casefold()
    for rule, reason in _PROCEDURE:
        if rule.fullmatch(title):
            return f"{reason} Original attachment, page 1: {text}"
    return None
