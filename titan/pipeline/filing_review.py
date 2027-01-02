"""Read completed dated exchange notices. Never certify ownership, access or settlement."""
from datetime import datetime
from hashlib import sha256
import re


def match(pattern, s):
    return re.search(pattern, s, re.I)


def excerpt(pages, pattern):
    for i, text in enumerate(pages, 1):
        found = match(pattern, text)
        if found:
            return dict(page=i, passage=text[max(0,found.start()-95):found.end()+330])
    return None


def inspect_pages(pages):
    """Find decision language and terms together. Preserve the page of every passage."""
    patterns = {
        "result":r"profit after tax|net profit|revenue from operations|total income|EBITDA",
        "application":r"\b(application filed|applied for|seeking approval|proposed to|intend[s]? to)\b",
        "authorisation":r"\b(board .{0,55}approv\w*|resolved to|sanctioned|has approved|passed by|consent of|recommend(?:ed|ation))\b",
        "scope":r"\b(incremental|aggregate|total value|value of the order|equity share capital|subsidiary|joint venture|enterprise value)\b",
        "change":r"\b(allotted|resigned|appointed|re-appointed|commissioned|awarded|has received|completed|acquired|disposed|sold|transferred)\b",
        "finance":r"([₹]|Rs[.]?|INR|USD)\s*[\d,]+(?:[.]\d+)?\s*(?:crores?|lakhs?|million|billion)?",
        "exposure":r"(\d[\d,.]*\s*(?:%|per cent|equity shares|shares|warrants|NCDs))",
        "risk":r"\b(stayed|dismissed|penalty|arbitration|litigation|fine imposed|demand order|downgrad\w+|upgrade\w*|reaffirm\w+|outlook)\b",
        "meeting":r"\b(to be held|scheduled (?:on|for)|will be held|to consider|meet(?:ing)? with|analysts? meet|commenced at|concluded at)\b",
        "condition":r"\b(subject to|conditional upon|pending|provisional|in principle|in-principle|no material|no impact|non-binding|effective from|with effect from)\b",
        "movement":r"\b(clarification|movement in price|movement in volume|unpublished price sensitive information)\b",
        "window":r"trading window|window for trading|window for dealing",
        "holder":r"(after the (?:said )?(?:acquisition|sale|disposal)|post.acquisition|pre.acquisition|before the (?:said )?(?:acquisition|sale|disposal))",
        "settlement":r"(short delivery|final settlement|debit(?:ed)? from|close.out|clearing corporation|demat account)",
        "timing":r"(?:effective (?:from|date)|w[.]?e[.]?f|with effect|applicable from|from [A-Za-z]+,?\s+\d{1,2}|on December|on \d{1,2}\w*\s+Dec)"
    }
    return {name:r for name, pattern in patterns.items() if (r:=excerpt(pages, pattern))}


def decision(kind, facts, mechanism, opposing, need, checkpoint, *, routine=False):
    return dict(status="Routine" if routine else "Assessed", event_class=kind, facts=facts,
                mechanism=mechanism, opposing=opposing, gaps=[need], next_check=checkpoint,
                materiality="Unverified" if not routine else "Administrative only",
                surprise="Unknown", direction="Uncertain" if not routine else "No research direction")


def assess(row, body, date_floor):
    """Only one supported, bounded conclusion. A partial body never supports a result."""
    pages = body["pages"]
    title = row["subject"].split(" - ", 2)[-1]
    text = " ".join(pages)
    if not body["complete"] or not pages or len(pages) != body["count"]:
        return dict(status="Pending", reason="Document extraction incomplete")
    if any(len(re.sub(r"\s+", "", s)) < 65 or s.count("\ufffd") > 5 for s in pages):
        return dict(status="Pending", reason="Page text sparse or damaged")
    if len(text) < 260 or not re.search(r"[A-Za-z]{4}",text):
        return dict(status="Pending", reason="Insufficient legible text")
    # Identifier in correspondence or dated BSE link plus a distinctive issuer name.
    terms = [w for w in re.findall("[a-z0-9]+",row["subject"].split(" - ")[0].lower())
             if len(w)>=4 and w not in ("company","limited","industries","india","private","securities","financial","enterprises","corporation")]
    if not (row["code"] in text or (row.get("isin") and row["isin"] in text) or (terms and terms[0] in text.lower())):
        return dict(status="Pending", reason="Issuer reference in body unconfirmed")
    year = datetime.fromisoformat(date_floor).year
    if not match(str(year), text):
        return dict(status="Pending", reason="Document year unconfirmed")
    if match(r"corrigendum|typographical|inadvertent|in continuation .{0,80}revis(?:ed|ion)",text):
        return dict(status="Pending", reason="Amendment requires comparison with the original")
    from titan.pipeline.filing_terms import terms as dated_terms
    scoped = dated_terms(row, title, pages, date_floor)
    if scoped:
        return scoped
    if match(r"(closure|closing|intimation|close).{0,32}trading window|trading window.{0,25}(clos|intimation)",title):
        s = re.sub(r"[,.º°‘’/-]|(?<=\d)(?:st|rd|th|nd)\b", " ",text.lower())
        s = re.sub(r"48\s*\(forty eight\)|forty eight\s*\(48\)|\(48\)", "48", " ".join(s.split()))
        dates = re.findall(r"(?:\b0?1\s*(?:jan(?:uary)?|0?1)|jan(?:uary)?\s*0?1)\s*(20\d\d)\b",s)
        quarter = re.findall(r"(?:31\s*(?:dec(?:ember)?|12)|dec(?:ember)?\s*31)\s*(20\d\d)\b",s)
        changes = r"fund.?rais|raising (?:of )?(?:fund|capital)|warrants?|bonus issue|share split|merger|acquisition|allotment|buy.?back|dividend|acquired|dispos(?:al|ed)|rights issue|penalty|resignation|preferential|order (?:of|received)|material (?:development|event)|approved (?:the|a) (?:scheme|proposal)|profit after|revenue from|appointed as|investor (?:meet|presentation)|postal ballot|appointment of|credit rating|board .{0,65}(?:will be held on|scheduled on|scheduled to be held on)"
        if (len(pages)<=2 and len(text)<6000 and not match(changes,text+" "+row["summary"])
                and match(r"trading window|window for (?:trading|dealing)",s)
                and match(r"designated|immediate relatives|insiders?|connected person",s)
                and match(r"closed|clos(?:ure|ing)",s) and match(r"(?:48|forty eight)\s*(?:hour|hr)",s)
                and match(r"(?:financial|audited|quarterly|consolidated) results",s)
                and not match(r"immediate effect|both days inclusive|31st jan|31 january",text) and date_floor[5:7]=="12" and set(dates)=={str(year+1)}
                and not set(quarter) - {str(year)}):
            return decision("Insider trading window",
                            f"The filing limits dealing by designated persons from 1 January {year+1} through the stated 48-hour results interval.",
                            "Internal dealing restriction. No separate capital, operating or results decision identified in the notice.",
                            "The eventual results can change the outlook. Their release is a separate event.",
                            "Results not supplied by this notice.", "Check the results announcement and any amended dates.", routine=True)
        from titan.pipeline.notice_terms import window
        bounded = window(pages, date_floor, row.get("summary", ""))
        if bounded:
            return bounded
        return dict(status="Pending",reason="Confirm window dates, end condition or competing disclosure")
    approved = r"\b(approved|approval was granted|the board has decided|has allotted|board has recommended)\b"
    if match(r"board meeting intimation|intimation of (?:the )?board meeting|prior intimation.{0,25}board",title):
        hit=excerpt(pages,r"(?:scheduled|will be held|to be held|is proposed to be held).{0,110}(?:Dec|Jan|[.]\d{2}[.])\w*.{0,22}20\d{2}")
        agenda=excerpt(pages,r"(?:to consider|discuss|agenda|inter.?alia|to take on record)")
        if hit and agenda and not match(approved,text) and not match(r"adjourn|cancel|postpon|reschedul",text):
            return decision("Meeting notice", [hit,agenda],
                            "A dated agenda creates a decision point. Proposal terms may affect financing or operations only if adopted.",
                            "The board can defer, change or reject the proposal.", "Decision, binding terms and effect unresolved.",
                            "Check the dated outcome against this agenda.")
    if match(r"analyst|investor (?:meet|interaction)|schedule of (?:investor|institutional)",title) and match(r"intimation|schedule",title):
        meeting=excerpt(pages,r"(?:schedule|will (?:be |participate|attend)|propose[sd]? to|meeting is scheduled|interact).{0,210}(?:dec|jan|20\d\d)")
        if meeting and match(r"investor|analyst",text) and not match(r"transcript|already held|took place|meeting was held|audio recording|reschedul|cancel|investor presentation enclosed|profit after tax|revenue from",text):
            return decision("Investor meeting notice",meeting,
                            "The notice establishes an opportunity for management communication. Participation and guidance remain unconfirmed.",
                            "A meeting can repeat public information or be cancelled.", "No new guidance established by this schedule.",
                            "Check the announced date and any subsequently published recording or transcript.")
    if match(r"credit rating",title):
        hit=excerpt(pages,r"(?:has (?:reaffirmed|upgraded|downgraded|assigned)|rating (?:has been |is )?(?:reaffirmed|upgraded|downgraded)|(?:reaffirmed|upgraded|downgraded) (?:the |its )?(?:rating|long.term|short.term))")
        rating=excerpt(pages,r"\b(?:CARE|CRISIL|IND|ICRA|ACUITE|IVR|BWR|INFOMERICS)[\]\s:]{0,8}(?:A[1-4]|A{1,3}|BBB|BB|B|C|D)(?:[+\-]|\b)")
        facility=excerpt(pages,r"bank facilit|non.convertible debenture|working capital facilit|commercial paper|term loan|bank loan|debt instrument")
        if hit and rating and facility and not match(r"subsidiary|withdrawn|withdrawal|issuer not coopera|provisional|rating watch|proposed to|under review",text):
            return decision("Credit assessment",[hit,rating,facility],
                            "The agency action identifies the credit terms of the stated facility. It can affect refinancing access or pricing.",
                            "A grade does not establish a change in actual interest expense or operating earnings.",
                            "Outstanding use and repricing terms remain unknown.", "Compare the next financing terms and any subsequent rating action.")
    if match(r"change in management|appointment of|resignation of",title):
        action=excerpt(pages,r"\b(?:has appointed|has approved (?:the )?appointment|appointment of (?:mr|ms|mrs|shri|dr)|has tendered (?:his|her) resignation|has resigned|resignation of (?:mr|ms|mrs|shri|dr))")
        role=excerpt(pages,r"company secretary|compliance officer|financial officer|executive officer|senior management|independent director|managing director|whole.time director|additional director")
        date=excerpt(pages,r"(?:w\.?e\.?f\.?|effective|with effect|close of business|business hours).{0,86}20\d{2}")
        if action and date and role and not match(r"fund.rais|issues? of securities|scheme of arrangement|preferential (?:issue|allotment)|resignations? due to fraud|net profit|dividend|rights issue|acquisition of",text):
            return decision("Management transition",[action,role,date],
                            "The disclosed change transfers responsibility for the specified role. Continuity depends on handover and authority.",
                            "Delegation or an orderly succession can limit disruption.", "No earnings effect established. Verify any pending approvals.",
                            "Check implementation and responsibility after the stated effective date.")
    if match(r"30\s*\(5\)|outcome of board meeting",title) and match(r"30\s*\(5\)",text) and match(r"authori[sz]ed.{0,110}materiality",text) and len(pages)==1 and not match(r"raised|issuance|appointment|resignation|dividend|results for",text):
        return decision("Disclosure authority",excerpt(pages,r"authori[sz]ed.{0,110}materiality"),
                        "Contact and authority for exchange reporting were specified. No new operating action identified.",
                        "A related board decision may be separately reportable.", "Read any separate board outcome independently.",
                        "Review subsequent material disclosures.",routine=True)
    return dict(status="Pending", reason="Material terms, scope, timing or comparisons need further corroboration")
