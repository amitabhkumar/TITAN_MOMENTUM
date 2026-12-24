"""Resolve explicit dealing intervals. Keep unclear digits and competing disclosures open."""
from datetime import datetime, timedelta
import re
import unicodedata


def window(pages, published, summary):
    from titan.pipeline.filing_review import decision
    if not 1 <= len(pages) <= 2:
        return None
    s = unicodedata.normalize("NFKC", " ".join(pages)).lower()
    s = " ".join(s.split())
    if len(s) > 6000 or re.search(
            r"warrant|dividend|buy.?back|bonus|merger|acquisition|postal ballot|penalty|allotment|"
            r"fund.?raising|rights issue|capital rais|amendment to the notice|revis(?:ion|ed)|"
            r"order received|resign|approved|postpon|cancell|immediate effect|re-opened on|"
            r"appointed|financing|capital reduction|material event|net profit|conference call|"
            r"meeting.{0,80}(?:held on |scheduled on |convened on )",s+" "+summary.lower()):
        return None
    s = re.sub(r"\b20\s*2\s*(\d)\b",r"202\1",s)
    s = re.sub(r"(?<=\d)\s*(?:st|th|nd|rd)\b", " ",s)
    s = re.sub(r"\b0\s+1\b","01",s)
    s = re.sub(r"\b4\s+8\b","48",s)
    s = re.sub(r"\bh\s+ours\b","hours",s)
    s = re.sub(r"\b(?:financial\s+r\s*esults|financia\s+l results)\b","financial results",s)
    s = " ".join(s.replace(","," ").replace(". "," ").split())
    if not (re.search(r"trading window|window for (?:trading|dealing)",s)
            and re.search(r"designated|insider|connected persons?|immediate relative",s)
            and re.search(r"financial results|quarterly results|audited results",s)):
        return None
    start = re.search(
        r"(?:closed|closure|close |restricted|commence).{0,190}?(?:from|w\W*e\W*f\W*)\s*"
        r"(?:today i\W*e\W*)?(?:(?:monday|tuesday|wednesday|thursday|friday|saturday|sunday) )?"
        r"((?:(?:0?[1-9]|[12]\d|3[01])\s*(?:day of )?[a-z]{3,9}|[a-z]{3,9} (?:0?[1-9]|[12]\d|3[01])) 20\d\d)",s)
    if not start:
        return None
    dates = []
    for fmt in ("%d %B %Y","%B %d %Y","%d %b %Y","%b %d %Y"):
        try:
            dates.append(datetime.strptime(start[1],fmt).date())
        except ValueError:
            pass
    if not dates or len(set(dates)) != 1:
        return None
    date = dates[0]
    issue = datetime.fromisoformat(published).date()
    if date < issue or date > issue + timedelta(days=32):
        return None
    q = (issue.month + 2) // 3
    next_q = datetime(issue.year + (q == 4), 1 if q == 4 else q * 3 + 1, 1).date()
    end = next_q - timedelta(days=1)
    if not (date <= next_q and any(re.search(r"\b"+end.strftime(f).lower()+r"\b",s)
                                   for f in ("%d %B %Y","%B %d %Y"))):
        return None
    first = next_q.strftime("%B").lower()
    quarter = end.strftime("%B").lower()
    refs = re.findall(r"\b(?:0?1\s*"+first+"|"+first+r" 0?1) (20\d\d)\b",s)
    ends = re.findall(r"\b(?:"+str(end.day)+r"\s*"+quarter+"|"+quarter+" "+str(end.day)+r") (20\d\d)\b",s)
    if set(refs) - {str(next_q.year)} or set(ends) - {str(end.year)}:
        return None
    tail = s[start.end():start.end()+550]
    if (re.search(r"\b(?:january|february|march|april|may|june|july|august|september|october|november|december) "
                  r"\d{1,2} 20\d{2}", tail.replace(end.strftime("%B %d %Y").lower(),""))
            or not re.search(r"\b48\s*(?:\(?forty\s*[- ]?\s*eight\)?)?\s*(?:hours?|hrs?)\b",tail)
            or not re.search(r"announc|declar|disseminat|publ(?:ic|ish)|communicat",tail)
            or re.search(r"after (?:the )?(?:conclusion|board meeting)|both days inclusive|date of (?:the )?board meeting",tail[:125])):
        return None
    if not re.search(r"(?:48.{0,70}(?:declar|disseminat|announc|publ|communicat)|"
                     r"(?:declar|disseminat|announc|publ|communicat).{0,190}48.{0,28}thereafter)",tail):
        return None
    return decision("Insider trading window",
                    dict(start=date.isoformat(), quarter_end=end.isoformat(),
                         terms=s[start.start():start.end()+420], source_pages=list(range(1,len(pages)+1))),
                    "The issuer restricts designated dealing from "+date.isoformat()+
                    " through the stated 48-hour results interval.",
                    "Future results can change expectations. This notice records the dealing restriction.",
                    "Results and the actual reopening time remain unverified.",
                    "Check the dated results announcement and any amendments.", routine=True)
