"""Distinguish the publication clock from the reporting-period clock."""
from collections import defaultdict
from datetime import datetime
from urllib.parse import urljoin, urlsplit
from zoneinfo import ZoneInfo
import re

IST = ZoneInfo("Asia/Kolkata")


def plan(rows, cutoff):
    if cutoff.tzinfo is None:
        raise ValueError("Undated ownership cutoff")
    issuers = defaultdict(dict)
    for r in rows:
        code = str(r["FLD_ScripCode"])
        t = datetime.fromisoformat(r["D"])
        t = t.replace(tzinfo=IST) if t.tzinfo is None else t.astimezone(IST)
        if t > cutoff:
            continue
        period = datetime.fromisoformat(r["EndDate"]).date()
        url = urljoin("https://www.bseindia.com/", r["XBRLAttachment"])
        u = urlsplit(url)
        if (not re.fullmatch(r"\d{6}", code) or u.scheme != "https"
                or u.netloc not in ("www.bseindia.com", "bseindia.com")
                or u.query or u.fragment or not re.search("/" + code + r"_[^/]+\.html$", u.path, re.I)):
            raise ValueError("Unbound filing URL")
        item = dict(scrip_code=code, url=url, publication_time=r["D"], quarter=r["sQtrName"],
                    index_end_date=r["EndDate"], issuer=r["Company_NAme"])
        rec = (t, period, item)
        if issuers[code].setdefault(url, rec) != rec:
            raise ValueError("Conflicting index metadata for one filing")
    result = []
    for code in sorted(issuers):
        rows = list(issuers[code].values())
        last = max(r[0] for r in rows)
        end = max(r[1] for r in rows)
        revised = max(r[0] for r in rows if r[1] == end)
        tied = sum(t == last for t, _, _ in rows) > 1
        same_end = sum((p, t) == (end, revised) for t, p, _ in rows) > 1
        for t, p, item in sorted(rows, key=lambda r: r[2]["url"]):
            if t != last and (p, t) != (end, revised):
                continue
            result.append(dict(item, selection=dict(
                latest_disclosure=t == last, maximum_indexed_period=end.isoformat(),
                latest_period_candidate=(p, t) == (end, revised),
                earlier_period=p < end, tied_publication=tied and t == last,
                tied_revision=same_end and (p, t) == (end, revised),
                period_after_publication=p > t.date())))
    return result


def header(tables):
    pairs = [(str(x[0]).strip().casefold(), str(x[1]).strip())
             for x in (tables[0] if tables else ()) if len(x) == 2]
    def only(label):
        found = {v for key, v in pairs if key.startswith(label) and v}
        return found.pop() if len(found) == 1 else ""
    try:
        end = datetime.strptime(only('quarter ended'), '%d-%m-%Y').date().isoformat()
    except ValueError:
        end = ""
    return dict(body_code=only('scrip code'), body_isin=only('isin'),
                body_end=end, filing_type=only('type of report'))


def qualification(item, h, reference=None):
    """Return evidence status only. Never infer settlement or a current position."""
    reasons = []
    s = item['selection']
    for k in ('earlier_period', 'tied_publication', 'tied_revision', 'period_after_publication'):
        if s[k]:
            reasons.append(k)
    if h.get('body_code') != item['scrip_code']:
        reasons.append('issuer_mismatch')
    if not h.get('body_end') or h['body_end'] != item['index_end_date'][:10]:
        reasons.append('period_mismatch')
    if h.get('filing_type') not in ('Quarterly', 'Half yearly'):
        reasons.append('nonperiodic_or_unknown')
    isin = h.get('body_isin') or ''
    if not re.fullmatch(r'IN[A-Z0-9]{9}[0-9]', isin):
        reasons.append('invalid_isin')
    if reference is None or not reference.get(item['scrip_code']):
        reasons.append('identity_unconfirmed')
    elif reference[item['scrip_code']] != isin:
        reasons.append('identity_changed')
    return dict(selection=s, header=h, holds=reasons, usable_as_period_evidence=not reasons,
                current_position_verified=False, settlement_verified=False)
