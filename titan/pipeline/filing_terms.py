"""Narrow body-supported research notes for explicitly dated operating changes.

A scoped finding carries no trading call. A contradictory date, operating stage
or entity outside the exact filing must be resolved separately.
"""
from datetime import datetime
import re


def _extract(pages, expression):
    hits = []
    for number, text in enumerate(pages, 1):
        for match in re.finditer(expression, text, re.I):
            hits.append(dict(page=number, passage=match.group(0)))
    return hits


def _date(value):
    value = re.sub(r'(?<=\d)(st|nd|rd|th)\b', '', value.strip(), flags=re.I).replace(',', ' ')
    value = ' '.join(value.split())
    for form in ('%d %B %Y', '%B %d %Y', '%d.%m.%Y'):
        try:
            return datetime.strptime(value, form).date()
        except ValueError:
            continue


DATE = r'(?:[0-3]?\d(?:st|nd|rd|th)? [A-Za-z]{3,9},? 20\d\d|[A-Za-z]{3,9} [0-3]?\d,? 20\d\d|[0-3]?\d\.[01]?\d\.20\d\d)'


def terms(row, title, pages, date_floor):
    from titan.pipeline.filing_review import decision
    body = ' '.join(pages)
    if (len(pages) > 3 or not re.search(r'(?<!\d)' + re.escape(row['code']) + r'(?!\d)', body)
            or re.search(r'\b(?:defer\w*|cancel\w*|revis(?:ed|ion)|postpone\w*|delay\w*|suspend\w*|'
                         r'withdraw\w*|halt\w*|adjourn\w*|propos\w*|amend\w*|subject to|pending approval|'
                         r'not yet|did not|has not|have not|not commenced|trial production|discontinued|'
                         r'terminated|false|correction|reschedul\w*|fraud|investigation|penalty)\b',
                         body+' '+title+' '+(row.get('summary') or ''), re.I)):
        return
    issued = datetime.fromisoformat(date_floor).date()
    if re.search(r'commencement of commercial production', title, re.I):
        start = _extract(pages, r'\bhas (?:successfully )?commenced commercial production\b.{0,320}?'
                         r'(?:with effect from|effective from|on) (?:[A-Za-z]+,? (?:i[.]e[.]? )?)?'+DATE)
        capacity = _extract(pages, r'\binstalled capacity of [1-9][0-9,]*(?:\.\d+)? [A-Z][A-Z0-9 -]{1,30} per annum\b')
        if (len(start) != 1 or len(capacity) != 1 or
                not re.search(r'\bjoint venture\b',title,re.I) or
                not re.search(r'joint venture of the company,? has (?:successfully )?commenced commercial production',body,re.I)):
            return
        day = _date(re.search(DATE+'$',start[0]['passage'],re.I).group(0))
        if not day or not 0 <= (issued-day).days <= 31:
            return
        return decision("Joint venture production commencement", start+capacity,
                        "Commercial output can start converting invested capital into shipments. "
                        "The installed capacity belongs to the joint venture.",
                        "Capacity can remain underused. Plant capacity alone establishes neither sales "
                        "nor the listed parent's share of cash flow.",
                        "Utilisation, order coverage, margins and the listed issuer's economic share remain open.",
                        "Check disclosed dispatches and joint venture contribution against the next results.")
    if re.search(r'change in (?:senior )?management', title, re.I):
        role = _extract(pages, r'\b(?:executive director|general manager)\b.{0,105}?\b'
                        r'(?:superannuated on|have superannuated from the services of the company on) '+DATE)
        if len(role) != 1 or re.search(r'\b(?:resignation|removed|dismissed|terminated)\b', body, re.I):
            return
        day = _date(re.search(DATE+'$',role[0]['passage'],re.I).group(0))
        if not day or not 0 <= (issued-day).days <= 31:
            return
        return decision("Senior management retirement", role,
                        "Retirement changes responsibility for management functions and calls for a handover.",
                        "A planned succession can maintain continuity. Retirement by itself does not establish an earnings impact.",
                        "Actual handover, successor responsibilities and resulting operating impact require verification.",
                        "Check the effective appointments and subsequent operational disclosures.")
    if re.search(r'\brecord date\b', title, re.I) and re.search(r'\bscheme of arrangement\b', title, re.I):
        date = _extract(pages, r'\b(?:agreed to fix|fixed|decided to fix) (?:[A-Za-z]+, )?'+DATE+r'\s*,?\s*as the record date\b')
        ratio = _extract(pages, r'\bratio\s*:\s*1 \(one\) fully paid.up equity share of [A-Za-z. ]{2,60} '
                         r'having a face value of .{1,76}?each for every 1 \(one\) fully paid.up equity share '
                         r'of .{1,75}?each held in the company\b')
        if len(date)!=1 or len(ratio)!=1 or not re.search(r'\bdemerger\b',body,re.I):
            return
        day = _date(re.search(DATE,date[0]['passage'],re.I).group(0))
        if not day or not 0 <= (day-issued).days <= 90:
            return
        return decision("Demerger record date", date+ratio,
                        "The one-for-one entitlement identifies a potential allocation to qualifying holders. "
                        "Price history spanning the separation needs adjustment.",
                        "The allocation redistributes assets. Equal share counts imply neither equal values nor an automatic gain.",
                        "The ex-date, settlement, allotment, listing and adjustment factor require separate confirmation.",
                        "Match the exchange ex-date and depository allocation before comparing prices.")
