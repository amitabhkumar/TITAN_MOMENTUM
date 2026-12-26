"""Join only adjacent raw NSE series with corroborating, dated BSE identities.

This module takes the output of _daily after receipt checks. It never copies a
price or quantity between venues. A proof applies to this in-memory run only.
"""
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import csv
import io
import json
from zipfile import ZipFile, BadZipFile
from math import isfinite, prod
import re

from titan.ingest.reference_data import parse_ca_purpose
from titan.pipeline.scan_validation import factor as verify_ratio, linked


def unique(rows, predicate):
    matches = [key for key in rows if predicate(key)]
    return matches[0] if len(matches) == 1 else None


def raw(item, day):
    _, bar, _ = item
    return (bar.session_date == str(day) and bar.corporate_action_adj_factor == 1
            and not (bar.is_missing or bar.is_suspended or bar.is_special_session)
            and bar.volume and bar.volume > 0 and bar.close and isfinite(bar.close) and bar.close > 0)


def corroborate(before, after, old, new, day, ex, events, bse_terms, nse_confirmation=None):
    """Prove a split using the prior and ex-date identities and raw close chains."""
    from titan.common.calendar_gate import previous_trading_day
    if (previous_trading_day(str(ex)) != str(day)
            or not day < ex or day.weekday() > 4 or ex.weekday() > 4
            or old[:3] != new[:3] or new[0] != 'NSE' or old[-1] == new[-1]
            or any(not re.fullmatch(r'INE[A-Z0-9]{4}01[A-Z0-9]{2}[0-9]', s) for s in (old[-1], new[-1]))
            or old[-1][:9] != new[-1][:9]):
        return
    kinds = sorted(e['ca_type'] for e in events)
    if kinds not in (['split'], ['bonus', 'split']):
        return
    # The action file may carry an obsolete identifier. Never map that identifier.
    # Only dated old/new identities on BOTH venues (or an explicit NSE face-value
    # transition) may establish the listing. The feed then corroborates terms only.
    for event in events:
        source = event['isin']
        if source != old[3] and (len(events) != 1 or source == new[3] or
                not re.fullmatch(r'INE[A-Z0-9]{4}01[A-Z0-9]{2}[0-9]', source)
                or source[:9] != old[3][:9] or
                any(k[3] == source for k in (*before, *after))):
            return
    ratios, independent = [], []
    for e in events:
        if (e['symbol'] != old[1] or e['ex_date'] != str(ex)
                or e['needs_manual_review'].lower() != 'false'):
            return
        kind, ratio, manual = parse_ca_purpose(e['purpose'])
        checked = verify_ratio(e, False)
        if (manual or kind != e['ca_type'] or not ratio or not 0 < ratio < 1
                or ratio != checked or (kind == "split" and "bonus" in e["purpose"].lower())):
            return
        ratios.append(ratio)
        independent.append(checked)
    multiplier = prod(ratios)
    bse = []
    for rows, key, session in ((before, old, day), (after, new, ex)):
        if unique(rows, lambda k: k[0] == "NSE" and (k[:3] == key[:3] or
                  k[3] in (new[3], old[3]))) != key or not raw(rows[key], session):
            return
        if nse_confirmation and not any(k[0]=="BSE" and k[3] in (old[3],new[3]) for k in (*before,*after)):
            continue
        b = unique(rows, lambda k: k[0] == 'BSE' and k[3] in (old[3], new[3]))
        if not b or b[3] != key[3] or not raw(rows[b], session):
            return
        if unique(rows, lambda k: k[:2] == b[:2]) != b:
            return
        bse.append(b)
    if not bse:
        if (kinds == ['split'] and nse_confirmation and
                nse_confirmation(old,new,day,ex,multiplier) and linked(before[old][1].close,after[new][2])):
            return multiplier, prod(independent), 'NSE_MASTER'
        return
    if bse[0][:3] != bse[1][:3]:
        return
    # Require two original exchange descriptions, including both legs of a
    # same-day split and bonus. Do not infer a ratio from the change in price.
    receipts = bse_terms.get((bse[0][1], ex), ())
    if not terms_match(events, receipts):
        return
    for k, n in ((old, new), tuple(bse)):
        base, quoted = before[k][1].close, after[n][2]
        if not (linked(base, quoted) or linked(base * multiplier, quoted)):
            return
        # Reject indistinguishable reference bases.
        if linked(base, quoted) and linked(base * multiplier, quoted):
            return

    return multiplier, prod(independent), bse[0][1]


def terms_match(events, receipts):
    """Recognize only explicit ordinary terms with one corresponding leg on each exchange."""
    if not events or len(events) != len(receipts):
        return False
    ratios = {}
    for r in receipts:
        desc = r["Purpose"].strip()
        if r.get("short_name", "").strip() != events[0]["symbol"]:
            return False
        bonus = re.fullmatch(r"bonus(?:\s+issue)?\s+(\d+)\s*:\s*(\d+)", desc, re.I)
        split = re.fullmatch(r"stock\s+split\s+from\s+R(?:s|e)\.?\s*([0-9]+(?:\.[0-9]+)?)(?:/-)?"
                             r"\s+to\s+R(?:s|e)\.?\s*([0-9]+(?:\.[0-9]+)?)(?:/-)?", desc, re.I)
        if not (bonus or split):
            return False
        a, b = map(float, (bonus or split).groups())
        if not (0 < min(a,b) and isfinite(a+b)):
            return False
        key = 'bonus' if bonus else 'split'
        if key in ratios:
            return False
        ratios[key] = round(b / (a+b if bonus else a), 8)
    return sorted(ratios.items()) == sorted((e["ca_type"], verify_ratio(e,False)) for e in events)


class SplitHistory:
    """Normalize identities only at a proved boundary. Keep raw bars untouched."""
    def __init__(self, rows, confirm=None):
        self.confirm = confirm
        self.by_date = defaultdict(list)
        self.aliases = {}
        self.confirmed = {}
        self.after = None
        for row in rows:
            self.by_date[date.fromisoformat(row['ex_date'])].append(row)

    def advance(self, day, daily, result, actions, book, special_dates):
        if self.after is None:
            self.after = (day, daily)
            return
        ex, newer = self.after
        self.after = (day, dict(daily))
        events = self.by_date.get(ex, ())
        for sym in sorted({e['symbol'] for e in events if e['ca_type'] == 'split'}):
            new = unique(newer, lambda k: k[:2] == ('NSE', sym))
            old = unique(daily, lambda k: k[:2] == ('NSE', sym))
            if (not new or not old or old == new or book is None or new not in book.verified
                    or new in self.aliases.values() or any(day < s < ex for s in special_dates)):
                continue
            group = [e for e in events if e["symbol"] == sym or e["isin"] in (old[3], new[3])]
            proof = corroborate(daily, newer, old, new, day, ex, group, result.bse_terms, self.confirm)
            if not proof:
                continue
            step, check, code = proof
            if not book.start or day < book.start or not book.end or ex > book.end:
                continue
            if not any(d == ex for d, _ in actions[new[3]]) or ex not in book.moves[new]:
                continue
            if (any(d == ex for d, _ in actions[sym])
                    or any(d < ex for d, _ in actions[old[3]])):
                # Do not lose an earlier action attached to an obsolete identity.
                continue
            self.aliases[old] = new
            if code != 'NSE_MASTER':
                self.confirmed[new] = dict(prior_isin=old[3], current_isin=new[3],
                                           bse=code, ex_date=str(ex), prior_date=str(day))
            actions[new[3]] = [(d, f) for d, f in actions[new[3]] if d != ex] + [(ex, step)]
            book.moves[new][ex] = check
            result.sources.append(f"Split {sym} {ex} {old[3]} to {new[3]} confirmation {code} factor {step}")
            if group[0]['isin'] != old[3]:
                result.sources.append(f"{sym} notice identifier {group[0]['isin']} excluded from join")
            result.gaps[:] = [g for g in result.gaps if not g.startswith(f"{sym} {ex} changed action identifier ")]
        for old, new in self.aliases.items():
            if new in daily:
                # An unexpected reversal must not restart an already bridged series.
                daily.pop(new)
                result.gaps.append(f"Non-monotone identity {new[1]} {day}")
                continue
            if old not in daily:
                continue
            sec, bar, prev = daily.pop(old)
            daily[new] = (sec.model_copy(update={"isin": new[3]}), bar, prev)
            amount = result.reported_values.get(old, {}).get(day)
            if amount is not None:
                result.reported_values.setdefault(new, {})[day] = amount


def nse_terms(old, new, day, ex, multiplier, prior_equities, ex_bhav, master):
    """NSE-only alternative. Dated prices establish the effective day, not the master filename."""
    from titan.ingest.nse_access import decode_master
    from titan.storage.nse_historical_identity import udiff_name
    from titan.common.calendar_gate import previous_trading_day
    if previous_trading_day(str(ex)) != str(day):
        return False
    def csv_rows(data):
        for r in csv.DictReader(io.StringIO(data.decode('utf-8-sig'))):
            yield {k.strip():v.strip() for k,v in r.items()}
    with ZipFile(io.BytesIO(ex_bhav)) as z:
        [f] = z.infolist()
        if f.filename != udiff_name(ex).removesuffix('.zip') or f.file_size > 80_000_000:
            return False
        [e] = [r for r in csv_rows(z.read(f)) if (r["TckrSymb"],r["SctySrs"]) == new[1:3]]
    [a] = [r for r in csv_rows(prior_equities) if (r["SYMBOL"],r["SERIES"]) == old[1:3]]
    [b] = [r for r in decode_master(master)[0] if (r["TckrSymb"],r["SctySrs"]) == new[1:3]]
    m = re.fullmatch(r"FV\s*SPLT FRM RS (\d+) TO (?:RS|RE) (\d+)", b["AddtlInf"].strip())
    return bool(m and a["ISIN NUMBER"] == old[3] and b["ISIN"] == e["ISIN"] == new[3]
                and a["NAME OF COMPANY"].upper() == b["FinInstrmNm"].strip().upper() == e["FinInstrmNm"].upper()
                and b["FinInstrmId"] == e["FinInstrmId"] and b["DelFlg"]=="N"
                and e["TradDt"] == e["BizDt"] == str(ex) and e["Src"]=="NSE"
                and e["Sgmt"]=="CM" and e["FinInstrmTp"]=="STK"
                and Decimal(a["FACE VALUE"]) == Decimal(m[1]) > Decimal(m[2]) > 0
                and Decimal(b["ParVal"]) == 100*Decimal(m[2])
                and round(int(m[2])/int(m[1]),8) == multiplier)


def saved_confirmation(root, archive, cutoff, result):
    """Use only the same receipt-bound files that _daily admitted at this cutoff."""
    from titan.storage.nse_historical_identity import udiff_name
    def confirm(old,new,day,ex,multiplier):
        try:
            def input_for(session, member):
                paths = [root/str(session)/member, archive/'NSE'/str(session)/member]
                raw = [p.read_bytes() for p in paths if p.is_file()]
                if not raw or any(v!=raw[0] for v in raw):
                    raise ValueError("Missing or conflicting split evidence")
                h = sha256(raw[0]).hexdigest()
                if not any(s.endswith(member.split('/')[-1]+' sha256='+h) for s in result.sources):
                    raise ValueError("Unadmitted file")
                return raw[0]
            folder = root/str(day)/'nse_reports'
            name = f'NSE_CM_security_{day:%d%m%Y}.csv.gz'
            [rec] = [x for x in json.loads((folder/'manifest.json').read_bytes())['datasets']
                     if x.get('filename') == name]
            master = (folder/name).read_bytes()
            ts = datetime.fromisoformat(rec["retrieved_at"])
            if (rec["status"] != 'VALIDATED_DOWNLOAD' or rec["file_date"] != str(day)
                    or rec["source_url"] != "https://nsearchives.nseindia.com/content/cm/"+name
                    or ts.tzinfo is None or ts > cutoff or sha256(master).hexdigest() != rec["sha256"]):
                return False
            if nse_terms(old,new,day,ex,multiplier,input_for(day,'reference_data/EQUITY_L.csv'),
                         input_for(ex,'nse_market_data/'+udiff_name(ex)),master):
                result.sources.append(name+" sha256="+rec["sha256"])
                return True
        except (OSError, BadZipFile, ArithmeticError, UnicodeError, csv.Error, ValueError,
                InvalidOperation, TypeError, AttributeError, LookupError, EOFError):
            return False
        return False
    return confirm
