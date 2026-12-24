"""Private incremental check. The caller supplies only separately authenticated primary
records from a named source, keyed by their previously verified content digests.
Arbitrary search results, event matches, inferred balances and self-declared booleans
are never admitted in place of those records. No forecast or access decision."""
from datetime import datetime
from decimal import Decimal
from urllib.parse import urlsplit
import re
from hashlib import sha256

import json


def digest(value):
    return sha256(json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
                             allow_nan=False).encode()).hexdigest()


def check(value):
    if not value:
        raise ValueError("Missing or contradictory proof")


def instant(stamp):
    t = datetime.fromisoformat(stamp)
    check(t.utcoffset() is not None)
    return t


def _reconcile_reports(task, reports):
    check(task['kind'] == 'Ownership' and 0 < len(reports) <= 1000)
    source = task['original_event'].split('|')
    original = set(source)
    check(all((isinstance(r, dict) for r in reports)))
    check(len(original) == len(source))
    check(all((isinstance(r['client'], str) and r['client'].strip() for r in reports)))
    lookup = {r['id']: r for r in reports}
    check(len(lookup) == len(reports) and original <= lookup.keys())
    counted = set()
    aliases = {}
    extra = []
    day = task['trade_date']
    check(datetime.fromisoformat(day).date().isoformat() == day)
    for key, row in lookup.items():
        venue = row['venue']
        check(row['isin'] == task['isin'] and row['matched_original_scope'] == 'True')
        check(row['side'] in ('BUY', 'SELL') and row['qty'].isdigit() and (int(row['qty']) > 0))
        check(re.fullmatch('(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:[.][0-9]+)?', row['price']))
        price = Decimal(row['price'].replace(',', ''))
        check(price.is_finite() and price > 0)
        if key in original:
            check(venue == 'NSE' and row['symbol'] == task['ticker'])
            check(re.fullmatch(re.escape(day) + '/(block|bulk)_deals/[0-9]+', key))
        else:
            check(venue == 'BSE' and row['symbol'] == task['historical_bse_code'])
            check(re.fullmatch('[0-9]{6}', row['symbol']))
            check(re.fullmatch(re.escape(day) + '/BSE/bulk/[0-9]+', key))
            extra.append(key)
        dest = row['covered_by']
        check(type(dest) is str)
        if not dest:
            check(row['use_once'] == 'True')
            counted.add(key)
            continue
        check(row['use_once'] == 'False' and key in original and (dest in original) and (dest not in aliases.values()))
        check('/bulk_deals/' in key and '/block_deals/' in dest)
        target = lookup[dest]
        check(target['use_once'] == 'True' and (not target['covered_by']))
        check(all((row[k] == target[k] for k in ('venue', 'isin', 'symbol', 'client', 'side', 'qty', 'price'))))
        aliases[key] = dest

    # A trade in both sources must be accounted for exactly once.
    def economics(row):
        return (row['venue'], row['symbol'], row['client'], row['side'], int(row['qty']), Decimal(row['price'].replace(',', '')))
    blocks = {economics(lookup[k]) for k in counted if '/block_deals/' in k}
    check(all((economics(lookup[k]) not in blocks for k in counted if '/bulk_deals/' in k)))
    checked = set()
    check(len({p['party'] for p in task['parties']}) == len(task['parties']) > 0)
    for p in task['parties']:
        legs = p['source_legs']
        check(legs and len(legs) == len(set(legs)) and (not set(legs) & checked) and (set(legs) <= counted))
        check(all((lookup[k]['client'] == p['party'] for k in legs)))
        for side, field in (('BUY', 'quantity_bought'), ('SELL', 'quantity_sold')):
            check(type(p[field]) is int and p[field] == sum((int(lookup[k]['qty']) for k in legs if lookup[k]['side'] == side)))
        checked.update(legs)
    check(checked == counted and counted == original - set(aliases) | set(extra))
    return counted


def verify(task, record, cutoff):
    check(record['id'] == task['id'] and record['isin'] == task['isin'])
    check(record['original_event'] == task['original_event'] and record['kind'] == task['kind'])
    check(instant(record['published']) <= instant(record['retrieved']) <= instant(record['verified']) <= cutoff)
    check(record['request_hash'] == digest(task))
    check(record['source_locator'].strip() and record['source_page_or_row'].strip())
    if task['kind'] == 'Settlement':
        [seller] = task['parties']
        check(record['source_type'] in ('clearing_result', 'depository_confirmation', 'final_contract_settlement'))
        for k in ('party', 'quantity_sold', 'venue'):
            check(seller[k] == record[k])
        check(type(record['quantity_sold']) is int and record['quantity_sold'] > 0)
        check(record['settlement_reference'].strip())
        check(record['trade_date'] == task['trade_date'] and record['final_outcome'] in
              ('delivered', 'short_delivery_confirmed', 'closed_out', 'failed'))
        check(record['trade_date'] <= record['effective_on'] <= instant(record['published']).date().isoformat())
        check(datetime.fromisoformat(record['effective_on']).date().isoformat() == record['effective_on'])
        return record['final_outcome']
    if task['kind'] == 'Ownership':
        check(record['source_type'] == 'reconciled_beneficial_positions')
        check(record['trade_date'] == task['trade_date'])
        check(instant(record['published']).date().isoformat() >= task['trade_date'])
        parties = {r['party']:r for r in task['parties']}
        check(len(parties) == len(task['parties']) == len(record['positions']) > 0)
        referenced = {leg for party in parties.values() for leg in party["source_legs"]}
        # The request hash binds the original exchange identifiers AND any
        # supplementary records. They never replace the required position proof.
        if "reconciled_reports" in task:
            check(referenced == _reconcile_reports(task, task["reconciled_reports"]))
        else:
            check(referenced and referenced == set(task["original_event"].split("|")))
        for entry in parties.values():
            check(entry["source_legs"] and all(type(entry[k]) is int and entry[k] >= 0
                                              for k in ("quantity_bought", "quantity_sold")))
        check(set(parties) == {r['party'] for r in record['positions']})
        for v in record['positions']:
            original = parties[v['party']]
            check(v['beneficial_id_reference'].strip() and v['external_reconciliation'].strip())
            check(sorted(v['legs']) == sorted(original['source_legs']))
            check(all(type(v[n]) is int for n in ('before', 'after', 'other_movements', 'effective_net')))
            check(min(v['before'], v['after']) >= 0)
            check(v['after'] - v['before'] == v['effective_net'] + v['other_movements'])
            check(v['effective_net'] == original['quantity_bought'] - original['quantity_sold'])
        return 'reconciled'
    check(task['kind'] == 'Issuer')
    check(record['source_type'] in ('issuer_correction','issuer_response','issuer_transcript','issuer_agenda'))
    check(record['answered_question'] == task['question'] and record['response'].strip())
    check(instant(record['answer_time']) <= instant(record['published']))
    check(record['response'].strip().casefold() not in {'unknown', 'pending', 'unverified'})
    return 'documented_response'



def _object(pairs):
    check(len(dict(pairs)) == len(pairs))
    return dict(pairs)


def _read(client, item, cutoff, expected):
    when = instant(item["modifiedTime"])
    check(when <= cutoff)
    body = client.download_bytes(item["id"])
    check(body and len(body) <= 4_000_000 and sha256(body).hexdigest() == expected)
    return body, when


def _host(link):
    parsed = urlsplit(link)
    check(parsed.scheme == "https" and parsed.hostname and parsed.netloc == parsed.hostname
          and not parsed.fragment and not parsed.query and parsed.path.strip("/"))
    return parsed.hostname


def _source(client, files, ref, cutoff):
    h = ref["source_sha256"]
    check(re.fullmatch(r"[a-f0-9]{64}", h))
    [item] = [i for i in files if i["name"] == "sop_v3_primary_" + h + ".json"]
    body, when = _read(client, item, cutoff, h)
    doc = json.loads(body, object_pairs_hook=_object)
    check(doc["schema"] == 1 and doc["provider"] == ref["provider"]
          and _host(doc["source_locator"]) == ref["provider"])
    check(instant(doc["published"]) <= instant(doc["retrieved"]) <= when <=
          instant(ref["verified"]) <= cutoff)
    check(instant(doc["published"]) <= instant(ref["verified"]))
    return doc


def adjudicate(q, task, doc, ref, cutoff):
    """An exact question, transaction and independent receipt are all required."""
    check(task["id"] == q["id"] and task["question"] == q["question"]
          and task["kind"] == q["kind"] and task["original_event"] == q["source"]
          and task["isin"] == q["isin"] and task["ticker"] == q["ticker"])
    check(ref["question_sha256"] == digest(q) and ref["id"] == q["id"])
    check(ref["request_hash"] == digest(task))
    check(doc["request_hash"] == ref["request_hash"])
    check(instant(doc["published"]) >= instant(ref["event_available"]))
    outcome = verify(task, dict(doc, verified=ref["verified"]), cutoff)
    return dict(id=q["id"], outcome=outcome, source_sha256=ref["source_sha256"],
                verified=ref["verified"], source_type=doc["source_type"])


def collect(client, files, ledger, cutoff):
    """Only an independently authenticated private input may attest original evidence.
    The existing read-only processed folder is the trust boundary. Screen results,
    unapproved files, embedded answers and matching notices do not supply approvals.
    """
    empty = {"resolved": {}, "broker_notes": [], "issues": []}
    try:
        prefix = "sop_v3_admitted_" + ledger["sha256"] + "_"
        candidates = [f for f in files if f["name"].startswith(prefix)]
        if not candidates:
            return dict(empty, status="NO_ADMITTED_SOURCE")
        [index] = candidates
        match = re.fullmatch(re.escape(prefix) + r"([a-f0-9]{64})\.json", index["name"])
        check(match)
        raw, received = _read(client, index, cutoff, match.group(1))
        bundle = json.loads(raw, object_pairs_hook=_object)
        check(bundle["schema"] == 1 and bundle["ledger_sha256"] == ledger["sha256"]
              and bundle["scope"] == "INDEPENDENTLY_VERIFIED_PRIMARY_EVIDENCE")
        check(isinstance(bundle["entries"], list) and len(bundle["entries"]) <= 100)
        questions = {q["id"]: q for q in ledger["questions"]}
        resolved, broker, bad, seen = {}, [], set(), set()
        for ref in bundle["entries"]:
            key = ref["id"]
            check(isinstance(key, str) and (key in questions or key.startswith("broker/")))
            try:
                check(key not in seen and instant(ref["verified"]) <= received)
                seen.add(key)
                doc = _source(client, files, ref, received)
                if key in questions:
                    resolved[key] = adjudicate(questions[key], ref["task"], doc, ref, received)
                else:
                    check(doc["id"] == key and doc["source_type"] == "original_broker_note"
                          and doc["firm"].strip() and doc["report_reference"].strip()
                          and re.fullmatch(r"IN[A-Z0-9]{9}[0-9]", doc["isin"]))
                    broker.append(dict(id=key, isin=doc["isin"], published=doc["published"],
                                       source_sha256=ref["source_sha256"]))
            except (ValueError, KeyError, TypeError, AttributeError, IndexError):
                bad.add(key)
        return dict(status="CHECKED", index_sha256=match.group(1),
                    resolved={k:v for k,v in resolved.items() if k not in bad},
                    issues=sorted(bad), broker_notes=[v for v in broker if v["id"] not in bad])
    except Exception:
        return dict(empty, status="SOURCE_HELD")
