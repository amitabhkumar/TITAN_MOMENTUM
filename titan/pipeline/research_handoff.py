"""Preserve independent review work without upgrading an original forecast or a source hold."""
from collections import Counter, defaultdict
from datetime import datetime
from hashlib import sha256
import re

from titan.pipeline.review_contract import digest, require, parse, IST

PARENTS = ('MORNING_SCAN', 'POST_MARKET_REVIEW')
NO_CREDIT = dict(continuity_credit=False, trade_clearance=False, forecast_credit=False,
                 original_questions_closed=False, decisions_issued=0)


def _key(q, run):
    # PEND-0001 and similar identifiers are only local to a single freeze.
    if q.get('source_record_id') and q.get('source'):
        return q['source'], q['source_record_id']
    return 'LOCAL', run, q['pending_id']


def _check(rows):
    seen = set()
    for r in rows:
        require(all(isinstance(r[k], str) and r[k].strip() for k in
                    ('pending_id', 'exact_unanswered_question', 'why_it_matters', 'next_checkpoint')))
        require(r['pending_id'] not in seen)
        seen.add(r['pending_id'])


def reconcile(active, run, parents):
    """Count source IDs and exact question variants independently, retaining every original."""
    requests = defaultdict(set)
    prior, current = set(), set()
    n = 0
    seen = {run}
    for i, (origin, rows) in enumerate([(run, active)] + [(p['run'], p['rows']) for p in parents]):
        require(origin and (i == 0 or origin not in seen))
        seen.add(origin)
        _check(rows)
        for q in rows:
            key = _key(q, origin)
            (current if origin == run else prior).add(key)
            requests[key].add(q['exact_unanswered_question'])
            n += 1
    return dict(current=len(current), earlier=len(prior), shared=len(current & prior),
                retained_only=len(prior - current), current_only=len(current - prior),
                source_records=len(requests), question_occurrences=n,
                question_versions=sum(map(len, requests.values())),
                changed_wording=sum(len(v) > 1 for v in requests.values()),
                current_and_changed=sum(len(requests[k]) > 1 for k in current & prior),
                local_identifiers=sum(len(k) == 3 for k in requests),
                version_hash=digest(sorted((k, sorted(v)) for k, v in requests.items())))


def _check_scoped(part, active, slot):
    require(all(part[k] is v for k, v in NO_CREDIT.items()))
    by_id = {q.get('decision_id'): q for q in active if q.get('decision_id')}
    seen = set()
    for typ in ('technical', 'ownership'):
        for row in part[typ]:
            ident = row['decision_id']
            require(ident and ident not in seen and row['trade_clearance'] is row['forecast_credit'] is False)
            seen.add(ident)
            q = by_id[ident]
            if typ == 'technical':
                require(row['status'] in ('Assessed', 'Pending') and row['event_id'] == q['event_id']
                        and row['security'] == q['security'])
                if row['status'] == 'Assessed':
                    e = row['evidence']
                    require(e['session'] == part['price_session'] and part['price_session']
                            and datetime.fromisoformat(e['observed']) <= datetime.fromisoformat(slot['observed'])
                            and all(row[k] for k in ('facts', 'mechanism', 'opposing', 'next_check')))
            else:
                require(row['status'] == 'Pending' and row['next_check'] and row['reason']
                        and q['source'] == 'NSE_BULK_BLOCK_DEALS' and row['listing'] == q['security'])
    if seen:
        require(len(by_id) == sum(bool(q.get('decision_id')) for q in active))
    require(part['technical_counts'] == dict(Counter(r['status'] for r in part['technical'])))


def _parent(mode, run, pin, rows):
    require(re.fullmatch('[a-f0-9]{64}', pin) and re.fullmatch('[A-Za-z0-9_-]{1,120}', run))
    _check(rows)
    return dict(mode=mode, run=run, frozen_sha256=pin, rows=rows, rows_sha256=digest(rows))


def _pending_prices(doc, slot, session, rows, active, gaps):
    """Apply the same bounded projection to an authenticated pre-repair worker."""
    from titan.pipeline.assessment_workflow import BENCHMARK_GAP, checked_book, checked_local, missing_benchmark
    if not any('price_only' in r or r.get('issue') == "'NIFTY 50'" for r in rows):
        return
    if (not missing_benchmark(doc) or not session or slot['mode'] not in ('MORNING_SCAN','EVENING_DISCOVERY')
            or (doc.get('run_metadata') or {}).get('is_trading_day') is not True):
        require(not any('price_only' in r for r in rows))
        return
    scan = doc.get('momentum_scan') or {}
    if not checked_book(scan) or scan.get('signal_session') != session or scan.get('observed_at') != slot['observed']:
        require(not any('price_only' in r for r in rows))
        return
    index = {x['signal_id']: x for x in scan['observations']}
    counts = Counter(x['signal_id'] for x in scan['observations'])
    by_id = {q.get('decision_id'): q for q in active}
    events = Counter(q.get('event_id') for q in active)
    for row in rows:
        if 'price_only' not in row and not (row['status'] == 'Pending' and row.get('issue') == "'NIFTY 50'"):
            continue
        try:
            k = row['event_id']
            require(counts[k] == events[k] == 1)
            q = by_id[row['decision_id']]
            basis = checked_local(q, index[k], scan)
        except (KeyError, ValueError, TypeError, ArithmeticError, AttributeError, IndexError):
            require('price_only' not in row)
            continue
        if 'price_only' in row:
            require(row['issue'] == BENCHMARK_GAP and digest(row['price_only']) == digest(basis))
        else:
            row.update(price_only=basis, issue=BENCHMARK_GAP, access='Unknown')
    if any('price_only' in r for r in rows):
        gaps.append(BENCHMARK_GAP)


def _validate_prices(packet, active, part, slot):
    from titan.pipeline.assessment_workflow import BENCHMARK_GAP, local_observation
    rows = [r for r in part['technical'] if 'price_only' in r]
    if not rows:
        return
    require(slot['mode'] in ('MORNING_SCAN','EVENING_DISCOVERY') and 'market_closure' not in packet)
    signals = packet['signals']
    counts = Counter(x['signal_id'] for x in signals)
    index = {x['signal_id']:x for x in signals}
    events = Counter(q.get('event_id') for q in active)
    by_id = {q['decision_id']:q for q in active if q.get('decision_id')}
    for row in rows:
        k = row['event_id']
        require(counts[k] == events[k] == 1 and row['status'] == 'Pending'
                and row['access'] == 'Unknown' and row['issue'] == BENCHMARK_GAP
                and not any(z in row for z in ('direction','evidence','mechanism','prior_response')))
        basis = local_observation(by_id[row['decision_id']], index[k], part['price_session'], slot['observed'])
        require(digest(row['price_only']) == digest(basis))


def summary(doc, slot, price_session, gaps):
    triage = doc['triage_summary']
    active = triage['pending_items']
    result = dict(technical=[], ownership=[], technical_counts={}, price_session=price_session,
                  parents=[], missing_parents=[], **NO_CREDIT)
    technical, worker = doc.get('technical_assessments') or {}, doc.get('supplemental_research') or {}
    if technical.get('rows'):
        require(technical['trade_clearance'] is technical['forecast_credit'] is False)
        rows = []
        for row in technical['rows']:
            if row['status'] == 'Pending':
                # Older schema omitted flags on pending rows. Never override a positive claim.
                row = {'trade_clearance': False, 'forecast_credit': False, **row}
            rows.append(row)
        _pending_prices(doc, slot, price_session, rows, active, gaps)
        result.update(technical=rows, technical_counts=technical['counts'])
    if worker.get('ownership'):
        require(worker['parent'] == slot['run'] and worker['trade_clearance'] is worker['forecast_credit'] is False
                and worker['decisions_issued'] == 0)
        result['ownership'] = worker['ownership']
    _check_scoped(result, active, slot)
    if slot['mode'] == 'MORNING_SCAN':
        old = triage.get('parent_research') or {}
        if 'carried_open' in old:
            result['parents'].append(_parent('EVENING_DISCOVERY', old['parent_run_id'],
                                             old['parent_sha256'], old['carried_open']))
        else:
            result['missing_parents'].append('EVENING_DISCOVERY')
    elif slot['mode'] == 'EVENING_DISCOVERY':
        result['missing_parents'].extend(PARENTS)
    elif slot['mode'] == 'POST_MARKET_REVIEW':
        # The existing retained_only array is separate. Count it once.
        post = doc.get('postmarket_continuity') or {}
        if post.get('frozen_only_pending'):
            result['parents'].append(_parent('MORNING_SCAN', 'FROZEN-' + post['frozen_only_sha256'],
                                             post['frozen_only_sha256'], post['frozen_only_pending']))
        else:
            result['missing_parents'].append('MORNING_SCAN')
    if result['parents'] or result['missing_parents']:
        gaps.append('Earlier evidence unverified. Frozen questions are for independent reconciliation only. '
                    'Keep all versions open until individually resolved.')
    result['accounting'] = reconcile(active, slot['run'], result['parents'])
    return result


def _only(items):
    [item] = items
    return item


def _frozen(client, files, slot, mode):
    prefix = 'TITAN_V3.0_' + slot['session'] + '_' + mode + '_'
    entries = [e for e in files if e['name'].startswith(prefix) and e['name'].endswith('.json')]
    require(len(entries) == 2)
    seal = _only(e for e in entries if e['name'].endswith('.freeze_receipt.json'))
    name = seal['name'][:-len('.freeze_receipt.json')]
    report = _only(e for e in entries if e['name'] == name + '.json')
    def read(e):
        raw = client.download_bytes(e['id'])
        require(len(raw) <= 32 * 1024 * 1024 and sha256(raw).hexdigest() == e['sha256Checksum'])
        require(datetime.fromisoformat(e['modifiedTime'].replace('Z', '+00:00'))
                <= datetime.fromisoformat(slot['observed']))
        return parse(raw)
    receipt = read(seal)
    require(receipt['json_file_id'] == report['id'] and receipt['json_sha256'] == report['sha256Checksum']
            and receipt['durably_frozen'] is True and receipt['json_state'] == 'Verified'
            and receipt['artifact_basename'] == name)
    source = read(report)
    require(source['mode'] == mode and source['sop_version'] == 'V3.0_Rev1'
            and source['calendar_gate']['session_date'] == slot['session']
            and name == prefix + source['run_id'] == source['freeze_record']['artifact_basename']
            and source['accounting']['pending_items'] == len(source['pending_items']))
    issued, verified = (datetime.fromisoformat(receipt[k]) for k in ('issued_at_ist','verified_at_ist'))
    require(issued.astimezone(IST).date().isoformat() == slot['session'] and issued.utcoffset() is not None
            and issued <= verified <= datetime.fromisoformat(slot['observed']))
    return _parent(mode, source['run_id'], receipt['json_sha256'], source['pending_items'])


def attach_parents(packet, client):
    """Look up exact freezes even on the full-export path. No folder creation or latest fallback."""
    slot, part = packet['slot'], packet['research_handoff']
    if slot['mode'] != 'EVENING_DISCOVERY' or 'market_closure' in packet:
        return
    try:
        folder = _only(f for f in client.list_folders(client.root_folder_id) if f['name'] == 'frozen')['id']
        def catalog():
            return sorted((e for e in client.list_files(folder)
                          if any(e['name'].startswith('TITAN_V3.0_' + slot['session'] + '_' + m + '_')
                                 for m in PARENTS)), key=lambda e: e['name'])
        files = catalog()
        found = []
        for mode in PARENTS:
            try:
                found.append(_frozen(client, files, slot, mode))
            except Exception as exc:
                packet['gaps'].append(mode + ' questions unverified (' + type(exc).__name__ + ').')
        require(files == catalog() and folder == _only(f for f in client.list_folders(client.root_folder_id)
                                                        if f['name'] == 'frozen')['id'])
        counts = reconcile(packet['queue']['active'] or [], slot['run'], found)
        part.update(parents=found, accounting=counts,
                    missing_parents=[m for m in PARENTS if m not in {p['mode'] for p in found}])
    except Exception as exc:
        packet['gaps'].append('Independent earlier queue lookup unavailable (' + type(exc).__name__ + ').')


def validate(packet):
    if 'research_handoff' not in packet:
        require('sector_evidence' not in packet)
        return
    part, slot = packet['research_handoff'], packet['slot']
    active = packet['queue']['active'] or []
    require(part['price_session'] == packet['price_session'])
    _check_scoped(part, active, slot)
    _validate_prices(packet, active, part, slot)
    parents = part['parents']
    expected = {'EVENING_DISCOVERY': PARENTS, 'MORNING_SCAN': ('EVENING_DISCOVERY',),
                'POST_MARKET_REVIEW': ('MORNING_SCAN',)}[slot['mode']]
    for p in parents:
        require(p == _parent(p['mode'], p['run'], p['frozen_sha256'], p['rows']))
    require(sorted([p['mode'] for p in parents] + part['missing_parents']) == sorted(expected)
            and part['accounting'] == reconcile(active, slot['run'], parents))
    if 'sector_evidence' in packet:
        s = packet['sector_evidence']
        require(s['trade_clearance'] is s['forecast_credit'] is False and s['status'] in
                ('HISTORICAL_ONLY', 'UNAVAILABLE'))
        if s['status'] == 'HISTORICAL_ONLY':
            require(s['signal_session'] == part['price_session'] and s['scope']
                    and re.fullmatch('[a-f0-9]{64}', s['reference_sha256']))
