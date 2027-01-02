"""Private daily evidence exchange. Keep original holds and full-release rules intact."""
from datetime import datetime
from hashlib import sha256
from functools import lru_cache
from pathlib import Path
import json
import re
import os

from titan.pipeline.review_contract import IST, digest, parse, require, warning_rows

VERSION = 'TITAN_PRIVATE_EVIDENCE_2'
FLAGS = dict(research_only=True, complete=False, watermark_advance=False, trade_clearance=False,
             forecast_credit=False, continuity_credit=False, issuance_verified=False,
             decision_verified=False, pdf_delivery_verified=False)


def enabled():
    return os.environ.get('TITAN_P0_PRIVATE_REVIEW') == '1'


def encode(value):
    return json.dumps(value, allow_nan=False, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=False).encode()


def sha(data):
    return sha256(data).hexdigest()


@lru_cache(maxsize=1)
def producer_source_sha256():
    """Match the reviewed producer Python sources, independently of data revision.

    The portable reader carries the hash from the checkout used to build it.
    This is a compatibility check, never evidence of a specific execution image.
    """
    from zipimport import zipimporter
    if isinstance(__loader__, zipimporter):
        from pkgutil import get_data
        approved = get_data('titan.pipeline', 'approved_source.sha256').decode('ascii')
        require(re.fullmatch('[a-f0-9]{64}', approved))
        return approved
    root = Path(__file__).resolve().parents[1]
    sources = {path.relative_to(root).as_posix(): sha(path.read_bytes())
               for path in root.rglob('*.py')}
    require('cli.py' in sources and 'pipeline/preliminary.py' in sources)
    return digest(sources)


def put_once(client, parent, name, body):
    """Create and read back exact private bytes. Never update, guess or repeat a write."""
    def lookup():
        return client.find_file(parent, name, require_unique=True)
    require(lookup() is None)
    ident, _ = client.create_bytes(parent, name, body, mimetype='application/json')
    require(ident and client.download_bytes(ident) == body and (lookup() or {}).get('id') == ident)
    return ident


def _queue(doc):
    active = doc['triage_summary']['pending_items']
    post = doc.get('postmarket_continuity', {})
    retained = post.get('frozen_only_pending', [])
    require(isinstance(retained, list))
    # These are exact retained questions. They never count as a verified active parent.
    if retained:
        require(re.fullmatch('[0-9a-f]{64}', post['frozen_only_sha256']))
    for rows in (active, retained):
        require(len(set(r['pending_id'] for r in rows)) == len(rows))
        require(all(r['pending_id'] and r['exact_unanswered_question'] and r['next_checkpoint']
                    and r['why_it_matters'] for r in rows))
    gap = bool(retained) or post.get('status') == 'PARENT_UNVERIFIED'
    return dict(active=active if active or not gap else None, recorded_active_count=len(active),
                recorded_active_sha256=digest(active), retained_only=retained,
                retained_source=post.get('frozen_only_sha256'), retained_sha256=digest(retained),
                continuity='BLOCKED' if gap else 'NO_CREDIT', no_work_claim_allowed=False,
                worker=post.get('worker', {}).get('status', 'UNCONFIRMED'))


def _snapshot(doc, slot):
    observed = datetime.fromisoformat(slot['observed'])
    packet = doc['postmarket_bse_observations']
    require(packet['session'] == slot['session'] and packet['venue'] == 'BSE'
            and packet['official_close'] is packet['eligible_for_recall'] is False
            and packet['forecast_credit'] is packet['trade_clearance'] is False
            and datetime.fromisoformat(packet['cutoff_ist']) == observed)
    from titan.pipeline.postmarket_snapshot import SOURCES
    sections = {}
    for key, section in packet['sections'].items():
        if section['status'] not in ('PROVISIONAL', 'PARTIAL') or not section.get('tables'):
            continue
        times = [datetime.fromisoformat(section[k]) for k in (
            'response_observed_at_ist','retrieved_at_ist','retrieval_upper_bound_ist')]
        require(section['source'] == SOURCES[key] and section['retrieval_basis'] == 'BODY_READ'
                and re.fullmatch('[0-9a-f]{64}', section['source_sha256'])
                and all(t.utcoffset() == IST.utcoffset(None) and t.date().isoformat() == slot['session']
                        for t in times) and times[0] <= times[1] <= times[2] <= observed)
        for t in section['tables'].values():
            require(t['source_rows'] >= t['usable'] == len(t['rows']) and
                    all(len(row) == len(t['columns']) for row in t['rows']))
        if any(t['usable'] for t in section['tables'].values()):
            sections[key] = section
    return dict(packet, sections=sections) if sections else None


def _closed_evening(doc, slot):
    """Validate closure dates independently. A calendar date alone cannot attest to available prices."""
    from datetime import date
    from titan.common.calendar_gate import (DEFAULT_CALENDAR_DIR, RunMode, _load_calendar_year_metadata,
                                            evaluate_calendar_gate, next_trading_day, previous_trading_day)
    run = doc['run_metadata']
    day = slot['session']
    gate = evaluate_calendar_gate(RunMode.EVENING_DISCOVERY, day)
    previous, target = previous_trading_day(day), next_trading_day(day)
    covered, provisional = _load_calendar_year_metadata()
    require(not gate.is_trading_day and not gate.is_special_session and gate.exchange_calendar_checked
            and gate.cutoff_time_ist == slot['cutoff'] and target == slot['target']
            and {date.fromisoformat(d).year for d in (day, previous, target)} <= covered - provisional)
    for path in DEFAULT_CALENDAR_DIR.glob('*.json'):
        calendar = parse(path.read_bytes())
        if isinstance(calendar, dict):
            require(not any(previous <= d <= target for d in calendar.get('pending_special_sessions', {})))
    closed = run['market_closure']
    require(run['is_trading_day'] is False and closed['outcome_status'] == 'NO_TRADING_SESSION'
            and closed['issue_date'] == day and closed['target_trading_session'] == target
            and closed['last_completed_trading_session'] == closed['last_completed_normal_session'] == previous
            and 'price_session' not in run and 'momentum_scan' not in doc)
    dates = closed['observed_price_session_dates']
    comparison = closed['comparison']
    require(set(dates) == {'nse_equity', 'bse_equity', 'nse_indices'}
            and all(v in ([], [previous]) for v in dates.values())
            and comparison['status'] in ('Withheld', 'Checked subset'))
    checked = comparison['status'] == 'Checked subset'
    if checked:
        require(comparison['signal_session'] == previous
                and comparison['prior_session'] == previous_trading_day(previous)
                and type(comparison['eligible']) is int and comparison['eligible'] > 0
                and (dates['nse_equity'] or dates['bse_equity']))
    label = 'Weekend' if date.fromisoformat(day).weekday() >= 5 else 'Holiday'
    return dict(label=label, issue_date=day, outcome_status='NO_TRADING_SESSION',
                last_completed_trading_session=previous, target_trading_session=target,
                comparison=comparison['status'], price_session=previous if checked else None)


def prepare(doc, recall, report, *, archive_sha256, stage, current=None, earlier=None, prior=None):
    """Use only an already authenticated snapshot. Do not infer success from a zero exit."""
    from titan.pipeline.handoff import price_day
    from titan.pipeline.held_status import _metrics
    from titan.pipeline.observation_register import register
    run, meta = doc['run_metadata'], doc['handoff']
    require(stage in ('UPSTREAM', 'FILING') and re.fullmatch('[a-f0-9]{64}', archive_sha256))
    slot = dict(session=run['session_date'], mode=run['mode'], run=run['run_id'], target=meta['target'],
                observed=meta['observed'], cutoff=run['cutoff_time_ist'], parent=report['parent'],
                revision=report['revision'])
    require(slot['revision'] == digest(doc) and slot['parent'] == doc['pdf_delivery']['frozen_sha256']
            and digest(recall) == meta['recall_sha256'] and meta['holds'] == []
            and meta['purpose'] == 'RESEARCH_ONLY' and meta['trade_clearance'] is meta['forecast_credit'] is False)
    require(re.fullmatch('[a-zA-Z0-9_-]{1,120}', slot['run']))
    closure = None
    if slot['mode'] == 'EVENING_DISCOVERY' and (run.get('is_trading_day') is False or 'market_closure' in run):
        closure = _closed_evening(doc, slot)
    reg = register(doc, current=current, earlier=earlier, prior=prior)
    queue = _queue(doc)
    gaps = ['Original publication withheld at ' + stage, *reg['gaps']]
    if not run['source_coverage']['through_cutoff_verified']:
        gaps.append('Coverage through scheduled cutoff unverified')
    if queue['continuity'] == 'BLOCKED':
        gaps.append('Active queue continuity unverified. Earlier questions retained separately.')
    metrics, post, signals = {}, None, []
    expected = closure['last_completed_trading_session'] if closure else run['price_session']['expected']
    price_session = expected
    if closure:
        # Do not issue an empty recovery, even if a source was legitimately empty.
        require(reg['rows'] and reg['status'] in ('VERIFIED_EXPORT', 'PARTIAL'))
        if reg['status'] == 'VERIFIED_EXPORT':
            require(doc['incoming_evidence']['bse_announcements']['acquisition']['excluded_unknown_time'] == 0)
        price_session = closure['price_session']
        gaps.append(f"{closure['label']} update for {slot['session']}. No trading session. "
                    f"Last eligible close {expected}. Target {slot['target']}. No new price observations.")
        if price_session is None:
            gaps.append('Prior close comparison withheld. Do not infer a verified price from the calendar.')
        errors = run['market_closure']['price_load_errors']
        require(isinstance(errors, list) and all(isinstance(e, str) for e in errors))
        if errors:
            gaps.append(f'{len(errors)} prior-price input gaps. See the pinned original digest for details.')
        gaps.append('Earlier evidence continuity unverified. Reconcile inherited IDs and open questions separately.')
        queue['continuity'] = 'BLOCKED'
        metrics = {key: dict(verified_count=0, provisional_count=0, availability='N/A',
                             reason='Market closed. No new indicator calculated.')
                   for key in ('ma50', 'rvol20')}
    elif slot['mode'] == 'POST_MARKET_REVIEW':
        post = _snapshot(doc, slot)
        price_session = run.get('price_evidence', {}).get('reference')
        if run.get('price_evidence', {}).get('current_session_verified') is not True:
            gaps.append('Official close unverified. Intraday observations carry no recall credit.')
    else:
        metrics = _metrics(doc, price_day(run))
        scan = doc['momentum_scan']
        gaps.extend(run['price_session']['gaps'])
        # Send only precomputed observations with a verified adjustment window.
        if scan['validation']['status'] in ('Partial', 'Verified', 'Complete', 'Matched'):
            signals = [x for x in scan['observations'] if x['evidence']['adjustment_verified'] is True
                       and x['evidence']['signal_session'] == scan['signal_session']]
        for name, info in metrics.items():
            if info['availability'] == 'N/A':
                gaps.append(info['reason'])
                require(not any(s['evidence'].get(name) is not None for s in signals))
    require(reg['rows'] or post or signals or queue['active'])
    from titan.pipeline.research_handoff import summary
    from titan.pipeline.review_routes import route_supplements
    preserved = summary(doc, slot, price_session, gaps)
    return dict(research_handoff=preserved, route_supplements=route_supplements(doc),
                **({'sector_evidence': {k:v for k,v in doc['sector_evidence'].items()
                                        if k not in ('listings','groups')}} if doc.get('sector_evidence') else {}),
                schema=VERSION, slot=slot, status='PRELIMINARY', original='WITHHELD', failure_stage=stage,
                archive_sha256=archive_sha256, routes=doc['routes_coverage'], gaps=gaps,
                warnings=list(warning_rows([doc,recall])), queue=queue, metrics=metrics,
                price_session=price_session, expected_price_session=expected,
                signals=signals, snapshot=post,
                observations=reg, **({'market_closure': closure} if closure else {}), **FLAGS)


def validate_body(body, slot):
    require(body['schema'] == VERSION and body['slot'] == slot and body['status'] == 'PRELIMINARY'
            and body['original'] == 'WITHHELD' and body['failure_stage'] in ('UPSTREAM','FILING')
            and all(body[k] is v for k,v in FLAGS.items()) and body['gaps'])
    from titan.pipeline import research_handoff, filing_subset
    research_handoff.validate(body)
    filing_subset.validate(body)
    if 'scan_checklist' in body:
        from titan.pipeline.scan_checklist import validate
        validate(body)
    q, reg = body['queue'], body['observations']
    require(q['no_work_claim_allowed'] is False and q['recorded_active_count'] == len(q['active'] or [])
            and q['recorded_active_sha256'] == digest(q['active'] or [])
            and q['retained_sha256'] == digest(q['retained_only'])
            and (not q['retained_only'] or q['continuity']=='BLOCKED'))
    require(reg['unaccounted'] == 0 and reg['coverage_complete'] is reg['watermark_advance'] is False)
    keys = [row['news_id'] for row in reg['rows']]
    require(reg['observed_count'] == len(keys) and reg['inventory_sha256'] == digest(sorted(keys)))
    require(all(x['state'] == 'pending' and x['question'] and x['why'] and x['next_check']
                for x in reg['rows'] + reg['earlier_only']))
    require(len(keys) == len(set(keys)) and all(keys)
            and sorted(x['route_id'] for x in body['routes']) == list(range(1,10)))
    if reg['status'] == 'PARTIAL':
        require(reg['peak'] == len(keys) + len(set(reg['positions_unobserved'])))
    require(reg['rows'] or body['snapshot'] or body['signals'] or q['active'])
    if 'market_closure' in body:
        c = body['market_closure']
        require(slot['mode'] == 'EVENING_DISCOVERY' and c['issue_date'] == slot['session']
                and c['outcome_status'] == 'NO_TRADING_SESSION'
                and c['label'] == ('Weekend' if datetime.fromisoformat(slot['session']).weekday() >= 5 else 'Holiday')
                and body['expected_price_session'] == c['last_completed_trading_session']
                < slot['session'] < c['target_trading_session'] == slot['target']
                and c['comparison'] in ('Checked subset', 'Withheld')
                and body['price_session'] == c['price_session'] ==
                (body['expected_price_session'] if c['comparison'] == 'Checked subset' else None)
                and body['signals'] == [] and body['snapshot'] is None and q['continuity'] == 'BLOCKED'
                and reg['rows'] and reg['status'] in ('VERIFIED_EXPORT', 'PARTIAL')
                and set(body['metrics']) == {'ma50', 'rvol20'}
                and all(v['availability'] == 'N/A' and v['verified_count'] == v['provisional_count'] == 0
                        for v in body['metrics'].values()))
    if slot['mode'] != 'POST_MARKET_REVIEW':
        for name in ('ma50','rvol20'):
            metric = body['metrics'][name]
            require(metric['reason'] and metric['availability'] in ('PARTIAL','N/A')
                    and all(type(metric[k]) is int and metric[k]>=0 for k in ('verified_count','provisional_count'))
                    and (metric['verified_count'] or metric['availability']=='N/A'))


def commit(client, body, *, clock):
    """Write a separate immutable research packet. No mutable latest pointer."""
    slot = body['slot']
    validate_body(body, slot)
    stamp = clock()
    from titan.pipeline.filing_subset import check_time
    check_time(body, stamp)
    require(stamp.utcoffset() is not None and stamp.astimezone(IST).date().isoformat() == slot['session']
            and datetime.fromisoformat(slot['observed']) <= stamp <= datetime.fromisoformat(slot['cutoff']))
    prefix = 'RESEARCH-' + slot['session'] + '-' + slot['mode'] + '-' + slot['run']
    folder = client.ensure_folder('preliminary_reviews')
    data = encode(body)
    ident = put_once(client, folder, prefix+'.json', data)
    ready = clock()
    require(stamp <= ready <= datetime.fromisoformat(slot['cutoff']))
    receipt = dict(schema=VERSION, slot=slot, status='PRELIMINARY', data_id=ident,
                   producer_source_sha256=producer_source_sha256(),
                   data_sha256=sha(data), data_bytes=len(data), checked_at=ready.isoformat(),
                   archive_sha256=body['archive_sha256'], **FLAGS)
    raw = encode(receipt)
    rid = put_once(client, folder, prefix+'.receipt.json', raw)
    committed = clock()
    require(ready <= committed <= datetime.fromisoformat(slot['cutoff']))
    return dict(slot=slot, receipt_id=rid, receipt_sha256=sha(raw), status='PRELIMINARY',
                committed_at=committed.isoformat())


def _deliver(client, body, clock, with_index):
    ref = commit(client, body, clock=clock)
    saved = dict(reference=ref)
    if with_index:
        # Keep the reservation open until the final index is also durable.
        name = 'PIN-{session}-{mode}-{run}.json'.format(**ref['slot'])
        parent = client.ensure_folder('preliminary_index')
        ident = put_once(client, parent, name, encode(ref))
        saved.update(index_folder=parent, index_id=ident,
                     evidence_folder=client.ensure_folder('preliminary_reviews'))
        require(datetime.fromisoformat(ref['committed_at']) <= clock()
                <= datetime.fromisoformat(ref['slot']['cutoff']))
    return saved


def checkpointed_commit(client, body, *, clock, ledger_path=None, with_index=False):
    """Seal the selected delivery as one stage. Never resubmit an interrupted write."""
    if not ledger_path:
        return _deliver(client, body, clock, with_index)['reference']
    from titan.pipeline.stage_ledger import open_ledger, stage_key
    from titan.pipeline.reviewer_input import read_preliminary, read_indexed_slot
    ledger = open_ledger(ledger_path, clock=clock)
    slot = body['slot']
    key = stage_key(stage='preliminary_delivery', session=slot['session'], mode=slot['mode'],
                    scope=slot['run'], code_sha256=producer_source_sha256(), schema=VERSION,
                    inputs=dict(packet=digest(body), hold=body['archive_sha256'], index=digest(with_index)),
                    start=datetime.fromisoformat(slot['observed']), cutoff=datetime.fromisoformat(slot['cutoff']))
    prior = ledger.read(key)
    if prior:
        saved = parse(prior[0])
        ref = saved['reference']
        if with_index:
            folder = saved['index_folder']
            name = 'PIN-{session}-{mode}-{run}.json'.format(**slot)
            entry = client.find_file(folder, name, require_unique=True)
            require(entry and entry['id'] == saved['index_id'])
            result = read_indexed_slot(client, folder, saved['evidence_folder'],
                                       index_sha256=digest(ref), expected=slot, as_of=clock())
            require(entry == client.find_file(folder, name, require_unique=True))
        else:
            result = read_preliminary(client.download_bytes, reference=ref, expected=slot, as_of=clock())
        require(result['status']=='PRELIMINARY' and digest(result['evidence'])==digest(body))
        return ref
    ticket = ledger.claim(key)
    try:
        saved = _deliver(client, body, clock, with_index)
    except Exception as exc:
        ledger.fail(key, ticket, denied=isinstance(exc, PermissionError))
        raise
    ledger.finish(key, ticket, encode(saved), expected_sha256=digest(saved))
    return saved['reference']
