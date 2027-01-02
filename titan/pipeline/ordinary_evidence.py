"""Filing evidence sealed in the last, independently authenticated ordinary receipt.

Frozen input, original disposition, forecast and delivery claims are never rewritten.
Only the producer opens the archive. The portable reader rebuilds the worklist
from the verified original and validates the entire supplement before paging it.
"""
from collections import Counter
from datetime import datetime
from hashlib import sha256
import re

from titan.pipeline import filing_subset, research_handoff, scan_checklist
from titan.pipeline.preliminary import _queue, producer_source_sha256
from titan.pipeline.review_contract import IST, digest, parse, require
from titan.pipeline.observation_register import register
from titan.pipeline.review_batches import INSTRUCTION, ordinary_queue

VERSION = 'TITAN_ORDINARY_RESEARCH_1'


def _time(t):
    value = datetime.fromisoformat(t)
    require(value.utcoffset() is not None)
    return value.astimezone(IST)


def _frame(doc, raw, receipt, gate):
    run, meta = doc['run_metadata'], doc['handoff']
    slot = dict(session=run['session_date'], mode=run['mode'], run=run['run_id'],
                target=meta['target'], observed=meta['observed'], cutoff=run['cutoff_time_ist'],
                revision=receipt['revision_sha256'], parent=receipt['frozen_sha256'])
    raw_sha = sha256(raw).hexdigest()
    require(slot['mode'] in ('MORNING_SCAN','EVENING_DISCOVERY') and type(run['is_trading_day']) is bool
            and run == receipt['run'] and meta == receipt['handoff'] and doc == parse(raw)
            and gate['run_id'] == slot['run'] and gate['source_digest_sha256'] == raw_sha
            and gate['status'] == 'VERIFIED_FILING_INPUTS' and gate['trade_clearance'] is
            gate['forecast_credit'] is gate['assessment_complete'] is False
            and meta['holds'] == [] and meta['purpose'] == 'RESEARCH_ONLY'
            and meta['trade_clearance'] is meta['forecast_credit'] is False
            and slot['revision'] == digest(doc) and slot['parent'] == doc['pdf_delivery']['frozen_sha256'])
    reg = register(doc)
    gaps = list(reg['gaps'])
    if not run['source_coverage']['through_cutoff_verified']:
        gaps.append('Coverage through scheduled cutoff unverified')
    session = receipt['review_binding']['price_session']
    packet = dict(slot=slot, queue=_queue(doc), routes=doc['routes_coverage'], gaps=gaps,
                  observations=reg, price_session=session, failure_stage='ORDINARY',
                  signals=(doc.get('momentum_scan') or {}).get('observations') or [],
                  raw_source_sha256=raw_sha, research_handoff=research_handoff.summary(doc,slot,session,gaps))
    if 'sector_evidence' in doc:
        packet['sector_evidence'] = doc['sector_evidence']
    if not run['is_trading_day']:
        closure = run['market_closure']
        require(slot['mode']=='EVENING_DISCOVERY' and 'price_session' not in run and 'momentum_scan' not in doc
                and closure['outcome_status']=='NO_TRADING_SESSION'
                and session == closure['last_completed_trading_session']
                and closure['issue_date']==slot['session'] and closure['target_trading_session']==slot['target']
                and not packet['research_handoff']['technical'])
        packet['market_closure'] = closure
        gaps.append('Closure news only. No fresh prices. Reconcile earlier questions separately.')
    return packet


def _worker(packet, gate, generated, prepared):
    active = packet['queue']['active'] or []
    worker = gate['worker']
    require(_time(generated) <= _time(worker['finished']) <= prepared
            and worker['pending_downloads'] == worker['pending_text'] == 0
            and re.fullmatch('[a-f0-9]{64}', worker['status_sha256']))
    if not active:
        return
    proof = worker['research']
    name = worker['research_file']
    statuses = proof['by_decision']
    marked = _time(proof['prepared'])
    require(proof['status']=='VERIFIED_RESEARCH_ONLY' and re.fullmatch('[a-f0-9]{64}', proof['sha256'])
            and name=='research-'+marked.strftime('%Y%m%dT%H%M%S%f')+'-'+proof['sha256']+'.json'
            and _time(worker['finished']) <= marked <= prepared
            and len(statuses)==len(active) and set(statuses)=={q['decision_id'] for q in active}
            and set(statuses.values()) <= {'Pending','Routine','Assessed'}
            and dict(Counter(statuses.values()))==proof['counts'])
    capture = packet['scan_checklist']['capture']
    if capture['state']=='Recorded':
        require(capture['status']=='RECORDED' and capture['research']==name
                and capture['research_sha256']==proof['sha256'] and _time(capture['finished']) <= prepared)
    sub = packet.get('filing_subset') or {}
    if sub.get('scope')=='ARCHIVE_SUBSET':
        require(sub['raw_source_sha256']==packet['raw_source_sha256'])
        if sub.get('bound_worker'):
            ref = sub['bound_worker']
            require(ref['name']==name and ref['sha256']==proof['sha256']
                    and ref['source_digest']==packet['raw_source_sha256']
                    and ref['prepared']==proof['prepared'] and ref['id']
                    and marked <= _time(ref['created']) <= _time(sub['read_window']['snapshot']))
        else:
            raise ValueError('Current filing worker not bound')
    for entry in sub.get('completed', []):
        row = entry['result']
        if row.get('carried_from') == packet['slot']['run']:
            require(entry['worker'] == sub['bound_worker'] and statuses[row['decision_id']] == row['status'])


def _exposure(packet,gate):
    """Report missing current filing results separately from verified earlier work."""
    by_id = gate['worker'].get('research',{}).get('by_decision',{})
    expected = {r['decision_id']:by_id[r['decision_id']] for r in packet['queue']['active'] or []
                if r['source']==filing_subset.BSE and by_id.get(r['decision_id']) in ('Assessed','Routine')}
    cited = {v['result']['decision_id']:v['result']['status']
             for v in (packet.get('filing_subset') or {}).get('completed',[])
             if v['result'].get('carried_from')==packet['slot']['run']}
    missing = sorted(k for k,v in expected.items() if cited.get(k)!=v)
    return dict(worker_dispositions=len(expected),same_run_delivered=len(expected)-len(missing),
                unverified_ids=missing,reviewer_assessments_certified=False)


def produce(client, doc, raw, receipt, gate, *, staging, started, clock, catalogue=None):
    packet = _frame(doc, raw, receipt, gate)
    research_handoff.attach_parents(packet, client)
    filing_subset.enrich(packet, doc, client, clock=clock, staging=staging, started=started,
                         source_sha=packet['raw_source_sha256'], catalogue=catalogue, worker_pin=gate['worker'].get('research_file'))
    scan_checklist.attach(packet, doc, staging=staging, started=started)
    if packet['scan_checklist']['capture']['state'] != 'Recorded':
        packet['gaps'].append('Filing stage audit unavailable or quarantined. No acquisition credit.')
    exposure = _exposure(packet,gate)
    if exposure['unverified_ids']:
        packet['gaps'].append(f"{len(exposure['unverified_ids'])} current filing dispositions unverified. Preserve original questions.")
    detail = {k:packet[k] for k in ('research_handoff','filing_subset','scan_checklist','gaps') if k in packet}
    body = dict(schema=VERSION, exposure=exposure, prepared=clock().astimezone(IST).isoformat(),
                producer_source_sha256=producer_source_sha256(), gate_sha256=digest(gate),
                raw_source_sha256=packet['raw_source_sha256'], slot=packet['slot'],
                trade_clearance=False, forecast_credit=False, evidence=detail)
    sealed = dict(body=body, sha256=digest(body))
    consume(doc,raw,dict(receipt,filing_evidence=gate,ordinary_research=sealed),clock())
    return sealed


def consume(doc, raw, receipt, as_of):
    """Called after all ordinary files, including this receipt, pass their independent pins."""
    gate, sealed = receipt['filing_evidence'], receipt['ordinary_research']
    packet = _frame(doc,raw,receipt,gate)
    body = sealed['body']
    prepared = _time(body['prepared'])
    require(body['schema']==VERSION and digest(body)==sealed['sha256']
            and body['slot']==packet['slot'] and digest(gate)==body['gate_sha256']
            and body['raw_source_sha256']==packet['raw_source_sha256']
            and body['producer_source_sha256']==producer_source_sha256()
            and body['forecast_credit'] is body['trade_clearance'] is False
            and _time(doc['generated_at_ist']) <= prepared <= min(as_of,_time(packet['slot']['cutoff'])))
    detail = body['evidence']
    require(set(detail) <= {'research_handoff','filing_subset','scan_checklist','gaps'}
            and set(packet['gaps']) <= set(detail['gaps']) and 'scan_checklist' in detail)
    base = packet['research_handoff']
    for key, value in base.items():
        if key not in ('parents','missing_parents','accounting') or packet['slot']['mode']!='EVENING_DISCOVERY':
            require(detail['research_handoff'][key]==value)
    packet.update(detail)
    _worker(packet,gate,doc['generated_at_ist'],prepared)
    require(body['exposure']==_exposure(packet,gate))
    research_handoff.validate(packet)
    filing_subset.validate(packet)
    filing_subset.check_time(packet,prepared)
    scan_checklist.validate(packet)
    active = packet['queue']['active'] or []
    if packet['observations']['status']=='VERIFIED_EXPORT' and any(q['source']==filing_subset.BSE for q in active):
        require('filing_subset' in packet)
    q = ordinary_queue(active,packet['research_handoff'],packet['slot'],packet=packet)
    return dict(review_queue=q, filing_exposure=body["exposure"], research_handoff=packet['research_handoff'],
                research_gaps=packet['gaps'], scan_checklist=packet['scan_checklist'],
                filing_subset=packet.get('filing_subset'),review_instruction=INSTRUCTION,
                ordinary_research_sha256=sealed['sha256'],
                review_batch_index=dict(total=len(q['items']),priority=q['priority'],
                    inventory_sha256=q['inventory_sha256'],missing_parents=q['unresolved_parents'],
                    additional_references=len(q['additional_pointers'])))
