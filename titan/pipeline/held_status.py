"""Offline shadow inspection of pinned V3 daily holds. No publish or lookup capability."""
from collections import Counter
from hashlib import sha256
from io import BytesIO
from zipfile import ZipFile

from titan.pipeline.review_contract import binding, digest, parse, require

MEMBERS = ('sop_v3_publication_receipt.json', 'sop_v3_latest_session_digest.json',
           'sop_v3_recall_summary.json')


def _unpack(blob):
    with ZipFile(BytesIO(blob)) as z:
        names = {'withheld.json'} | {'evidence/' + k for k in MEMBERS}
        require(len(z.namelist()) == len(names) and set(z.namelist()) == names)
        require(sum(x.file_size for x in z.infolist()) <= 64 * 1024 * 1024)
        manifest = parse(z.read('withheld.json'))
        require(manifest['state'] == 'WITHHELD' and manifest['publishable'] is False
                and manifest['forecast_credit'] is manifest['trade_clearance'] is False
                and set(manifest['sha256']) == set(MEMBERS))
        documents = []
        for name in MEMBERS:
            data = z.read('evidence/' + name)
            require(sha256(data).hexdigest() == manifest['sha256'][name])
            documents.append(parse(data))
        return manifest, *documents


def _metrics(doc, price_session):
    scan = doc['momentum_scan']
    proof = scan['validation']
    n = scan['listing_count']
    require(scan['signal_session'] == proof['signal_session'] == price_session)
    if type(n) is int and n == 0:
        require(scan['observations'] == [] and proof['status'] not in ('Verified', 'Complete', 'Matched')
                and all(type(value) is int and value == 0 for counts in
                        (scan['metric_counts'], scan['provisional_metric_counts'], proof['matched_counts'])
                        for value in counts.values()))
    require(type(n) is int and n >= 0 and n + len(proof['held']) == proof['supplied']
            and all(type(proof[k]) is int and 0 <= proof[k] <= n for k in ('verified','provisional'))
            and proof['verified'] + proof['provisional'] == n)
    reasons = []
    if doc['run_metadata']['price_session']['gaps']:
        reasons.append('PRICE_INPUT_GAP')
    if 'No verified action window' in proof['notices']:
        reasons.append('ACTION_WINDOW_UNVERIFIED')
    if 'NSE signal coverage absent' in proof['notices']:
        reasons.append('NSE_SIGNAL_ABSENT')
    if proof.get('unmatched_symbols'):
        reasons.append('UNMATCHED_IDENTITIES')
    if any('adjustment coverage is limited' in gap for gap in scan['gaps']):
        reasons.append('LIMITED_ADJUSTMENT_COVERAGE')
    if proof['provisional']:
        reasons.append('PROVISIONAL_LISTINGS_EXCLUDED')
    result = {}
    for name in ('ma50', 'rvol20'):
        v, p = scan['metric_counts'][name], scan['provisional_metric_counts'][name]
        require(type(v) is type(p) is type(proof['matched_counts'][name]) is int
                and 0 <= v <= proof['verified'] and 0 <= p <= proof['provisional']
                and v == proof['matched_counts'][name])
        usable = v > 0 and proof['status'] in ('Partial', 'Verified', 'Complete', 'Matched')
        reason = [f'{name.upper()} verified for {v} of {n} scanned listings']
        if not usable:
            reason.append('VERIFIED_READING_UNAVAILABLE')
        result[name] = dict(verified_count=v, provisional_count=p,
                            availability='PARTIAL' if usable else 'N/A',
                            reason=' | '.join(reason + reasons))
    return result


def inspect_hold(blob, original, freeze, *, trusted, expected, morning=None):
    """Return non-releasing status only. Caller provides independent file pins and slot.

    A missing or malformed input raises. Never substitute a prior slot. For post-market
    snapshots, retained morning work stays separate even if its source is missing.
    """
    for name, data in [('archive',blob), ('original',original), ('freeze',freeze)]:
        require(0 < len(data) <= 16 * 1024 * 1024 and sha256(data).hexdigest() == trusted[name])
    outer, receipt, doc, recall = _unpack(blob)
    src, seal = parse(original), parse(freeze)
    run, meta = doc['run_metadata'], doc['handoff']
    require(seal['json_state'] == 'Verified' and seal['durably_frozen'] is True
            and seal['json_sha256'] == receipt['frozen_sha256'] == trusted['original']
            and seal['artifact_basename'] == run['artifact_basename'] == src['freeze_record']['artifact_basename'])
    require((outer['session'], outer['mode'], outer['source_run']) == expected
            == (run['session_date'], run['mode'], run['run_id'])
            == (src['calendar_gate']['session_date'], src['mode'], src['run_id'])
            and run['mode'] in ('MORNING_SCAN','EVENING_DISCOVERY','POST_MARKET_REVIEW'))
    require(run == receipt['run'] and meta == receipt['handoff']
            and src['sop_version'] == doc['sop_version'] == recall['sop_version'] == 'V3.0_Rev1'
            and meta['digest_sha256'] == digest({k:v for k,v in doc.items() if k != 'handoff'})
            and meta['recall_sha256'] == digest(recall) and meta['purpose'] == 'RESEARCH_ONLY'
            and meta['trade_clearance'] is meta['forecast_credit'] is False)
    recorded = receipt['review_binding']
    require(recorded == binding(doc, recall, recorded['price_session'])
            and recorded['revision'] == receipt['revision_sha256']
            and recorded['queue_sha256'] == meta['queue_sha256'] == digest(src['pending_items']))
    routes = doc['routes_coverage']
    require(routes == src['routes_coverage'] and sorted(x['route_id'] for x in routes) == list(range(1,10)))
    result = dict(session=run['session_date'], mode=run['mode'], run_id=run['run_id'], target=meta['target'],
                  state=outer['state'], failure_stage=outer['failure_stage'], inner_binding_matches=True,
                  internal_holds=meta['holds'], active_pending=recorded['pending'],
                  queue_sha256=recorded['queue_sha256'], warnings_sha256=recorded['warnings_sha256'],
                  routes=dict(Counter(x['status'] for x in routes)), source=trusted['archive'],
                  publishable=False, forecast_credit=False, trade_clearance=False, watermark_advance=False,
                  complete=False, issuance_verified=False)
    if run['mode'] == 'POST_MARKET_REVIEW':
        post = doc['postmarket_continuity']
        retained = post['frozen_only_pending']
        require(isinstance(retained, list))
        match = False
        if morning is not None:
            require(sha256(morning).hexdigest() == trusted['morning'] == post['frozen_only_sha256'])
            earlier = parse(morning)
            require(earlier['mode'] == 'MORNING_SCAN' and earlier['calendar_gate']['session_date'] == run['session_date']
                    and digest(earlier['pending_items']) == digest(retained))
            match = True
        result.update(frozen_morning_count=len(retained), frozen_reference_matches=match,
                      continuity_credit=False, parent_status=post['status'], worker_status=post['worker']['status'],
                      empty_active_with_retained_work=bool(retained) and recorded['pending'] == 0)
    else:
        result['metrics'] = _metrics(doc, recorded['price_session'])
    return result
