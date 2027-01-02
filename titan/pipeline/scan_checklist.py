"""Read-only SOP V3 inputs, disclosure receipts and open-question accounting.

An input group's status is the connector's evidence about that acquisition.
It cannot change a route status, confer review credit, or advance coverage.
The authenticated worklist holds all versions of each question. Here we
reference that inventory by digest rather than copying large text fields.
"""
from collections import Counter
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import re
from urllib.parse import urlsplit

from titan.pipeline.review_contract import IST, digest, parse, require
from titan.pipeline.review_worklist import worklist


VERSION = 'TITAN_SCAN_CHECKLIST_1'
JOBS = dict(EVENING_DISCOVERY='ingest-eod', MORNING_SCAN='ingest-morning',
            POST_MARKET_REVIEW='ingest-postmarket', WEEKLY_REVIEW='ingest-weekly')
BSE = 'BSE_ANNOUNCEMENTS'
ROUTES = dict(equity_delivery=[1, 2, 3, 4], indices=[8], bse_bhavcopy=[1, 2, 4],
              market_quotes=[1, 2], announcements=[5], delivery=[3], bulk_block=[6],
              bulk_deals=[6], block_deals=[6], breadth=[8], high_low=[4],
              corporate_actions=[9], ca_feed=[9], symbol_sector_map=[8],
              shareholding=[6], pledges=[6], NSE_BHAVCOPY_EOD=[1, 2, 3, 4],
              NSE_INDEX_CLOSES=[8], BSE_BHAVCOPY_EOD=[1, 2, 4])
CAPTURE_STATES = ('PENDING', 'UNAVAILABLE', 'REUSED', 'ARCHIVED', 'QUARANTINED', 'NO_ATTACHMENT')
STAGES = ('listing', 'request', 'response', 'download', 'validation', 'storage', 'readback')
HTTP = ('listing_http', 'attachment_http')
STAGE_STATES = ('NOT_RUN', 'UNKNOWN', 'OK', 'FAILED', 'REUSED')
ORDINARY_BINDING = 'Original capture before ordinary release'
JOBS_ERRORS = (ValueError, OSError, AttributeError, TypeError, KeyError, IndexError, OverflowError)


def _hash(s):
    return isinstance(s, str) and bool(re.fullmatch(r'[a-f0-9]{64}', s))


def _when(s):
    t = datetime.fromisoformat(s)
    require(t.utcoffset() is not None)
    return t.astimezone(IST)


def _url(s):
    # Do not propagate query strings, credentials or untrusted error traces.
    if not isinstance(s, str):
        return None
    u = urlsplit(s)
    if u.scheme == 'https' and u.hostname and u.username is u.password is None:
        return 'https://' + u.hostname + u.path
    return None


def _artifact(r):
    return {k: r[k] for k in ('file', 'filename', 'bytes', 'rows', 'sha256', 'source_date',
                                'file_date', 'effective_date', 'retrieved_at') if k in r}


def _classify(r, artifacts):
    state = str(r.get('status') or 'UNKNOWN').upper()
    text = str(r.get('error') or '')
    code = r.get('http_status') or r.get('page_http_status')
    # An error may include a date or an unrelated byte count. Only interpret
    # a recognizable HTTP response token, never diagnose based on file absence.
    match = re.search(r'HTTP(?:/source validation failed| status)?[: ]+(\d{3})\b', text, re.I)
    if match:
        code = int(match[1])
    if (r.get('access_errors') or r.get('nse_denied') or 'DENI' in state or state.startswith(('BLOCKED', 'ACCESS_BLOCKED'))
            or str(code) in ('401', '403', '429')):
        return ('Unavailable', 'Access held or throttled', 'Stop this path. Verify authorization and the next permitted window.')
    if str(code) == '404':
        return ('Unavailable', 'HTTP 404. Cause unknown.', 'Check the dated official listing and requested path before reuse.')
    if r.get('edition_state') == 'PENDING_PUBLICATION' or state == 'DEFERRED_TO_EVENING':
        return ('Pending', 'Edition or collection deferred', r.get('next_scheduled_check_ist')
                or 'Hold the earlier edition separately. Check the dated edition at the next eligible scan.')
    if 'TIMEOUT' in text.upper():
        return ('Unavailable', 'Timeout in collector', 'Inspect collection stage and source controls before the next eligible scan.')
    if (r.get('record_dates_match') is False or r.get('window_dates_match') is False
            or r.get('unique_ids') is False or (code is not None and not str(code).startswith('2'))):
        return ('Unavailable', 'Source, date or identity check failed', 'Quarantine affected evidence and inspect its receipt.')
    if ((state.startswith('VALIDATED_') or state == 'OK') and artifacts
            and all(_hash(a.get('sha256')) for a in artifacts)):
        return ('Done', 'Connector validation receipt only', 'Verify edition, scope, identity and dependencies before use.')
    if state in ('PARTIAL', 'NOT_PUBLISHED_OR_NO_SESSION', 'PENDING_PUBLICATION'):
        return ('Pending', 'Coverage or edition unconfirmed', 'Resolve outstanding scope at the next eligible source check.')
    return ('Unavailable', 'Validation receipt missing or unsuccessful', 'Check the connector receipt and applicable source edition.')


def _input(group, ref, r, parent):
    name = r.get('filename') or r.get('file') or r.get('dataset') or ref
    files = [_artifact(f) for export in r.get('exports', []) for f in export.get('files', [])]
    files += [_artifact(f) for f in r.get('downloads', [])]
    if r.get('file') or r.get('filename'):
        files.append(_artifact(r))
    status, reason, nxt = _classify(r, files)
    routes = ROUTES.get(ref, [])
    dependency = ('Discovery' if routes else 'Identity and access' if group in ('nse_reports', 'reference_data')
                  or ref in ('security_master', 'regulatory_files', 'asm', 'gsm') else 'Source scope')
    attempted = r.get('attempted', r.get('network_attempted'))
    return dict(group=group, name=name, routes=routes, dependency=dependency, status=status,
                reason=reason, next_check=nxt, collector_status=r.get('status', 'UNKNOWN'),
                expected_edition=r.get('required_date') or r.get('file_date') or r.get('requested_date')
                or r.get('requested_report_date') or r.get('requested_dates') or r.get('report_date'),
                observed_edition=r.get('observed_edition') or r.get('source_date') or r.get('source_dates')
                or r.get('as_of') or (r.get('file_date') if status == 'Done' else None),
                effective_date=r.get('effective_date'), source=_url(r.get('source_url') or r.get('url') or r.get('source')),
                receipt_time=r.get('retrieved_at') or r.get('retrieval_utc') or r.get('retrieval_time_utc')
                or r.get('finished_at') or parent.get('generated_at_ist') or parent.get('finished_at'),
                attempted=attempted if type(attempted) is bool else None, artifacts=files)


def datasets(summary):
    """Project each recorded dataset, including unavailable and deferred inputs.

    A connector that failed before enumerating children gets a group-level
    receipt. Never assume a zero-row outage or a fixed number of daily files.
    """
    result = []
    for group, step in sorted(summary['steps'].items()):
        m = step.get('manifest') or step
        specs = [(r.get('dataset') or group, r) for r in m.get('datasets', [])]
        specs.extend(sorted(m.get('fetches', {}).items()))
        for ref, r in specs or [(group, m)]:
            result.append(_input(group, ref, r, m))
    for ref, r in sorted(summary.get('deferred_feeds', {}).items()):
        result.append(_input('deferred', ref, r, {}))
    return result


def _read(path, limit=8 * 1024**2):
    require(not path.is_symlink() and path.is_file() and 0 < path.stat().st_size <= limit)
    return path.read_bytes()


def _listed(packet):
    sub = packet.get('filing_subset') or {}
    return sub.get('links', []) + sub.get('completed_links', [])


def _inputs(packet, staging, started, summary):
    slot = packet['slot']
    try:
        job = JOBS[slot['mode']]
        require(started is not None and started.utcoffset() is not None)
        if summary is None:
            base = Path(staging) / job / slot['session']
            require(not any(p.is_symlink() for p in (base.parent.parent, base.parent, base)))
            raw = _read(base / 'ingest_summary.json')
            summary = parse(raw)
            exact = sha256(raw).hexdigest()
        else:
            # Offline decoded inputs cannot claim the original byte hash.
            exact = None
        require(summary['job'] == job and summary['date_tag'] == slot['session']
                and _when(summary['started_at_ist']) == started
                and started.astimezone(IST).date().isoformat() == slot['session']
                and started <= _when(summary['finished_at_ist']) <= _when(slot['observed']))
        if exact:
            for link in _listed(packet):
                require(link['summary_sha256'] == exact)
        projection = ingest_inputs(summary)
        require(summary.get('scan_inputs', projection) == projection)
        return dict(state='Recorded', summary_sha256=exact, record_sha256=digest(summary),
                    job=job, session=slot['session'], started=summary['started_at_ist'],
                    finished=summary['finished_at_ist'], datasets=projection['datasets'])
    except JOBS_ERRORS:
        return dict(state='Unavailable', datasets=[], reason='No matching run-scoped ingestion receipt',
                    next_check='Inspect the exact job, session, source hash and start time.')


def _request(row):
    return digest([row['news_id'].lower(), row['code'], row['file_name']])


def _check_stages(item):
    stages = item['stages']
    require(isinstance(stages, dict) and set(stages) == set(STAGES + HTTP))
    require(all(stages[k] in STAGE_STATES for k in STAGES))
    require(all(stages[k] is None or (type(stages[k]) is int and 100 <= stages[k] <= 599)
                for k in HTTP))
    if stages['listing_http'] is not None:
        require(stages['listing'] in ('OK', 'FAILED'))
    if stages['listing'] == 'OK':
        require(stages['listing_http'] == 200)
    if stages['request'] == 'OK':
        require(item['attempted'] and stages['listing'] in ('OK', 'REUSED'))
    code = stages['attachment_http']
    if code is not None:
        require(stages['request'] == 'OK' and stages['response'] == ('OK' if code == 200 else 'FAILED'))
    else:
        require(stages['response'] not in ('OK', 'FAILED'))
    if stages['readback'] in ('OK', 'FAILED'):
        require(stages['storage'] == 'OK')
    if item['result'] == 'ARCHIVED':
        require(stages['download'] in ('OK', 'REUSED') and stages['response'] != 'FAILED'
                and stages['validation'] == stages['storage'] == stages['readback'] == 'OK')


def _audit_index(audit, packet, started):
    """Bind collector claims to exact notices. Never count invocation as delivery."""
    if audit['state'] != 'Recorded':
        require(audit['state'] in ('Unavailable', 'Quarantined') and not audit.get('outcomes'))
        return {}
    slot = packet['slot']
    subset = packet.get('filing_subset') or {}
    if packet.get('failure_stage') == 'ORDINARY':
        raw = packet.get('raw_source_sha256') or subset.get('raw_source_sha256')
        require('archive_sha256' not in packet and audit['withheld_sha256'] is None
                and audit['binding'] == ORDINARY_BINDING and _hash(raw)
                and audit['source_digest_sha256'] == raw)
    else:
        require(_hash(packet['archive_sha256'])
                and ((audit['withheld_sha256'] == packet['archive_sha256'] and audit['binding'] == 'Held archive')
                     or (packet.get('failure_stage') == 'FILING' and audit['withheld_sha256'] is None
                         and audit['binding'] == 'Original capture before filing hold')))
    require(audit['schema'] == 'TITAN_FILING_RESEARCH_AUDIT_1' and audit['publishable'] is False
            and audit['day'] == slot['session'] and audit['start'] == started
            and audit['run_id'] == slot['run'] and _hash(audit['source_digest_sha256'])
            and audit['status'] in ('RECORDED', 'PENDING', 'FAILED') and _hash(audit['receipt_sha256']))
    snapshot = subset.get('read_window', {}).get('snapshot', slot['cutoff'])
    require(_when(started) <= _when(audit['finished']) <= _when(snapshot) <= _when(slot['cutoff'])
            and audit['trade_clearance'] is audit['forecast_credit'] is audit['watermark_advance'] is False
            and (not subset.get('raw_source_sha256') or subset['raw_source_sha256'] == audit['source_digest_sha256'])
            and type(audit['outside_scope']) is int and audit['outside_scope'] >= 0
            and _hash(audit['outside_scope_sha256']))
    if audit['status'] == 'RECORDED':
        require(_hash(audit['research_sha256']) and
                re.fullmatch('research-[0-9]{8}T[0-9]{12}-' + audit['research_sha256'] + '[.]json', audit['research']))
    rows = {_request(row): row for row in packet['observations']['rows']}
    for key, item in audit['outcomes'].items():
        require(key in rows and key == item['key'] and rows[key]['news_id'] == item['news']
                and item['result'] in CAPTURE_STATES and type(item['attempted']) is bool)
        if 'stages' in item:
            _check_stages(item)
        require(item['attempted'] == ('attempted_at' in item)
                and ('returned_at' not in item or item['attempted']))
        times = [_when(item[k]) for k in ('attempted_at', 'returned_at', 'readback_at') if k in item]
        if times:
            require(times == sorted(times) and _when(started) <= times[0] <= times[-1] <= _when(audit['finished'])
                    and _when(rows[key]['public_ist']) <= times[0])
        if item['result'] == 'ARCHIVED':
            require(item['archive'] in (key+'.zip', key+'.source.zip') and _hash(item['sha256'])
                    and _hash(item['original_sha256']) and 'readback_at' in item
                    and (not item['attempted'] or 'returned_at' in item))
        if item['result'] == 'NO_ATTACHMENT':
            require(not rows[key]['file_name'] and not item['attempted'])
    return audit['outcomes']


def _capture(packet, staging, started):
    if staging is None or started is None:
        return dict(state='Unavailable')
    try:
        from titan.ingest.filing_archive import receipt_path
        folder = Path(staging).parent / 'processed'
        require(not folder.is_symlink())
        path = receipt_path(folder, started.isoformat())
        if not path.exists():
            return dict(state='Unavailable')
        raw = _read(path)
        audit = parse(raw)
        source = _read(folder / 'sop_v3_latest_session_digest.json', 64 * 1024**2)
        require(sha256(source).hexdigest() == audit['source_digest_sha256']
                and digest(parse(source)) == packet['slot']['revision'])
        selected = {k: audit[k] for k in ('schema', 'publishable', 'start', 'day', 'withheld_sha256',
                                          'run_id', 'status', 'reason', 'source_digest_sha256', 'finished',
                                          'trade_clearance', 'forecast_credit', 'watermark_advance',
                                          'research', 'research_sha256')}
        # A collector plan may retain unrelated prior days. Preserve the digest
        # and count, while only binding exact in-scope request keys here.
        wanted = {_request(r) for r in packet['observations']['rows']}
        outside = {k: v for k, v in audit['outcomes'].items() if k not in wanted}
        allowed = ('key', 'news', 'result', 'reason', 'attempted', 'attempted_at', 'returned_at',
                   'readback_at', 'archive', 'sha256', 'original_sha256', 'deferred_text', 'stages')
        selected.update(state='Recorded', receipt_sha256=sha256(raw).hexdigest(),
                        binding=('Held archive' if audit['withheld_sha256'] else
                                 ORDINARY_BINDING if packet.get('failure_stage') == 'ORDINARY' else
                                 'Original capture before filing hold'),
                        outside_scope=len(outside), outside_scope_sha256=digest(outside),
                        outcomes={k: {f: v[f] for f in allowed if f in v}
                                  for k, v in audit['outcomes'].items() if k in wanted})
        _audit_index(selected, packet, started.isoformat())
        return selected
    except JOBS_ERRORS:
        return dict(state='Quarantined')


def _identity_gaps(packet, doc):
    """An inferred ticker or ISIN is insufficient when absent from the notice."""
    reg = packet['observations']
    if reg['status'] != 'VERIFIED_EXPORT':
        return sorted(row['news_id'] for row in reg['rows'])
    from titan.pipeline.consolidation import identity, notice_map
    ann = notice_map(doc)
    active = {q['source_record_id']: q for q in packet['queue']['active'] or [] if q.get('source') == BSE}
    gaps = []
    for row in reg['rows']:
        key = row['news_id']
        try:
            require(ann[key]['isin'] and digest(ann[key]) == row['evidence']['row_sha256']
                    and identity(active[key], ann))
        except JOBS_ERRORS:
            gaps.append(key)
    return sorted(gaps)


def _next(identity, attachment, capture, worker):
    if not identity:
        return 'Resolve the exchange issuer and ISIN before linking a document.'
    if not attachment:
        return 'Check the full exchange notice and any matching issuer disclosure.'
    if capture in ('UNAVAILABLE', 'QUARANTINED'):
        return 'Check the source hold, identity and integrity at the next eligible review.'
    if worker in ('Assessed', 'Routine'):
        return 'Reopen the original and review the scoped finding and counterevidence.'
    return 'Verify the receipt and original pages for this notice at the next eligible review.'


def _references(news, lead, result, read):
    """A filing is counted once even when more than one proof carries its URL."""
    refs = {}
    if result:
        require(result['notice'] == news and result['status'] in ('Routine', 'Assessed'))
        refs['worker'] = result['source_url']
    if read:
        require(read['announcement']['news_id'] == news)
        refs['readback'] = read['url']
    if lead:
        require(lead['news_id'] == news)
        refs['listing'] = lead['url']
    require(all(url and url == _url(url) for url in refs.values()))
    return refs


def _reference_counts(scope, rows):
    """Partition current BSE notices. URL aliases and prior questions are not extra notices."""
    linked = [r for r in rows if r['reference_url']]
    urls = {u for r in linked for u in r['reference_origins'].values()}
    states = Counter(r['reference_kind'] for r in linked)
    missing = Counter(r['reference_kind'] for r in rows if not r['reference_url'])
    require(sum(states.values()) + sum(missing.values()) == len(rows))
    return {scope + '_notices': len(rows), scope + '_references': len(linked),
            scope + '_witnessed_links': sum('listing' in r['reference_origins'] for r in linked),
            scope + '_reference_urls': len(urls), scope + '_reference_states': dict(states),
            scope + '_without_reference': dict(missing)}


def _stage_counts(rows):
    # Legacy receipts and no receipt are both unknown, never evidence of an HTTP failure.
    return dict(stages={k: dict(Counter((r['stages'] or {}).get(k, 'UNKNOWN') for r in rows))
                        for k in STAGES},
                http={k: dict(Counter(str(r['stages'][k]) for r in rows
                                     if r['stages'] and r['stages'][k] is not None))
                      for k in HTTP})


def _build(packet, inputs, audit, identity_gaps, start, marks):
    inv = worklist(packet)
    active = packet['queue']['active'] or []
    earlier = {tuple(row['source_key']) for row in inv['rows'] if row['earlier']}
    fresh_known = not inv['unresolved_parents']
    priority = [q for q in active if q.get('research_priority') == 'Priority']
    fresh = [q for q in priority if (q.get('source'), q.get('source_record_id')) not in earlier]
    current = {q.get('source_record_id'): (i, q) for i, q in enumerate(active) if q.get('source') == BSE}
    reg = packet['observations']
    assigned = _audit_index(audit, packet, start)
    gaps = set(identity_gaps)
    require(sorted(gaps) == identity_gaps and gaps <= {r['news_id'] for r in reg['rows']})
    subset = packet.get('filing_subset') or {}
    links = {item['decision_id']: item for item in subset.get('links', [])}
    listed = {item['decision_id']: item for item in _listed(packet)}
    results = {item['result']['decision_id']: item['result'] for item in subset.get('completed', [])}
    pending = {k: reason for reason, ids in subset.get('pending', {}).items() for k in ids}
    deferred = set(subset.get('read_window', {}).get('deferred', []))
    verified = subset.get('verified_reads', {})
    excerpts = subset.get('passages', {})
    require(len(links) == len(subset.get('links', [])) and len(results) == len(subset.get('completed', []))
            and not results.keys() & pending.keys() and links.keys() <= pending.keys())
    require(len(listed) == len(_listed(packet)) and listed.keys() - links.keys() <= results.keys())
    require(len(reg['rows']) == len({row['news_id'] for row in reg['rows']}))
    filings = []
    for i, row in enumerate(reg['rows']):
        news = row['news_id']
        idx, q = current.get(news, (None, {}))
        key = _request(row)
        decision = q.get('decision_id')
        worker = results.get(decision, {}).get('status', 'Pending')
        link = links.get(decision)
        is_priority = q.get('research_priority') == 'Priority' if q else None
        is_fresh = (BSE, news) not in earlier if fresh_known and q else None
        matched = news not in gaps
        if matched:
            require(reg['status'] == 'VERIFIED_EXPORT' and q.get('attachment') == row['file_name']
                    and re.fullmatch(r'IN[A-Z0-9]{10}', q['security']['isin']))
        item = assigned.get(key, {})
        outcome = item.get('result')
        refs = _references(news, listed.get(decision), results.get(decision), verified.get(decision))
        kind = ('Quarantined' if outcome == 'QUARANTINED' else
                'Unavailable' if outcome == 'UNAVAILABLE' else worker)
        status = ('Unavailable' if outcome in ('UNAVAILABLE', 'QUARANTINED') else
                  'Done' if worker in ('Assessed', 'Routine') and matched else 'Pending')
        reason = item.get('reason') or pending.get(decision) or (
            'Scoped worker result only' if worker != 'Pending' else 'Original verification outstanding')
        filings.append(dict(news_id=news, decision_id=decision, observation=i, queue_index=idx,
                            priority=is_priority, fresh=is_fresh, identity=matched,
                            link=link['url'] if link else None, status=status, worker_status=worker,
                            reference_url=next(iter(refs.values()), None), reference_origins=refs,
                            reference_kind=kind, stages=item.get('stages'),
                            reason=reason, next_check=_next(matched, row['file_name'], outcome, worker),
                            attempted=item.get('attempted'), capture_result=outcome,
                            archive_read=decision in verified, deferred=decision in deferred,
                            pending_excerpts=len(excerpts.get(decision, [])),
                            **{k: item[k] for k in ('attempted_at', 'returned_at', 'readback_at') if k in item}))
    priority_rows = [r for r in filings if r['priority']]
    linked = [r for r in priority_rows if r['link']]
    fresh_links = [r for r in linked if r['fresh']]
    represented = [r['decision_id'] for r in filings if r['reference_url']]
    require(len(linked) == len(links) and len(represented) == len(set(represented))
            and set(represented) == links.keys() | results.keys() | verified.keys())
    rows = inputs['datasets']
    routes = packet['routes']
    counts = dict(current_items=inv['current_sources'], earlier_only=inv['earlier_only'],
                  distinct_sources=inv['total_sources'], question_versions=inv['total_question_versions'],
                  current_priority=len(priority), priority_links=len(linked), worker_scope=inv['counts'],
                  dataset_status=dict(Counter(r['status'] for r in rows)),
                  route_status=dict(Counter(r.get('status', 'Unavailable') for r in routes)),
                  filing_status=dict(Counter(r['status'] for r in filings)),
                  receipt_outcomes=dict(Counter(v['result'] for v in assigned.values())),
                  capture_unknown=len(filings)-len(assigned))
    counts.update(_reference_counts('filing', filings))
    counts.update(_reference_counts('priority', priority_rows))
    counts.update(_stage_counts(filings))
    new_filings = [r for r in priority_rows if r['fresh']]
    new = dict(fresh_priority=len(fresh), fresh_priority_links=len(fresh_links),
               fresh_archive_reads=sum(r['archive_read'] for r in new_filings),
               fresh_deferred=sum(r['deferred'] for r in new_filings),
               fresh_attempted=sum(r['attempted'] is True for r in new_filings),
               fresh_attempt_unknown=sum(r['attempted'] is None for r in new_filings),
               fresh_filing_worker=dict(Counter(r['worker_status'] for r in new_filings)),
               fresh_matched_links=sum(r['identity'] for r in fresh_links),
               fresh_identity_open=sum(not r['identity'] for r in fresh_links),
               fresh_no_attachment=sum(bool(r['priority'] and r['fresh'] and not reg['rows'][r['observation']]['file_name'])
                                       for r in filings),
               fresh_ownership=sum(q.get('source') == 'NSE_BULK_BLOCK_DEALS' for q in fresh))
    new.update(_reference_counts('fresh_priority', new_filings))
    new.update({'fresh_priority_' + k: v for k, v in _stage_counts(new_filings).items()})
    counts.update(new if fresh_known else dict.fromkeys(new))
    out = dict(schema=VERSION, slot_sha256=digest(packet['slot']), start=start,
               inventory_sha256=inv['inventory_sha256'], counts=counts, inputs=inputs,
               routes=routes, watermarks=marks, capture=audit, identity_gaps=identity_gaps,
               filings=filings, unresolved_parents=inv['unresolved_parents'],
               worklist_scope='All current and inherited questions by inventory digest. No automatic closure.',
               reference_scope='Current BSE notices with worker, readback or listing URLs. '
                               'Priority links count only outstanding listing leads. Worker scope remains separate.',
               attempt_scope='Collector invocation only. No matching receipt means unknown.',
               review_credit=False, watermark_advance=False, forecast_credit=False, trade_clearance=False)
    out['content_sha256'] = digest(out)
    return out


def attach(packet, doc, *, staging=None, started=None, summary=None):
    """Attach after parent reconciliation and filing enrichment, before receipt sealing."""
    require(digest(doc) == packet['slot']['revision'])
    inputs = _inputs(packet, staging, started, summary)
    audit = _capture(packet, staging, started)
    packet['scan_checklist'] = _build(packet, inputs, audit, _identity_gaps(packet, doc),
                                      started.isoformat() if started else None,
                                      doc['run_metadata'].get('watermarks', []))
    return packet['scan_checklist']


def validate(packet):
    """Portable reader check against the sealed packet. No files, imports of collector code or network."""
    if 'scan_checklist' not in packet:
        return  # pre-checklist evidence
    index = packet['scan_checklist']
    inputs = index['inputs']
    if inputs['state'] == 'Recorded':
        slot = packet['slot']
        require(inputs['session'] == slot['session'] and inputs['job'] == JOBS[slot['mode']]
                and _when(inputs['started']) == _when(index['start'])
                and _when(index['start']) <= _when(inputs['finished']) <= _when(slot['observed'])
                and _hash(inputs['record_sha256']))
        if inputs['summary_sha256'] is not None:
            require(_hash(inputs['summary_sha256']) and all(
                link['summary_sha256'] == inputs['summary_sha256']
                for link in _listed(packet)))
        require(all(r['status'] in ('Done', 'Pending', 'Unavailable') and r['reason'] and r['next_check']
                    and (r['status'] != 'Done' or (r['artifacts'] and all(
                        _hash(f['sha256']) for f in r['artifacts']))) for r in inputs['datasets']))
    else:
        require(inputs['state'] == 'Unavailable' and inputs['datasets'] == [])
    expected = _build(packet, inputs, index['capture'], index['identity_gaps'], index['start'], index['watermarks'])
    require(index == expected)


def ingest_inputs(summary):
    """Producer projection. A malformed optional receipt cannot erase other feeds."""
    rows = []
    for group, step in sorted(summary['steps'].items()):
        try:
            rows.extend(datasets(dict(steps={group: step})))
        except JOBS_ERRORS:
            rows.append(_input(group, group, {'status': 'UNREADABLE'}, {}))
    for ref, step in sorted(summary.get('deferred_feeds', {}).items()):
        try:
            rows.append(_input('deferred', ref, step, {}))
        except JOBS_ERRORS:
            rows.append(_input('deferred', ref, {'status': 'UNREADABLE'}, {}))
    return dict(schema=VERSION, datasets=rows, datasets_sha256=digest(rows),
                route_credit=False, review_credit=False, watermark_advance=False)


def ordinary_inputs(path, run, observed):
    """Bind only a contemporaneous job's *reported* inputs before sealing the digest."""
    try:
        require(not path.parent.is_symlink() and not path.parent.parent.is_symlink())
        raw = _read(path)
        src = parse(raw)
        job = JOBS[run['mode']]
        require(path.parent.name == src['date_tag'] == run['session_date']
                and path.parent.parent.name == src['job'] == job and observed is not None
                and _when(src['started_at_ist']).date().isoformat() == src['date_tag']
                and _when(src['started_at_ist']) <= _when(src['finished_at_ist'])
                <= observed <= _when(run['cutoff_time_ist'])
                and src['is_trading_day'] is run['is_trading_day'])
        rec = ingest_inputs(src)
        require(src['scan_inputs'] == rec)
        return dict(rec, state='Recorded', job=job, run=run['run_id'], session=src['date_tag'],
                    started=src['started_at_ist'], finished=src['finished_at_ist'],
                    summary_sha256=sha256(raw).hexdigest())
    except JOBS_ERRORS:
        return dict(state='Unavailable', reason='No matching input checklist', datasets=[])


def ordinary(doc):
    """Only after ordinary publication and revision validation.

    No held-worker or post-freeze file evidence is borrowed. An unresolved
    frozen queue item remains unresolved regardless of its attachment name.
    """
    run = doc['run_metadata']
    inputs = doc.get('scan_inputs')
    try:
        require(inputs['state'] == 'Recorded' and inputs['schema'] == VERSION
                and inputs['route_credit'] is inputs['review_credit'] is inputs['watermark_advance'] is False
                and inputs['run'] == run['run_id'] and inputs['session'] == run['session_date']
                and inputs['job'] == JOBS[run['mode']] and _hash(inputs['summary_sha256'])
                and _when(inputs['started']).date().isoformat() == run['session_date']
                and _when(inputs['started']) <= _when(inputs['finished']) <= _when(doc['handoff']['observed'])
                and inputs['datasets_sha256'] == digest(inputs['datasets']))
    except JOBS_ERRORS:
        inputs = dict(state='Unavailable', reason='No matching input checklist', datasets=[])
    rows = []
    active = doc.get('triage_summary', {}).get('pending_items', [])
    for i, q in enumerate(active):
        if q.get('source') != BSE:
            continue
        rows.append(dict(queue_index=i, news_id=q.get('source_record_id'), decision_id=q.get('decision_id'),
                         priority=q.get('research_priority') == 'Priority', file=q.get('attachment'),
                         status='Pending', attempted=None, reason='Original question open at freeze',
                         next_check=q.get('next_checkpoint')))
    return dict(schema=VERSION, run=run['run_id'], inputs=inputs, filings=rows,
                routes=doc['routes_coverage'], queue_sha256=digest(active),
                scope='Original queue and connector reports. No post-freeze capture inference.',
                review_credit=False, watermark_advance=False, forecast_credit=False, trade_clearance=False)
