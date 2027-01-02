"""Read verified inputs only. Keep producer coverage separate from the reviewer's work.

All counts describe the scanned population. They never issue a decision, certify a
whole universe or override an upstream hold. Uses only the standard library.
"""
from datetime import datetime, timedelta
import re

from titan.pipeline.review_contract import require
from titan.pipeline.route_scope import market_scope


def _scope(rows):
    """A calendar pass, a placeholder or a planned scope cannot attest research."""
    gaps = {}
    for r in rows:
        source, window, scope = [str(r.get(key) or '').strip() for key in ('source', 'window', 'scope')]
        if not source or source.startswith(('UNEXECUTED_OR_MISSING_SOURCE', 'Exchange Calendar Gate')):
            gaps[str(r['route_id'])] = 'No independent route source'
        elif (not scope or scope.startswith('Planned scope:') or not window or
              window == 'Source coverage window unverified'):
            gaps[str(r['route_id'])] = 'Missing executed scope or window'
    return gaps


def _observed(scan, market):
    """Descriptive extremes over all usable checks, before any signal selection.

    Equal extrema keep their total counts. The first three sorted listing keys
    illustrate ties without giving any priority to these examples.
    """
    proof = scan['validation']['route_checks']
    if not proof.get('components_sha256'):
        return {}
    held = scan['validation'].get('held') or {}
    measurements = proof.get('measurements') or {}
    components = proof.get('components') or {}
    out = {}
    for key, field, part in [('1', 'change_pct', None), ('2', 'reported_value_ratio20', None),
                             ('2', 'rvol20', 'rvol20'), ('3', 'quantity_ratio20', None),
                             ('3', 'delivery_pct', 'delivery_pct')]:
        route = market[key]
        panel = route.get(part, {}) if part else route
        if not panel.get('checked') or set(route['issues'] + panel['issues']) - {
                'unmatched_exchange_symbols', 'unverified_population_members', 'unmeasured_listings'}:
            continue
        rows = components if part else measurements
        values = {}
        for ident, row in rows.items():
            if ident in held or not isinstance(row, dict):
                continue
            record = row if part else (row.get(key) or {})
            if field in record:
                values[ident] = record[field]
        if len(values) != panel['checked']:
            continue
        points = dict(checked=len(values), route_id=int(key), population='Checked listings only')
        for label, value in (('low', min(values.values())), ('high', max(values.values()))):
            ids = sorted(k for k, v in values.items() if v == value)
            points[label] = dict(value=value, ties=len(ids), examples=ids[:3])
        out[field] = points
    return out


def _stamp(value):
    stamp = datetime.fromisoformat(value)
    require(stamp.utcoffset() is not None)
    return stamp


def _broker(refs, ceiling):
    """Carry only original note references already admitted by primary_evidence.collect."""
    require(isinstance(refs, list) and len(refs) <= 100)
    seen = set()
    for n in refs:
        require(set(n) == {'id', 'source_sha256', 'isin', 'published'}
                and n['id'].startswith('broker/') and n['id'][7:].strip() and n['id'] not in seen
                and re.fullmatch(r'[a-f0-9]{64}', n['source_sha256'])
                and re.fullmatch(r'IN[A-Z0-9]{9}[0-9]', n['isin'])
                and _stamp(n['published']) <= _stamp(ceiling))
        seen.add(n['id'])
    return refs


def route_supplements(doc):
    """Preserve references from the authenticated digest without inferring broker coverage."""
    research = doc.get('research_follow_up') or {}
    broker = research.get('market', {}).get('routes', {}).get('7', {})
    primary = research.get('review', {}).get('history', {}).get('primary') or {}
    notes = primary.get('broker_notes')
    if 'original_notes' in broker:
        require(broker['status'] == 'PARTIAL' and broker['complete_universe_verified'] is False
                and broker['original_notes'] == notes)
    if not notes:
        return {}
    # A failed market pass cannot erase a separate verified admission.
    require(primary['status'] == 'CHECKED'
            and re.fullmatch('[a-f0-9]{64}', primary['index_sha256']))
    return dict(broker_notes=_broker(notes, doc['handoff']['observed']),
                broker_index_sha256=primary['index_sha256'])


def ordinary_context(doc, frozen, price_session):
    """Supplement an ordinary release only after the caller verifies the full document set."""
    run = doc['run_metadata']
    meta = doc['handoff']
    result = dict(route_audit=audit_routes(doc['routes_coverage'], frozen=frozen,
                  price_session=price_session, observed=meta['observed'], cutoff=run['cutoff_time_ist'],
                  supplements=route_supplements(doc)))
    if 'scan_inputs' in doc:
        from titan.pipeline.scan_checklist import ordinary
        result['scan_checklist'] = ordinary(doc)
    if run['mode'] == 'WEEKLY_REVIEW':
        return result
    # Keep assessed, unissued candidates distinct from pending sources and
    # from actual issuance. An empty Python shortlist must not hide this set.
    result['unissued_register'] = frozen.get('developing_restriction_items', [])
    result['register_confers_forecast_credit'] = False
    active = doc['triage_summary']['pending_items']
    gaps = []
    result['research_gaps'] = gaps
    fields = ('pending_id','exact_unanswered_question','why_it_matters','next_checkpoint')
    if not all(isinstance(q.get(k), str) and q[k].strip() for q in active for k in fields):
        gaps.append('Incomplete original questions. Supplemental work unverified.')
        return result
    from titan.pipeline.research_handoff import summary, validate
    slot = dict(run=run['run_id'], mode=run['mode'], observed=meta['observed'])
    part = summary(doc, slot, price_session, gaps)
    packet = dict(slot=slot, queue=dict(active=active), research_handoff=part, price_session=price_session)
    if 'sector_evidence' in doc:
        packet['sector_evidence'] = doc['sector_evidence']
    packet['signals'] = (doc.get('momentum_scan') or {}).get('observations') or []
    validate(packet)
    result['research_handoff'] = part
    from titan.pipeline.review_batches import INSTRUCTION, ordinary_queue
    result['review_instruction'] = INSTRUCTION
    ordinary = ordinary_queue(active, part, slot)
    result['review_batch_index'] = dict(total=len(ordinary['items']), priority=ordinary['priority'],
        inventory_sha256=ordinary['inventory_sha256'], missing_parents=ordinary['unresolved_parents'],
        additional_references=len(ordinary['additional_pointers']))
    if 'sector_evidence' in packet:
        result['sector_evidence'] = packet['sector_evidence']
    return result


def _news_window(rows, observed, cutoff):
    """A later review must cover the gap from the last success, even after failed attempts."""
    marks = [x for x in rows if x.get('source_name') == 'BSE_CORPORATE_ANNOUNCEMENTS']
    try:
        mark, = marks
        prior, at, stop = map(_stamp, (mark['last_successful_coverage'], observed, cutoff))
        overlap = mark['overlap_minutes']
        require(prior <= _stamp(mark['attempted_at']) <= at <= stop
                and type(overlap) is int and overlap >= 0)
        return dict(last_success=prior.isoformat(), next_search_start=(prior-timedelta(minutes=overlap)).isoformat(),
                    through_cutoff_verified=False, scheduled_cutoff=stop.isoformat(),
                    uncovered_seconds=(stop-prior).total_seconds())
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
        return dict(last_success=None, next_search_start=None, through_cutoff_verified=False,
                    uncovered_seconds=None, reason='Missing or inconsistent source window')


def audit_routes(rows, scan=None, *, frozen=None, price_session=None,
                 observed=None, cutoff=None, supplements=None):
    """Use the frozen measurements only when the caller supplies a matching verified parent.

    A partial producer matrix does not become a full review on a successful
    download. Independent research needs its own source, window and scope.
    """
    require(isinstance(rows, list) and len(rows) == 9
            and all(type(r['route_id']) is int and r['status'] in ('Done', 'Partial', 'Unavailable')
                    for r in rows)
            and {r['route_id'] for r in rows} == set(range(1, 10)))
    result = dict(producer_routes=rows, scope_gaps=_scope(rows), forecast_credit=False, trade_clearance=False,
                  watermark_advance=False, market={}, independent_research='Separate evidence required')
    if supplements:
        require(set(supplements) == {'broker_notes','broker_index_sha256'} and supplements['broker_notes']
                and re.fullmatch('[a-f0-9]{64}', supplements['broker_index_sha256']))
        result['broker'] = dict(original_note_refs=_broker(supplements['broker_notes'], observed),
                                index_sha256=supplements['broker_index_sha256'],
                                status='Partial', scope='Original references only. Recheck thesis and date.',
                                complete_universe_verified=False)
    else:
        result['broker'] = dict(original_note_refs=[], status='Unavailable', scope='No admitted note references',
                                complete_universe_verified=False)
    if frozen is not None:
        if 'routes_coverage' in frozen:
            require(rows == frozen['routes_coverage'])
        else:
            result['market_gap'] = 'Missing frozen route matrix'
            return result
        result['bse_announcements'] = _news_window(frozen.get('watermarks', []), observed, cutoff)
        scan = frozen.get('momentum_scan')
        if frozen['calendar_gate'].get('is_trading_day') is False:
            result['market_gap'] = 'Closed session. Check the last completed price session separately.'
            return result
        if scan and scan.get('signal_session'):
            require(price_session and scan['signal_session'] == price_session
                    and _stamp(scan['observed_at']) <= _stamp(observed) <= _stamp(cutoff))
        else:
            scan = None
    if scan:
        result['signal_session'] = scan['signal_session']
        result['market'] = market_scope(scan)
        result['scanned_listings'] = scan['listing_count']
        if result['market']['1']['checked'] is not None:
            result['observed_extremes'] = _observed(scan, result['market'])
    else:
        result['market_gap'] = 'No matched market scan. Missing measurements are unknown.'
    return result
