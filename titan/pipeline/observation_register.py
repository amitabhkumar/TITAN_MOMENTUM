"""Read-only BSE question register. The caller must pin each input independently."""
from datetime import datetime
import re
from urllib.parse import urlsplit

from titan.pipeline.review_contract import IST, digest, require


def _text(s):
    return isinstance(s, str) and bool(s.strip())


def _sha(s):
    return isinstance(s, str) and bool(re.fullmatch('[0-9a-f]{64}', s))


def _clock(s, *, exchange=False):
    t = datetime.fromisoformat(s)
    if exchange and t.tzinfo is None:  # BSE DissemDT and news_dt are local clocks
        t = t.replace(tzinfo=IST)
    require(t.utcoffset() == IST.utcoffset(None))
    return t


def _add(index, row):
    key = row['news_id']
    require(_text(key) and re.fullmatch('[a-z0-9_-]{1,100}', key) and key not in index
            and re.fullmatch('[0-9]{6}', row['code'])
            and all(_text(row[f]) for f in ('issuer', 'question', 'why', 'next_check')))
    index[key] = row


def _verified(ann, queue, run, observed):
    a, rows = ann['acquisition'], ann['rows']
    require(_clock(a['cutoff']) == observed and rows
            and all(type(a[k]) is int and a[k] >= 0 for k in (
                'source_rows', 'public_by_cutoff', 'excluded_unknown_time', 'excluded_after_cutoff'))
            and a['public_by_cutoff'] == ann['total_unique'] == len(rows)
            and a['source_rows'] == len(rows) + a['excluded_unknown_time'] + a['excluded_after_cutoff'])
    pending = {}
    for q in queue:
        if q['source'] == 'BSE_ANNOUNCEMENTS':
            key = q['source_record_id']
            require(key not in pending)
            pending[key] = q
    index = {}
    for i, raw in enumerate(rows):
        key = raw['news_id']
        q = pending[key]
        public = _clock(raw['news_dt'], exchange=True)
        require(public == _clock(q['public_time'], exchange=True) <= observed
                and raw['attachment'] == q['attachment'] and _text(q['pending_id']))
        _add(index, dict(news_id=key, code=raw['scrip_code'], issuer=raw['company_name'],
                         public_ist=public.isoformat(), file_name=raw['attachment'],
                         question=q['exact_unanswered_question'], why=q['why_it_matters'],
                         next_check=q['next_checkpoint'], pending_id=q['pending_id'],
                         evidence=dict(run_id=run['run_id'], row_sha256=digest(raw),
                                       pointer=f'/incoming_evidence/bse_announcements/rows/{i}')))
    require(index.keys() == pending.keys())
    return index


def _partial(cap):
    end = _clock(cap['observed'])
    peak, missing = cap['peak'], cap['positions_unobserved']
    require(end.date().isoformat() == cap['session'] and end <= _clock(cap['cutoff'])
            and _clock(cap['cutoff']).date() == end.date()
            and all(_text(cap[k]) for k in ('mode','run_id','target'))
            and _sha(cap['manifest_sha256']) and _sha(cap['queue_sha256'])
            and type(peak) is int and type(missing) is list and cap['rows']
            and all(type(x) is int and 1 <= x <= peak for x in missing)
            and len(missing) == len(set(missing)) and len(cap['rows']) + len(missing) == peak)
    for i, src in enumerate(cap['sources']):
        url = urlsplit(src['url'])
        require(type(src['index']) is int and src['index'] == i and _sha(src['sha256'])
                and url.scheme == 'https' and url.netloc == 'api.bseindia.com'
                and url.path == '/BseIndiaAPI/api/AnnSubCategoryGetData/w'
                and _clock(src['retrieved_at']).date() == end.date() and _clock(src['retrieved_at']) <= end)
    index = {}
    for raw in cap['rows']:
        i = raw['source_index']
        require(type(i) is int and 0 <= i < len(cap['sources']) and _sha(raw['subject_sha256']))
        src = cap['sources'][i]
        require(_clock(raw['public_ist']).date() == end.date()
                and _clock(raw['public_ist']) <= _clock(src['retrieved_at']))
        row = {k:raw[k] for k in ('news_id', 'code', 'issuer', 'public_ist', 'question',
                                    'subject_sha256', 'file_name')}
        _add(index, dict(row, why='The original terms and effective date remain unverified.',
                         next_check='Check the original and dated amendments at the next eligible review.',
                         evidence=dict(run_id=cap['run_id'], mode=cap['mode'], source_index=i,
                                       page_sha256=src['sha256'], received_ist=src['retrieved_at'],
                                       manifest_sha256=cap['manifest_sha256'], url=src['url'])))
    return index


def _match_detail(detail, cap, index):
    require(detail['status'] == 'PARTIAL' and detail['scope'] == 'OBSERVED_ROWS_ONLY'
            and all(detail[k] == cap[k] for k in ('manifest_sha256', 'session', 'run_id'))
            and detail['observed_at'] == cap['observed'] and detail['observed_count'] == len(index)
            and detail['reported_peak'] == cap['peak'] and detail['quarantined_count'] == 0
            and detail['unobserved_position_count'] == len(cap['positions_unobserved'])
            and detail['watermark_advance'] is detail['coverage_complete'] is False)
    if detail['detail'] == 'MANIFEST_ONLY':
        return
    require(detail['detail'] == 'ALL_OBSERVED' and detail['sources'] == cap['sources']
            and detail['unobserved_positions'] == cap['positions_unobserved'])
    seen = set()
    for key, code, public, src, q in detail['rows']:
        nid = key.lower()
        row = index[nid]
        require(nid not in seen and code == row['code'] and type(src) is int
                and src == row['evidence']['source_index']
                and _clock(public, exchange=True) == _clock(row['public_ist'])
                and type(q) is int and q >= 0 and detail['questions'][q] == row['question'])
        seen.add(nid)
    require(seen == index.keys())


def _link(index, prior, observed):
    as_of = _clock(prior['as_of'])
    require(as_of <= _clock(prior['receipt_time']) <= observed and _sha(prior['bundle_sha256']))
    for key, ref in prior['observations'].items():
        require(key in index and ref['prior_ref'] == key and ref['original_question_closed'] is False
                and ('answer' in ref) == (ref['status'] == 'Scoped answer'))
        if 'answer' in ref:
            answer = ref['answer']
            require(answer['original_closed'] is False and _sha(answer['member_sha256'])
                    and all(_text(answer[k]) for k in ('event_id','question','keep_open','reference'))
                    and _clock(index[key]['public_ist']) <= _clock(answer['reviewed_ist']) <= as_of)
            index[key]['scoped_answer'] = dict(answer, bundle_sha256=prior['bundle_sha256'])


def register(doc, *, current=None, earlier=None, prior=None):
    """Validate one dated export or pinned partial input. No inferred IDs or closures."""
    try:
        run, meta = doc['run_metadata'], doc['handoff']
        observed = _clock(meta['observed'])
        queue = doc['triage_summary']['pending_items']
        require(observed == _clock(run['source_coverage']['observed_at']) <= _clock(run['cutoff_time_ist'])
                and observed.date().isoformat() == run['session_date']
                and digest(queue) == meta['queue_sha256'])
        ann = doc['incoming_evidence']['bse_announcements']
        status, old, gaps, positions, peak = ann['acquisition']['status'], {}, [], [], None
        detail = doc.get('partial_announcement_review')
        if current is None:
            require(earlier is prior is None and detail is None)
            if status == 'VERIFIED_ZERO':
                a = ann['acquisition']
                require(_clock(a['cutoff']) == observed and ann['rows'] == []
                        and all(type(src[k]) is int and src[k] == 0 for src, fields in (
                            (ann, ('total_raw', 'total_unique')),
                            (a, ('source_rows', 'public_by_cutoff', 'excluded_unknown_time', 'excluded_after_cutoff')))
                            for k in fields) and not any(q['source'] == 'BSE_ANNOUNCEMENTS' for q in queue))
                index = {}
                gaps.append('Verified empty BSE snapshot as of observation. No inference beyond this window.')
            elif status == 'VERIFIED_EXPORT':
                index = _verified(ann, queue, run, observed)
            else:
                require(status == 'UNAVAILABLE' and ann['rows'] == [] and ann['total_unique'] == 0)
                index = {}
                gaps.append('No verified BSE announcement inventory. The number of unseen items is unknown.')
        else:
            require(status == 'UNAVAILABLE' and ann['rows'] == [] and ann['total_unique'] == 0
                    and type(current['current_frozen_count']) is int
                    and (current['session'], current['mode'], current['run_id'], current['target'],
                         current['observed'], current['cutoff'], current['queue_sha256'], current['current_frozen_count'])
                    == (run['session_date'], run['mode'], run['run_id'], meta['target'],
                        meta['observed'], run['cutoff_time_ist'], meta['queue_sha256'], len(queue)))
            index, status = _partial(current), 'PARTIAL'
            if detail is not None:
                _match_detail(detail, current, index)
            peak, positions = current['peak'], list(current['positions_unobserved'])
            gaps.append(f'Partial BSE capture, {len(index)} observed against peak {peak}. Unobserved positions {positions}.')
            if earlier is not None:
                require(earlier['session'] == current['session'] and earlier['run_id'] != current['run_id']
                        and _clock(earlier['observed']) < observed)
                old = _partial(earlier)
            if prior is not None:
                _link(index, prior, observed)
        for key in old.keys() & index.keys():
            require(all(old[key][k] == index[key][k] for k in
                        ('code','issuer','public_ist','subject_sha256','file_name')))
            index[key]['earlier_evidence'] = old[key]['evidence']
        rows = [dict(v, state='pending', provenance='BOTH' if k in old else 'CURRENT_ONLY')
                for k,v in index.items()]
        extra = [dict(v, state='pending', provenance='EARLIER_ONLY') for k,v in old.items() if k not in index]
        expected = {r['news_id'] for r in (current if current is not None else ann)['rows']}
        assigned = {r['news_id'] for r in rows}
        require(expected == assigned and len(assigned) == len(rows))
        return dict(status=status, rows=rows, earlier_only=extra, gaps=gaps, peak=peak,
                    observed_count=len(expected), inventory_sha256=digest(sorted(expected)),
                    positions_unobserved=positions, unaccounted=len(expected - assigned), coverage_complete=False,
                    watermark_advance=False, forecast_credit=False, scoped_links=sum('scoped_answer' in r for r in rows))
    except (KeyError, IndexError, TypeError, AttributeError, OverflowError) as exc:
        raise ValueError('Invalid BSE observation binding') from exc
