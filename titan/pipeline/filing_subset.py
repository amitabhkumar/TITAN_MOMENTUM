"""Bounded, read-only support for a withheld research packet.

No approval, watermark, forecast or question closure. Existing answers are
evidence only for the very same notice, listing, body and question. The reader
can validate the attachment and event links using only the standard library.
"""
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from hashlib import sha256, md5
import re
from time import monotonic

from titan.pipeline.review_contract import IST, digest, parse, require

VERSION = 'TITAN_FILING_SUBSET_1'
BSE = 'BSE_ANNOUNCEMENTS'
RECEIPT = re.compile(r'research-(\d{8}T\d{12})-([0-9a-f]{64})\.json')
CORE = ('facts', 'mechanism', 'opposing', 'gaps', 'next_check', 'prior_response',
        'direction', 'materiality', 'surprise')
FLAGS = dict(research_only=True, forecast_credit=False, trade_clearance=False,
             decisions_issued=0, original_questions_closed=False)
# Collection order only. Do not change ranking and never request an exchange retry.
BODIES = 12
SECONDS = 35


def _clock(t):
    stamp = datetime.fromisoformat(t)
    require(stamp.utcoffset() is not None)
    return stamp.astimezone(IST)


def _public(t):
    stamp = datetime.fromisoformat(t)
    return stamp.replace(tzinfo=IST) if stamp.utcoffset() is None else stamp.astimezone(IST)


def _hash(s):
    return isinstance(s, str) and bool(re.fullmatch(r'[0-9a-f]{64}', s))


def _folder(client):
    parent = client.root_folder_id
    for part in ('filing_evidence', 'bse_v1'):
        parent, = [x['id'] for x in client.list_folders(parent) if x['name'] == part]
    return parent


def _inventory(client, observed, stop):
    """Bound the search to the last three days of local evidence. No creation."""
    folder = _folder(client)
    require(re.fullmatch('[A-Za-z0-9_-]+', folder))
    service = getattr(client, 'service', None)
    if service is None:
        rows = client.list_files(folder)
    else:
        rows, token = [], None
        start = (observed - timedelta(days=3)).isoformat()
        for _ in range(10):
            require(monotonic() < stop)
            page = service.files().list(
                q=f"'{folder}' in parents and trashed=false and createdTime >= '{start}'",
                pageSize=1000, pageToken=token,
                fields='nextPageToken,incompleteSearch,files(id,name,createdTime,modifiedTime,'
                       'version,size,description,md5Checksum,sha256Checksum)').execute()
            require(page.get('incompleteSearch') is False)
            rows.extend(page['files'])
            token = page.get('nextPageToken')
            if not token:
                break
        require(not token)
    files = {}
    for r in rows:
        name = r['name']
        require(name not in files)
        files[name] = r
    return files


def _meta(files, name, observed):
    from titan.pipeline.filing_publication import check_file
    r = files[name]
    checksum = check_file(r, name)
    require(r['version'] == '1' and _clock(r['createdTime']) == _clock(r['modifiedTime']) <= observed
            and 0 < int(r['size']) <= 8 * 1024**2)
    return dict(id=r['id'], sha256=checksum, created=r['createdTime'], name=name)


def _read(client, files, name, observed):
    meta = _meta(files, name, observed)
    data = client.download_bytes(meta['id'])
    require(len(data) == int(files[name]['size']) and sha256(data).hexdigest() == meta['sha256']
            and md5(data, usedforsecurity=False).hexdigest() == files[name]['md5Checksum'])
    return data, meta


def _seeds(client, files, observed, stop):
    from titan.pipeline.consolidation import VERSION as WORKER
    # Never select a different worker on checksum, timing or receipt failure.
    names = [n for n in files if RECEIPT.fullmatch(n) and n[9:17] == observed.strftime('%Y%m%d')
             and _clock(files[n]['createdTime']) <= observed]
    require(len(names) <= 3)
    seeds, refs = [], {}
    for name in sorted(names):
        require(monotonic() < stop)
        raw, ref = _read(client, files, name, observed)
        s = parse(raw)
        stamp = _clock(s['prepared'])
        require(name == 'research-' + stamp.strftime('%Y%m%dT%H%M%S%f') + '-' + ref['sha256'] + '.json'
                and stamp <= _clock(ref['created']) and s['version'] == WORKER
                and s['original_preserved'] is True and s['decisions_issued'] == 0
                and s['status'] == 'PRELIMINARY' and s['trade_clearance'] is s['forecast_credit'] is False
                and _hash(s['source_digest_sha256']) and s['parent'] and s['parent'] not in refs)
        ledger = {r['decision_id']:r for r in s['rows']}
        require(len(ledger) == len(s['rows']) and Counter(r['status'] for r in s['rows']) == s['counts'])
        for row in s['filings']:
            if row['status'] == 'Pending':
                continue
            item = ledger[row['decision_id']]
            require(item['status'] == row['status'] and item['event_id'] == row['event_id']
                    and item['source_id'].lower() == row['notice'] and item['group'] == 'Filing'
                    and row['trade_clearance'] is row['forecast_credit'] is False
                    and _public(row['public_time']) <= stamp)
        # Earlier references without archive readback stay with their original
        # source. They cannot supply another run's current assessment.
        s = dict(s, filings=[r for r in s['filings'] if r.get('review_source') == 'Archive readback'])
        refs[s['parent']] = dict(ref, prepared=s['prepared'], source_digest=s['source_digest_sha256'])
        seeds.append(s)
    return seeds, refs


def _local(q, ann, files, observed):
    from titan.ingest.filing_archive import request_key
    from titan.ingest.held_filings import held
    from titan.pipeline.consolidation import identity
    a = ann[q['source_record_id']]
    require(identity(q, ann) and a['isin'] and a['attachment'])
    key = request_key(dict(news=a['news_id'].lower(),code=a['scrip_code'],attachment=a['attachment']))
    require(not held(files, key) and key+'.source.zip' not in files and key+'.text.json' not in files)
    meta = _meta(files, key+'.zip', observed)
    require(_public(q['public_time']) <= _clock(meta['created']))
    return meta


def _assess(doc, active, client, files, observed, stop):
    from types import SimpleNamespace
    from titan.ingest.research_receipt import capture
    from titan.pipeline.consolidation import notice_map, join, identity
    ann = notice_map(doc)
    seeds, refs = _seeds(client, files, observed, stop)
    prior = {v['binding'] for s in seeds for v in s['filings'] if v['status'] != 'Pending'}
    sources, candidates, issues = {}, [], {}
    for q in active:
        k = q['source_record_id']
        try:
            sources[k] = _local(q, ann, files, observed)
            if identity(q, ann) not in prior:
                candidates.append(q)
        except (TypeError, KeyError, ValueError, AttributeError):
            issues[k] = 'No eligible matching archived attachment or identity'
    # Newest priority disclosures first. Never suppress unanswered work because a file is absent.
    candidates.sort(key=lambda q: (q['research_priority'] != 'Priority',
                    -_public(q['public_time']).timestamp(), q['source_record_id']))
    captured = SimpleNamespace(proofs={}, sources={})
    budget = 12 * 1024**2
    for i, q in enumerate(candidates):
        k = q['source_record_id']
        name = sources[k]['name']
        if i >= BODIES or monotonic() >= stop or int(files[name]['size']) > budget:
            issues[k] = 'Original outside bounded read window'
            continue
        budget -= int(files[name]['size'])
        raw, _ = _read(client, files, name, observed)
        try:
            from io import BytesIO
            from zipfile import ZIP_STORED, ZipFile
            with ZipFile(BytesIO(raw)) as archive:
                require(sorted(archive.namelist()) == ['original.pdf','page_text.json','receipt.json']
                        and all(i.compress_type == ZIP_STORED for i in archive.infolist()))
            capture(captured, name, raw)
            proof = captured.proofs[k]
            require(_public(q['public_time']) <= _clock(proof['row']['collected'])
                    <= _clock(proof['saved_for_review_at']) <= _clock(sources[k]['created']))
        except Exception:
            captured.proofs.pop(k, None)
            issues[k] = 'Unreadable or conflicting original'
    result = join(doc, [], observed.isoformat(), seeds=seeds, proofs=captured.proofs)
    completed, pending = [], defaultdict(list)
    for row in result['filings']:
        k = row['notice']
        parent = row.get('carried_from')
        ref = refs.get(parent)
        if k in issues or row['status'] == 'Pending':
            pending[issues.get(k, row.get('reason') or 'No verified conclusion')].append(row['decision_id'])
            continue
        require(row['status'] in ('Routine','Assessed'))
        if ref:
            require(_clock(sources[k]['created']) <= _clock(ref['prepared']))
        else:
            require(not parent and k in captured.proofs)
        completed.append(dict(result=row, announcement=ann[k], archive=sources[k], worker=ref))
    return dict(completed=completed, pending=dict(pending), body_reads_verified=len(captured.proofs),
                scope='ARCHIVE_SUBSET', **FLAGS)


def _carry_exported(packet, doc):
    """Keep frozen original references separate from newly checked archive results."""
    worker = doc.get('supplemental_research') or {}
    raw = [(i, row) for i, row in enumerate(worker.get('filings', []))
           if row['status'] in ('Routine', 'Assessed')]
    if not raw:
        return []
    from titan.pipeline.consolidation import link, notice_map
    slot = packet['slot']
    require(worker['parent'] == slot['run'] and slot['revision'] == digest(doc)
            and worker['trade_clearance'] is worker['forecast_credit'] is False
            and worker['decisions_issued'] == 0 and worker['version'] == 'TITAN_RESEARCH_JOIN_1'
            and worker['status']=='PRELIMINARY'
            and _clock(worker['prepared']) <= _clock(doc['generated_at_ist']) <= _clock(slot['cutoff']))
    ann = notice_map(doc)
    active = {q['decision_id']:q for q in packet['queue']['active'] if q['source'] == BSE}
    kept = []
    for index, row in raw:
        q = active[row['decision_id']]
        require(link(q, row, ann) == row and row['forecast_credit'] is row['trade_clearance'] is False
                and all(row[t] for t in CORE) and _public(row['public_time']) <= _clock(slot['observed']))
        kept.append(dict(decision_id=row['decision_id'], status_at_export=row['status'],
                         document_sha256=row['document_sha256'], row_sha256=digest(row),
                         source_revision=slot['revision'], supplemental_index=index,
                         credit=False))
    return kept


def _checked(packet, result):
    result.update(schema=VERSION, run=packet['slot']['run'],
                  counts=dict(Counter([r['result']['status'] for r in result['completed']] +
                                      ['Pending' for rows in result['pending'].values() for _ in rows])))
    result['content_sha256'] = digest(result)
    trial = dict(packet, filing_subset=result)
    validate(trial)
    packet['filing_subset'] = result


def enrich(packet, doc, client, *, clock, staging=None, started=None):
    """Only handle the independently verified current BSE export. Never mutate the frozen queue."""
    if packet['observations']['status'] != 'VERIFIED_EXPORT':
        return
    active = [q for q in packet['queue']['active'] or [] if q['source'] == BSE]
    if not active:
        return
    # Legacy synthetic packets and unbound rows remain intact and receive no
    # filing credit. Do not turn missing optional labels into a failed handoff.
    if not all(q.get('decision_id') and q.get('source_record_id') for q in active):
        packet['gaps'].append('Filing assessment skipped. Unbound current question identity.')
        return
    links = {}
    try:
        exported = _carry_exported(packet, doc)
    except (TypeError, ValueError, KeyError, IndexError, AttributeError):
        exported = []
        packet['gaps'].append('Original filing assessments not rebound. Check the pinned source.')
    try:
        observed = _clock(packet['slot']['observed'])
        seconds = min(SECONDS, (_clock(packet['slot']['cutoff']) - clock()).total_seconds() - 90)
        require(seconds > 0)
        stop = monotonic() + seconds
        if staging is not None and started is not None:
            try:
                from titan.pipeline.filing_links import observed_links
                links = observed_links(doc, staging, started, observed, min(stop, monotonic()+3))
            except Exception as exc:
                packet['gaps'].append('Same-page BSE filing links unavailable (' + type(exc).__name__ + ').')
        files = _inventory(client, observed, stop)
        result = _assess(doc, active, client, files, observed, stop)
        result['original_references'] = exported
        _checked(packet, _with_links(result, active, links))
    except Exception as exc:
        # A missing optional local archive cannot invalidate unrelated verified observations.
        gap = 'Filing body review unavailable (' + type(exc).__name__ + '). All original questions remain open.'
        packet['gaps'].append(gap)
        held = dict(scope='UNAVAILABLE', original_references=exported, completed=[], body_reads_verified=0,
                    pending={gap: [q['decision_id'] for q in active]}, **FLAGS)
        _checked(packet, _with_links(held, active, links))


def _with_links(result, active, links):
    pending = {k for ids in result['pending'].values() for k in ids}
    leads = [q for q in active if q.get('research_priority') == 'Priority' and q['decision_id'] in pending
             and q['source_record_id'] in links]
    leads.sort(key=lambda q:(-_public(q['public_time']).timestamp(), q['source_record_id']))
    result['links'] = [dict(links[q['source_record_id']], decision_id=q['decision_id']) for q in leads[:160]]
    return result


def validate(body):
    """Portable validation. A prior worker disposition remains research only."""
    if 'filing_subset' not in body:
        return
    sub = body['filing_subset']
    require(sub['schema'] == VERSION and sub['run'] == body['slot']['run']
            and all(sub[k] is v for k,v in FLAGS.items())
            and sub['content_sha256'] == digest({k:v for k,v in sub.items() if k != 'content_sha256'})
            and body['observations']['status'] == 'VERIFIED_EXPORT'
            and sub['scope'] in ('UNAVAILABLE', 'ARCHIVE_SUBSET')
            and (sub['scope'] == 'ARCHIVE_SUBSET' or sub['completed'] == []))
    active = [q for q in body['queue']['active'] or [] if q['source'] == BSE]
    questions = {q['decision_id']:q for q in active}
    reg = {r['news_id']:r for r in body['observations']['rows']}
    require(len(questions)==len(active))
    referenced = set()
    for original in sub['original_references']:
        key = original['decision_id']
        require(key in questions and key not in referenced and original['credit'] is False
                and original['source_revision'] == body['slot']['revision']
                and original['status_at_export'] in ('Routine', 'Assessed')
                and _hash(original['row_sha256']) and _hash(original['document_sha256'])
                and type(original['supplemental_index']) is int and original['supplemental_index'] >= 0)
        referenced.add(key)
    assigned = set()
    counts = Counter()
    observed = _clock(body['slot']['observed'])
    for item in sub['completed']:
        r, a, ref, worker = (item[k] for k in ('result','announcement','archive','worker'))
        q = questions[r['decision_id']]
        key = q['source_record_id']
        require(r['decision_id'] not in assigned and r['status'] in ('Routine','Assessed')
                and r['forecast_credit'] is r['trade_clearance'] is False and all(r[t] for t in CORE)
                and r['notice'] == a['news_id'] == key and r['scrip'] == a['scrip_code']
                and q['security']['isin'] == a['isin'] == r['isin'] and r['isin']
                and r['event_id']==q['event_id'] and r['pending_id']==q['pending_id']
                and r['public_time']==q['public_time']==a['news_dt']
                and a['attachment']==q['attachment'] and q['attachment']
                and digest(a)==reg[key]['evidence']['row_sha256']
                and r['binding']==digest([key,r['scrip'],r['isin'],q['attachment'],r['public_time'],
                    a['subject'],a['exchange_summary'],q['event_summary'],q['exact_unanswered_question']])
                and re.fullmatch(r'https://www\.bseindia\.com/xml-data/corpfiling/(AttachLive|AttachHis)/'
                                 + re.escape(q['attachment']),r['source_url'])
                and re.fullmatch(r'[A-Za-z0-9_-]{1,160}[.]pdf',q['attachment'],re.I)
                and _hash(r['document_sha256']) and ref['id'] and _hash(ref['sha256'])
                and ref['name']==digest([key,r['scrip'],q['attachment']])+'.zip'
                and _public(q['public_time'])<=_clock(ref['created'])<=observed)
        if worker is not None:
            require(r['carried_from'] and _clock(worker['prepared']).date() == observed.date()
                    and _clock(ref['created'])<=_clock(worker['prepared'])
                    <=_clock(worker['created'])<=observed and _hash(worker['source_digest'])
                    and _hash(worker['sha256']) and worker['id']
                    and worker['name']=='research-'+_clock(worker['prepared']).strftime('%Y%m%dT%H%M%S%f')
                    +'-'+worker['sha256']+'.json')
        else:
            require(not r.get('carried_from'))
        assigned.add(r['decision_id'])
        counts[r['status']] += 1
    for reason, ids in sub['pending'].items():
        require(reason and isinstance(ids,list) and ids)
        for k in ids:
            require(k in questions and k not in assigned)
            assigned.add(k)
            counts['Pending'] += 1
    require(assigned==set(questions) and dict(counts)==sub['counts'])
    linked = set()
    unresolved = {k for ids in sub['pending'].values() for k in ids}
    require(len(sub['links']) <= 160 and type(sub['body_reads_verified']) is int
            and 0 <= sub['body_reads_verified'] <= BODIES)
    for entry in sub['links']:
        decision = entry['decision_id']
        q = questions[decision]
        key, file = q['source_record_id'], q['attachment']
        require(decision in unresolved and decision not in linked and q['research_priority']=='Priority'
                and entry['news_id']==key and file == entry['file'] == reg[key]['file_name']
                and entry['body_verified'] is False
                and re.fullmatch(r'[A-Za-z0-9_-]{1,160}[.]pdf', file, re.I)
                and re.fullmatch(r'https://www[.]bseindia[.]com/xml-data/corpfiling/(AttachLive|AttachHis)/'
                                 + re.escape(file),entry['url'])
                and all(_hash(entry[v+'_sha256']) for v in ('page','dom','manifest','summary'))
                and _public(q['public_time']).date() == observed.date()
                and _public(q['public_time']) <= _clock(entry['received']) <= observed)
        linked.add(decision)
