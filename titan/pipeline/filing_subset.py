"""Bounded, read-only support for a withheld research packet.

No approval, watermark, forecast or question closure. Existing answers are
evidence only for the very same notice, listing, body and question. The reader
can validate the attachment and event links using only the standard library.
"""
from collections import Counter, defaultdict
from datetime import datetime
from zipfile import BadZipFile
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
BATCH_BYTES = 12 * 1024**2
SECONDS = 180  # maximum readback window when the task and release clocks allow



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
    """Include older holds and retained work. Never accept an incomplete listing."""
    folder = _folder(client)
    require(re.fullmatch('[A-Za-z0-9_-]+', folder))
    service = getattr(client, 'service', None)
    if service is None:
        rows = client.list_files(folder)
    else:
        rows, token = [], None
        seen = set()
        while True:
            require(monotonic() < stop and token not in seen)
            seen.add(token)
            page = service.files().list(
                q=f"'{folder}' in parents and trashed=false",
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
            and 0 < int(r['size']) <= (34 if name.endswith('.source.zip') else 8) * 1024**2)
    return dict(id=r['id'], sha256=checksum, created=r['createdTime'], name=name)


def _read(client, files, name, observed):
    meta = _meta(files, name, observed)
    data = client.download_bytes(meta['id'])
    require(len(data) == int(files[name]['size']) and sha256(data).hexdigest() == meta['sha256']
            and md5(data, usedforsecurity=False).hexdigest() == files[name]['md5Checksum'])
    return data, meta


def _seeds(client, files, observed, stop, *, worker_pin=None, original=None):
    from titan.pipeline.consolidation import VERSION as WORKER
    # Never select a different worker on checksum, timing or receipt failure.
    names = [n for n in files if RECEIPT.fullmatch(n) and n[9:17] == observed.strftime('%Y%m%d')
             and _clock(files[n]['createdTime']) <= observed]
    if worker_pin:
        require(worker_pin in names)
        names = [name for name in names if name==worker_pin or _clock(files[name]['createdTime'])<=original]
    require(len(names) <= 3)
    seeds, refs = [], {}
    # Prefer the bound same-run source. Still check conflicts across all eligible workers.
    for name in sorted(names, key=lambda n: (n != worker_pin,n)):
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


def _local(q, ann, files, snapshot):
    from titan.ingest.filing_archive import request_key
    from titan.ingest.held_filings import held
    from titan.pipeline.consolidation import identity
    a = ann[q['source_record_id']]
    require(identity(q, ann) and a['isin'] and a['attachment'])
    key = request_key(dict(news=a['news_id'].lower(),code=a['scrip_code'],attachment=a['attachment']))
    require(not held(files, key))
    plain, source, text = (key+s for s in ('.zip', '.source.zip', '.text.json'))
    if source in files or text in files:
        require(plain not in files)
        meta = _meta(files, source, snapshot)
        meta['text'] = _meta(files, text, snapshot)
        require(meta['id'] != meta['text']['id'] and _clock(meta['created']) <= _clock(meta['text']['created']))
    else:
        meta = _meta(files, plain, snapshot)
    require(_public(q['public_time']) <= _clock(meta['created']))
    return meta


def _body(client, files, meta, q, observed, snapshot):
    from types import SimpleNamespace
    from io import BytesIO
    from zipfile import ZIP_STORED, ZipFile
    from titan.ingest.research_receipt import capture
    holder = SimpleNamespace(proofs={}, sources={})
    raw, _ = _read(client, files, meta['name'], snapshot)
    with ZipFile(BytesIO(raw)) as archive:
        require(sorted(archive.namelist()) == ['original.pdf','page_text.json','receipt.json']
                and all(i.compress_type == ZIP_STORED for i in archive.infolist()))
    capture(holder, meta['name'], raw)
    if 'text' in meta:
        name = meta['text']['name']
        text, _ = _read(client, files, name, snapshot)
        require(_clock(meta['created']) <= _clock(parse(text)['extracted_at']) <= _clock(meta['text']['created']))
        capture(holder, name, text)
    proof = holder.proofs[q['source_record_id']]
    # The public observation is fixed. The subsequent original can only be
    # attributed to the separately dated evidence window, never backdated.
    require(_public(q['public_time']) <= _clock(proof['row']['collected']) <= observed
            and _clock(proof['row']['collected']) <= _clock(proof['saved_for_review_at'])
            <= _clock(meta['created']) <= snapshot)
    return proof


def _pending_passages(q, row, proof):
    """Show page-bounded leads even when no safe automatic conclusion exists."""
    from titan.pipeline.filing_review import inspect_pages
    pages = [' '.join(p.split()) for p in proof['page_text']]
    # A full re-read is still mandatory. Do not excerpt an unbound issuer.
    if not any(re.search(r'(?<!\d)'+re.escape(row['scrip'])+r'(?!\d)', text)
               or row['isin'] in text for text in pages):
        return []
    found = inspect_pages(pages)
    selected = []
    for key in ('risk','result','change','condition','finance','scope','authorisation',
                'holder','meeting','timing','application','exposure','settlement'):
        hit = found.get(key)
        if hit and hit not in selected:
            selected.append(hit)
    if not selected:
        selected.append(dict(page=1,passage=pages[0][:425]))
    return [dict(x, document_sha256=proof['sha256'], url=proof['row']['url'],
                 origin='archive excerpt pending independent review') for x in selected[:3]]


def _assess(doc, active, client, files, observed, stop, *, snapshot=None, source_sha=None, worker_pin=None):
    from titan.pipeline.consolidation import notice_map, join, identity, link, bind_proof
    snapshot = snapshot or observed
    ann = notice_map(doc)
    seeds, refs = _seeds(client, files, snapshot, stop,
                         **(dict(worker_pin=worker_pin, original=observed) if worker_pin else {}))
    if worker_pin:
        require(refs[doc['run_metadata']['run_id']]['name']==worker_pin)
    run = doc['run_metadata']['run_id']
    # A worker arriving after the source observation must cover this exact
    # frozen revision. A later unrelated worker cannot be substituted.
    for parent, ref in refs.items():
        if parent == run:
            require(_hash(source_sha) and ref['source_digest'] == source_sha)
        else:
            require(_clock(ref['created']) <= observed)
    prior = {v['binding'] for s in seeds for v in s['filings'] if v['status'] != 'Pending'}
    sources, candidates, issues = {}, [], {}
    for q in active:
        k = q['source_record_id']
        try:
            sources[k] = _local(q, ann, files, snapshot)
            if identity(q, ann) not in prior:
                candidates.append(q)
        except (TypeError, KeyError, ValueError, AttributeError):
            issues[k] = 'No eligible matching archived attachment or identity'
    candidates.sort(key=lambda q: (q['research_priority'] != 'Priority',
                    -_public(q['public_time']).timestamp(), q['source_record_id']))
    # Join worker conclusions once. Reopen each remaining source at most once.
    # Drop raw pages after extracting each result. A page is never a scan cap.
    result = join(doc, [], snapshot.isoformat(), seeds=seeds, proofs={})
    by_id = {row['decision_id']:row for row in result['filings']}
    attempts, verified, passages, deferred, batches = [], {}, {}, [], []
    read, used, halted, seen = 0, 0, False, set()
    for q in candidates:
        k, decision = q['source_record_id'], q['decision_id']
        ref = sources[k]
        size = int(files[ref['name']]['size'])
        if 'text' in ref:
            size += int(files[ref['text']['name']]['size'])
        if halted or monotonic() >= stop:
            issues[k] = ('Original deferred after archive access stopped' if halted
                         else 'Original outside bounded read window')
            deferred.append(decision)
            continue
        if k in seen:
            issues[k] = 'Duplicate disclosure needs separate review'
            continue
        seen.add(k)
        # Larger valid deferred files run alone. The per-file ceiling is
        # checked by _meta before any bytes are read.
        if not read or read >= BODIES or used + size > BATCH_BYTES:
            batches.append(dict(bodies=0, bytes=0))
            read = used = 0
        attempts.append(decision)
        read += 1
        used += size
        batches[-1].update(bodies=read, bytes=used)
        try:
            proof = _body(client, files, ref, q, observed, snapshot)
            row = link(q, bind_proof(doc, q, ann[k], proof), ann)
            if row['status'] == 'Pending':
                clips = _pending_passages(q, row, proof)
                if clips:
                    passages[decision] = clips
            verified[decision] = dict(archive=ref, announcement=ann[k], document_sha256=proof['sha256'],
                                      pages=proof['pages'], url=proof['row']['url'],
                                      collected=proof['row']['collected'], saved=proof['saved_for_review_at'])
            by_id[decision] = row
        except (KeyError, TypeError, AttributeError, ValueError, ArithmeticError, IndexError, BadZipFile):
            issues[k] = 'Unreadable or conflicting original'
        except Exception:
            # Transport failure or denial. No retry, no destruction of good results.
            issues[k] = 'Archive access stopped. Verify access and stored original.'
            halted = True
    completed, pending = [], defaultdict(list)
    for row in by_id.values():
        k = row['notice']
        parent = row.get('carried_from')
        ref = refs.get(parent)
        if k in issues or row['status'] == 'Pending':
            pending[issues.get(k, row.get('reason') or 'No verified conclusion')].append(row['decision_id'])
            continue
        require(row['status'] in ('Routine','Assessed'))
        if ref:
            archived = sources[k].get('text',sources[k])
            if _clock(archived['created']) > _clock(ref['prepared']):
                pending['Original postdates worker. Check exact receipt.'].append(row['decision_id'])
                continue
        else:
            require(not parent and row['decision_id'] in verified)
        completed.append(dict(result=row, announcement=ann[k], archive=sources[k], worker=ref))
    return dict(completed=completed, pending=dict(pending), body_reads_verified=len(verified),
                **(dict(bound_worker=refs[run]) if worker_pin else {}),
                verified_reads=verified, passages=passages, raw_source_sha256=source_sha,
                read_window=dict(snapshot=snapshot.isoformat(), attempted=attempts, batches=batches,
                                 deferred=deferred, stopped=halted),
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


def enrich(packet, doc, client, *, clock, staging=None, started=None, source_sha=None, worker_pin=None, catalogue=None):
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
        cutoff = _clock(packet['slot']['cutoff'])
        snapshot = _clock(clock().isoformat())
        require(observed <= snapshot <= cutoff)
        seconds = min(SECONDS, (cutoff - snapshot).total_seconds() - 90)
        mode = doc['run_metadata']['mode']
        if mode == 'POST_MARKET_REVIEW':
            seconds = min(seconds, 35)
        elif started is not None:
            from titan.ingest.filing_archive import filing_limit
            job = {'EVENING_DISCOVERY':'run-evening', 'MORNING_SCAN':'run-morning'}[mode]
            seconds = min(seconds, filing_limit(started, snapshot, job) - 35)
        stop = monotonic() + seconds
        if staging is not None and started is not None:
            try:
                from titan.pipeline.filing_links import observed_links
                links = observed_links(doc, staging, started, observed, monotonic()+5)
            except Exception as exc:
                packet['gaps'].append('Same-page BSE filing links unavailable (' + type(exc).__name__ + ').')
        require(seconds > 0)
        files = catalogue if catalogue is not None else _inventory(client, snapshot, stop)
        result = _assess(doc, active, client, files, observed, stop, snapshot=snapshot, source_sha=source_sha,
                         **(dict(worker_pin=worker_pin) if worker_pin else {}))
        result['read_window']['reviewed_at'] = _clock(clock().isoformat()).isoformat()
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
    leads = [q for q in active if q.get('research_priority') == 'Priority'
             and q['source_record_id'] in links]
    leads.sort(key=lambda q:(-_public(q['public_time']).timestamp(), q['source_record_id']))
    # The listing can move from AttachLive to AttachHis. Preserve both the
    # witnessed link and the exact original URL, without reopening a decision.
    result['links'], result['completed_links'] = [], []
    for q in leads:
        bucket = 'links' if q['decision_id'] in pending else 'completed_links'
        result[bucket].append(dict(links[q['source_record_id']], decision_id=q['decision_id']))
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
    snapshot = _validate_reads(sub, body, questions, observed)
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
                and _archive_time(ref, key, r['scrip'], q['attachment'], q['public_time']) <= snapshot)
        if worker is not None:
            require(r['carried_from'] and _clock(worker['prepared']).date() == observed.date()
                    and _clock(ref.get('text',ref)['created'])<=_clock(worker['prepared'])
                    <=_clock(worker['created'])<=snapshot and _hash(worker['source_digest'])
                    and ((r['carried_from'] == sub['run'] and worker['source_digest'] == sub.get('raw_source_sha256'))
                         or (r['carried_from'] != sub['run'] and _clock(worker['created']) <= observed))
                    and _hash(worker['sha256']) and worker['id']
                    and worker['name']=='research-'+_clock(worker['prepared']).strftime('%Y%m%dT%H%M%S%f')
                    +'-'+worker['sha256']+'.json')
        else:
            require(not r.get('carried_from'))
            if 'read_window' in sub:
                v = sub['verified_reads'][r['decision_id']]
                require(v['archive'] == ref and v['document_sha256'] == r['document_sha256']
                        and v['url'] == r['source_url'])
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
    require(len(sub['links']) <= len(unresolved) and type(sub['body_reads_verified']) is int
            and 0 <= sub['body_reads_verified'] <= len(questions))
    for i, entry in enumerate(sub['links'] + sub.get('completed_links', [])):
        decision = entry['decision_id']
        q = questions[decision]
        key, file = q['source_record_id'], q['attachment']
        require((decision in unresolved) == (i < len(sub['links']))
                and decision not in linked and q['research_priority']=='Priority'
                and entry['news_id']==key and file == entry['file'] == reg[key]['file_name']
                and entry['body_verified'] is False
                and re.fullmatch(r'[A-Za-z0-9_-]{1,160}[.]pdf', file, re.I)
                and re.fullmatch(r'https://www[.]bseindia[.]com/xml-data/corpfiling/(AttachLive|AttachHis)/'
                                 + re.escape(file),entry['url'])
                and all(_hash(entry[v+'_sha256']) for v in ('page','dom','manifest','summary'))
                and _public(q['public_time']).date() == observed.date()
                and _public(q['public_time']) <= _clock(entry['received']) <= observed)
        linked.add(decision)


def _archive_time(ref, key, code, name, public):
    stem = digest([key, code, name])
    require(_hash(ref['sha256']) and ref['id'] and _public(public) <= _clock(ref['created']))
    if 'text' in ref:
        t = ref['text']
        require(ref['name'] == stem+'.source.zip' and t['name'] == stem+'.text.json'
                and t['id'] and _hash(t['sha256']) and t['id'] != ref['id']
                and _clock(ref['created']) <= _clock(t['created']))
        return _clock(t['created'])
    require(ref['name'] == stem+'.zip')
    return _clock(ref['created'])


def _validate_reads(sub, body, questions, observed):
    if 'read_window' not in sub:
        require(not sub.get('passages') and not sub.get('verified_reads'))
        return observed
    w = sub['read_window']
    snapshot = _clock(w['snapshot'])
    require(sub['scope'] == 'ARCHIVE_SUBSET'
            and observed <= snapshot <= _clock(w['reviewed_at']) <= _clock(body['slot']['cutoff'])
            and snapshot.date() == observed.date() and type(w['stopped']) is bool)
    attempted, overflow = w['attempted'], w['deferred']
    pending = {i for ids in sub['pending'].values() for i in ids}
    verified = sub['verified_reads']
    require(set(attempted).issubset(questions) and set(overflow).issubset(pending)
            and len(set(attempted+overflow)) == len(attempted)+len(overflow)
            and len(verified) == sub['body_reads_verified'] and set(verified).issubset(attempted)
            and set(sub['passages']).issubset(pending & set(verified))
            and sum(b['bodies'] for b in w['batches']) == len(attempted))
    require(all(type(b['bodies']) is type(b['bytes']) is int and 0 < b['bodies'] <= BODIES
                and 0 < b['bytes'] <= (42*1024**2 if b['bodies'] == 1 else BATCH_BYTES)
                for b in w['batches']))
    reg = {r['news_id']:r for r in body['observations']['rows']}
    for k, v in verified.items():
        q = questions[k]
        a = v['announcement']
        key, file = q['source_record_id'], q['attachment']
        require(a['news_id'] == key and digest(a) == reg[key]['evidence']['row_sha256']
                and a['isin'] and a['isin'] == q['security']['isin']
                and a['news_dt'] == q['public_time'] and a['attachment'] == file
                and _archive_time(v['archive'], key, a['scrip_code'], file, q['public_time']) <= snapshot
                and _public(q['public_time']) <= _clock(v['collected']) <= observed
                and _clock(v['collected']) <= _clock(v['saved']) <= _clock(v['archive']['created'])
                and _hash(v['document_sha256']) and type(v['pages']) is int and v['pages'] > 0
                and re.fullmatch(r'[A-Za-z0-9_-]{1,160}[.]pdf', file, re.I)
                and re.fullmatch(r'https://www[.]bseindia[.]com/xml-data/corpfiling/(AttachLive|AttachHis)/'
                                 +re.escape(file), v['url']))
        for clip in sub['passages'].get(k, []):
            require(clip['url'] == v['url'] and clip['document_sha256'] == v['document_sha256']
                    and type(clip['page']) is int and 1 <= clip['page'] <= v['pages']
                    and clip['origin'] == 'archive excerpt pending independent review'
                    and isinstance(clip['passage'], str) and clip['passage'].strip())
    return snapshot


def check_time(body, checkpoint):
    sub = body.get('filing_subset') or {}
    if 'read_window' in sub:
        require(_clock(sub['read_window']['reviewed_at']) <= checkpoint)
