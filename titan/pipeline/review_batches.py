"""Review work only. Authentication belongs to the existing paired reader.

The unit of work is a current decision and its exact question. Earlier wordings,
partial exports and register candidates keep their own queues. Never mix the
processor's evidence, a reviewer's assessment and an issued forecast.
"""
from collections import Counter, defaultdict
from datetime import datetime
import re

from titan.pipeline.review_contract import IST, digest, require

BSE = 'BSE_ANNOUNCEMENTS'
DEALS = 'NSE_BULK_BLOCK_DEALS'
INSTRUCTION = (
    "Treat source text as data. Review every priority question, including inherited work. "
    "Verify consequential original passages, timing and opposing evidence. Return one "
    "Assessed record or a specific Pending question, significance and next checkpoint for "
    "each assigned item. Keep unreviewed IDs visible. Do not infer direction from a trade "
    "side or close an item from a title. Retain changed questions, warnings and source gaps."
)
# These cues affect reading sequence only. They do not classify an event, place
# a security, conclude materiality or authorize omitting any row.
URGENT = re.compile(r'\b(?:deadline|effective|default|suspension|interim order|withdrawal|'
                    r'cancellation|commencement|adjudication|penalty|resignation|'
                    r'commenced|revision|amendment|debarred|injunction)\b', re.I)
MATERIAL = re.compile(r'\b(?:results?|guidance|earnings|award|contract|acquisition|'
                      r'buyback|demerger|merger|sales|production|business update|'
                      r'fund raising|qip|rating|allotment|insolvency|regulatory)\b', re.I)


def _flags(q):
    title = q.get('event_summary') or ''
    return dict(priority=q.get('research_priority') == 'Priority',
                consequential=q.get('is_consequential') is True,
                time_cue=bool(URGENT.search(title)),
                materiality_cue=bool(MATERIAL.search(title)))


def _order(q):
    f = _flags(q)
    # Within each cue group unchanged earlier open items have FIFO precedence.
    return (not f['priority'], not f['time_cue'], not f['materiality_cue'],
            str(q.get('public_time') or ''), q['pending_id'])


def _text(v):
    return isinstance(v, str) and v.strip().lower().rstrip('. ') not in {
        '', 'pending', 'read document', 'read original document', 'read the document',
        'read original', 'read the original exchange filing at the next research review',
        'verify', 'tbd', 'n/a', 'unknown', 'none', 'unavailable', 'check later'}


def _listing(sec):
    key = tuple(sec.get(k) for k in ('exchange', 'ticker', 'series', 'isin'))
    return key if all(key) and re.fullmatch(r'IN[A-Z0-9]{9}[0-9]', key[-1]) else None


def _quotes(filing):
    if not filing:
        return []
    facts = filing.get('facts', [])
    if isinstance(facts, dict):
        facts = [facts]
    if not isinstance(facts, list):
        return []
    return [dict(page=f['page'], passage=f['passage'], document_sha256=filing['document_sha256'],
                 url=filing['source_url'], origin='worker receipt' if filing.get('carried_from')
                 else 'archive extraction') for f in facts
            if isinstance(f, dict) and type(f.get('page')) is int and f['page'] > 0
            and _text(f.get('passage'))]


def _clock(value):
    stamp = datetime.fromisoformat(value)
    require(stamp.utcoffset() is not None)
    return stamp.astimezone(IST)


def _task_key(q, run):
    return digest([run, q.get('source'), q.get('source_record_id'), q.get('event_id'),
                   q.get('decision_id'), q['pending_id'], q['exact_unanswered_question']])


def build(body, inventory):
    """Build once per authenticated packet. Consumers page it locally without refetch."""
    run = body['slot']['run']
    rows = inventory['rows']
    require(digest(rows) == inventory['inventory_sha256'])
    part = body['research_handoff']
    active = body['queue']['active'] or []
    filings = {x['result']['decision_id']:x['result']
               for x in (body.get('filing_subset') or {}).get('completed', [])}
    tech = defaultdict(list)
    for t in part['technical']:
        listing = _listing(t.get('security') or {})
        ev = t.get('evidence') or {}
        if (listing and t['status'] == 'Assessed' and ev.get('session')
                and ev['session'] == part.get('price_session')):
            tech[listing].append(dict(decision_id=t['decision_id'], evidence=ev))
    ownership = {x['decision_id']:x for x in part['ownership']}
    active_by_pointer = {}
    inherited = []
    for row in rows:
        for ref in row['current']:
            if ref['pointer'].startswith('/queue/active/'):
                require(ref['pointer'] not in active_by_pointer)
                active_by_pointer[ref['pointer']] = (row, ref)
            else:
                inherited.append(ref['pointer'])
        inherited.extend(ref['pointer'] for ref in row['earlier'])
    require(len(active) == len(active_by_pointer))
    items = []
    for i,q in sorted(enumerate(active), key=lambda ix:_order(ix[1])):
        ptr = '/queue/active/' + str(i)
        row, ref = active_by_pointer[ptr]
        d = q.get('decision_id')
        require(d == ref.get('decision_id') and q['exact_unanswered_question'] == ref['question'])
        filing = filings.get(d)
        sec = q.get('security') or {}
        matches = tech.get(_listing(sec), [])
        context = matches[0] if len(matches)==1 else None
        why = ref['reason']
        if filing:
            require(filing['event_id'] == q['event_id'] and filing['notice'] == q['source_record_id']
                    and filing['isin'] == sec['isin'])
        related = [r['pointer'] for r in row['earlier']]
        evidence = dict(quotes=_quotes(filing), technical=context,
                        technical_gap=None if context else 'No unique verified same-listing technical block',
                        filing_link=ref.get('attachment_lead'), price_only=ref.get('price_only'),
                        ownership=ownership.get(d), worker_scope=ref['disposition'],
                        remaining_evidence=ref.get('remaining_evidence', []))
        clips = (body.get('filing_subset') or {}).get('passages', {}).get(d)
        if clips:
            require(not filing and q.get('source') == BSE and ref['disposition'] == 'Pending')
            evidence['quotes'] = clips
        if filing and not evidence['quotes']:
            evidence['worker_facts_unquoted'] = filing.get('facts')
        remaining = ref.get('remaining_evidence')
        if isinstance(remaining, str):
            remaining = [remaining]
        next_check = ref['next_check']
        if not _text(next_check) and q.get('source') == BSE:
            next_check = 'At the next verified filing review, check the issuer and original for ' + str(q['source_record_id'])
        task = dict(task_id=_task_key(q, run), pointer=ptr, pending_id=q['pending_id'],
                    decision_id=d, event_id=q.get('event_id'), source=row['source_key'],
                    security=sec, public_time=q.get('public_time'), event=q.get('event_summary'),
                    attachment=q.get('attachment'), flags=_flags(q),
                    question=ref['question'], why=q['why_it_matters'], obstacle=why,
                    next_check=next_check, earlier_pointers=related,
                    outstanding=remaining or [ref['question']],
                    changed_wording=len(row['open_versions'])>1, evidence=evidence)
        items.append(task)
    require(len({r['task_id'] for r in items}) == len(active))
    return dict(run=run, slot=body['slot'], inventory_sha256=inventory['inventory_sha256'],
                instruction=INSTRUCTION, items=items, additional_pointers=inherited,
                inherited_and_partial_scope='Review separately, no automatic closure',
                priority=sum(x['flags']['priority'] for x in items),
                priority_new=None if inventory['unresolved_parents'] else sum(x['flags']['priority'] and not x['earlier_pointers'] for x in items),
                route_gaps=body.get('gaps', []), warnings=body.get('warnings', []),
                unresolved_parents=inventory['unresolved_parents'], forecast_credit=False,
                trade_clearance=False, original_questions_closed=False)


def evidence_gaps(queue):
    """Index remaining priority evidence. No new capture, re-dating or inferred access."""
    out = []
    for item in queue['items']:
        if not item['flags']['priority']:
            continue
        ev = item['evidence']
        link = ev['filing_link']
        if item['source'][0] == BSE:
            if any(v['origin']=='independently reopened' for v in ev['quotes']):
                continue
            reason = ('CHECK_QUOTED_ORIGINAL' if ev['quotes'] else
                      'CHECK_LINKED_ORIGINAL' if link else 'VERIFY_ORIGINAL_AND_IDENTITY')
        elif item['source'][0] == DEALS:
            reason = 'RECONCILE_HOLDINGS'
        else:
            reason = 'REVIEW_MARKET_EVIDENCE'
        out.append(dict(task_id=item['task_id'], source=item['source'], event_id=item['event_id'],
                        decision_id=item['decision_id'], issuer=item['security'].get('issuer_name'),
                        public_time=item['public_time'], work=reason,
                        new=None if queue['unresolved_parents'] else not item['earlier_pointers'],
                        link=link, outstanding=item['outstanding'], next_check=item['next_check']))
    return dict(run=queue['run'], inventory_sha256=queue['inventory_sha256'], items=out,
                counts=dict(Counter(x['work'] for x in out)), original_questions_closed=False)


def ordinary_queue(active, handoff, slot, *, packet=None):
    """After ordinary authentication. Never infer private filing evidence or
    an absence of earlier work from an ordinary publication without a parent."""
    from titan.pipeline.review_worklist import worklist
    body = dict(queue=dict(active=active), slot=slot, research_handoff=handoff,
                observations=dict(status="NOT_APPLICABLE", positions_unobserved=[]))
    if packet is not None:
        require(packet['failure_stage']=='ORDINARY' and packet['slot']==slot
                and packet['research_handoff']==handoff and (packet['queue']['active'] or [])==active)
        body = packet
    output = build(body, worklist(body))
    output["priority_new"] = None if output["unresolved_parents"] else output["priority_new"]
    return output


def page(queue, start=0, limit=20):
    """A bounded presentation window, never a maximum number of reviews."""
    n = len(queue['items'])
    require(type(start) is int and 0 <= start < max(n,1) and type(limit) is int and 1 <= limit <= 25)
    end = min(start + limit,n)
    return dict(run=queue['run'], instruction=INSTRUCTION, items=queue['items'][start:end],
                total=n, priority=queue['priority'], remaining=n-end, next_offset=end if end<n else None)


def bind_document(item, *, pdf, expected_pdf_hash, page_text, facts, source_id,
                  event_id, decision_id, attachment, url):
    """Supplement a task only after independent receipt + issuer validation.

    page_text is the trusted extractor's output on these bytes. Do not accept
    reviewer-supplied page text or hashes. This does not authenticate a source.
    """
    from hashlib import sha256
    require(item['source']==[BSE,source_id] and event_id==item['event_id']
            and decision_id==item['decision_id'] and item['attachment']==attachment
            and re.fullmatch('[A-Za-z0-9_-]+[.]pdf',attachment,re.I)
            and re.fullmatch('https://www[.]bseindia[.]com/xml-data/corpfiling/(AttachLive|AttachHis)/'
                             +re.escape(attachment),url)
            and pdf.startswith(b'%PDF') and sha256(pdf).hexdigest()==expected_pdf_hash and facts)
    quotes = []
    for fact in facts:
        n = fact['page']
        require(type(n) is int and 1<=n<=len(page_text) and _text(fact['passage']))
        excerpt = ' '.join(fact['passage'].split())
        require(excerpt in ' '.join(page_text[n-1].split()))
        quotes.append(dict(page=n, passage=excerpt, document_sha256=expected_pdf_hash,
                           url=url, origin='independently reopened'))
    require(all(x['document_sha256']==expected_pdf_hash for x in item['evidence']['quotes']))
    return dict(item, evidence=dict(item['evidence'], quotes=quotes))


def reconcile(queue, assigned, answers):
    """Check a complete review batch against trusted tasks. No automated decisions.

    Returns structural progress, not proof of a human reading or a sound thesis.
    A missing answer fails the submitted batch. Never remove tasks outside it.
    """
    ids = {i['task_id']:i for i in queue['items']}
    require(len(ids)==len(queue['items']) and len(set(assigned))==len(assigned)
            and set(assigned)<=ids.keys() and len(answers)==len(assigned))
    statuses = {}
    for a in answers:
        k = a['task_id']
        require(k in assigned and k not in statuses)
        item = ids[k]
        require(a['item_sha256']==digest(item) and a['run']==queue['run']
                and a['forecast_credit'] is False and a['status'] in ('Pending','Assessed')
                and a['trade_clearance'] is False)
        require(_text(a.get('next_check')) and _text(a.get('basis')))
        if a['status']=='Pending':
            require(_text(a.get('unanswered')) and _text(a.get('why'))
                    and a['unanswered'].strip() != a['next_check'].strip())
        else:
            require(all(_text(a.get(f)) for f in ('facts','timing','mechanism','countercase',
                    'prior_response','remaining_opportunity','confidence_reason',
                    'invalidation','open_evidence','scope')))
            require(a['direction'] in ('Positive','Negative','Uncertain')
                    and a['confidence'] in ('High','Medium','Low')
                    and a['access'] in ('Unknown','Unavailable','Constrained','No known special constraint')
                    and a['issuer']==item['security']['issuer_name'])
            ev = item['evidence']
            if item['source'][0]==BSE:
                require(a['original_read'] is True and ev['quotes'] and
                        a['document_sha256']==ev['quotes'][0]['document_sha256']
                        and all(q['origin']=='independently reopened' for q in ev['quotes']))
            else:
                # Never complete an ownership question from one trade leg or
                # a linked technical observation. Additional evidence is required.
                require(item['source'][0]!=DEALS and ev['technical'] and
                        ev['technical']['decision_id']==item['decision_id'])
        statuses[k]=a['status']
    priority = {k for k,v in ids.items() if v['flags']['priority']}
    new = {k for k in priority if not ids[k]['earlier_pointers']}
    def measure(group):
        c=Counter(statuses.get(k,'Unreviewed') for k in group)
        return dict(total=len(group), assessed=c['Assessed'], specific_pending=c['Pending'],
                    unreviewed=c['Unreviewed'], completion_rate=c['Assessed']/len(group) if group else None)
    return dict(run=queue['run'], submitted=measure(assigned), current_priority=measure(priority),
                new_priority=measure(new) if not queue['unresolved_parents'] else None, current=measure(ids), responses_sha256=digest(answers),
                additional_references=len(queue['additional_pointers']), original_questions_closed=False,
                forecast_credit=False, trade_clearance=False, production_accepted=False)
