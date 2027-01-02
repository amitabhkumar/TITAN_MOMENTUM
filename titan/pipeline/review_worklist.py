"""Review only. Index the entire matched packet by source ID and exact question.

One answer never closes another question. Scope is the union of observed
records, not the exchange universe. Full inputs stay outside chat previews.
"""
from collections import Counter
from titan.pipeline.review_contract import digest, require


def worklist(body):
    """Call only after the enclosing receipt and body have been validated."""
    part = body['research_handoff']
    sub = body.get('filing_subset') or {}
    active = body['queue']['active'] or []
    answered = {r['decision_id']: r for r in part['technical'] if r['status'] == 'Assessed'}
    for item in sub.get('completed', []):
        row = item['result']
        require(row['decision_id'] not in answered)
        answered[row['decision_id']] = row
    linked = {r['decision_id']: r for r in sub.get('links', [])}
    pending = {key: reason for reason, ids in sub.get('pending', {}).items() for key in ids}
    notes = {r['decision_id']: r.get('reason') or r.get('issue')
             for r in part['technical'] + part['ownership'] if r['status'] == 'Pending'}
    prices = {r['decision_id']: r['price_only'] for r in part['technical']
              if r['status'] == 'Pending' and 'price_only' in r}
    followups = {r['decision_id']:r for r in part['technical'] + part['ownership'] if r.get('next_check')}
    followups.update({r['result']['decision_id']:r['result'] for r in sub.get('completed', [])
                      if r['result'].get('next_check')})
    current, earlier = {}, {}
    for i, row in enumerate(active):
        decision = row.get('decision_id')
        answer = answered.get(decision) or {}
        state = answer.get('status', 'Pending')
        tag = row.get('source')
        ident = row.get('source_record_id')
        key = (tag, ident) if tag and ident else ('LOCAL', body['slot']['run'], row['pending_id'])
        # Preserve the frozen question verbatim. A checked worker may refine only
        # its own forward step, never answer a sibling or an earlier wording.
        next_step = row['next_checkpoint']
        details = {}
        if decision in followups:
            worker = followups[decision]
            if tag == 'NSE_BULK_BLOCK_DEALS':
                require(worker['listing'] == row['security'] and worker['status'] == 'Pending')
            else:
                require(worker['event_id'] and worker['event_id'] == row['event_id'])
            if tag == 'BSE_ANNOUNCEMENTS':
                require(worker['notice'] == ident and worker['pending_id'] == row['pending_id']
                        and worker['isin'] == row['security']['isin'] and worker['status'] == state)
            next_step = worker['next_check']
            require(isinstance(next_step, str) and next_step.strip())
            details = dict(original_checkpoint=row['next_checkpoint'], checkpoint_origin='linked_worker',
                           remaining_evidence=worker.get('gaps') or [worker.get('reason') or next_step])
        current.setdefault(key, []).append(dict(
            pointer='/queue/active/' + str(i), decision_id=decision,
            question=row['exact_unanswered_question'], disposition=state,
            next_check=next_step, priority=row.get('research_priority'), **details,
            reason=answer.get('event_class') or answer.get('mechanism') or notes.get(decision)
                   or pending.get(decision) or row['why_it_matters'],
            attachment_lead=linked.get(decision),
            **({'price_only':prices[decision]} if decision in prices else {})))
    reg = body['observations']
    if reg['status'] == 'PARTIAL':
        for name, target in (('rows', current), ('earlier_only', earlier)):
            for i, row in enumerate(reg[name]):
                key = ('BSE_ANNOUNCEMENTS', row['news_id'])
                target.setdefault(key, []).append(dict(
                    pointer='/observations/' + name + '/' + str(i),
                    question=row['question'], reason=row['why'], disposition='Pending',
                    next_check=row['next_check'], priority='Unverified'))
    for j, parent in enumerate(part['parents']):
        for i, row in enumerate(parent['rows']):
            tag, ident = row.get('source'), row.get('source_record_id')
            key = (tag, ident) if tag and ident else ('LOCAL', parent['run'], row['pending_id'])
            earlier.setdefault(key, []).append(dict(
                pointer=f'/research_handoff/parents/{j}/rows/{i}', decision_id=row.get('decision_id'),
                question=row['exact_unanswered_question'], reason=row['why_it_matters'],
                disposition='Pending', next_check=row['next_checkpoint'], priority=row.get('research_priority')))
    rows = []
    for key in sorted(current.keys() | earlier.keys()):
        now = current.get(key, [])
        old = earlier.get(key, [])
        # Multiple active records for the same source require individual review.
        state = now[0]['disposition'] if len(now) == 1 else 'Pending'
        rows.append(dict(source_key=list(key), current=now, earlier=old,
                         current_disposition=state if now else 'Retained',
                         open_versions=sorted({r['question'] for r in old + now})))
    counts = Counter(r['current_disposition'] for r in rows)
    require(len(rows) == counts['Assessed'] + counts['Routine'] + counts['Pending'] + counts['Retained']
            and len(rows) - counts['Retained'] == len(current))
    return dict(counts=dict(counts), total_sources=len(rows), current_sources=len(current),
                **({'price_only_pending':len(prices)} if prices else {}),
                total_question_versions=sum(len(r['open_versions']) for r in rows),
                earlier_only=len(earlier.keys() - current.keys()),
                unresolved_parents=part['missing_parents'], unknown_positions=reg['positions_unobserved'],
                original_questions_closed=False, forecast_credit=False, trade_clearance=False,
                assessed_scope='Worker evidence only. Independently check material facts and opposing evidence.',
                inventory_sha256=digest(rows), rows=rows)


def inventory(body):
    """Bounded first read with a digest of all current and inherited questions."""
    return {k:v for k,v in worklist(body).items() if k != 'rows'}
