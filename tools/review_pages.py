"""Optional bounded views of an authenticated private review. No decision or forecast.

Use the trusted reader, bindings, selected run and independent packet hash on each
invocation. Reject stale or substituted inputs before exposing even a single row.
"""
from argparse import ArgumentParser
from collections import defaultdict
from datetime import datetime
from pathlib import Path
import re
import sys
from titan.pipeline import review_batches as batches

from titan.pipeline.connector_pickup import REVISION_PROFILE, read_export
from titan.pipeline.preliminary import FLAGS, encode, producer_source_sha256, sha
from titan.pipeline.review_contract import IST, digest, parse, require
from titan.pipeline.review_worklist import worklist
from titan.pipeline.scheduled_reader import _TIMES, _pickup_claims


MAX_OUTPUT = 16384
CHECKLIST = ('datasets', 'filings', 'fresh_filings', 'priority_links', 'priority_references')
TOPICS = ('all', 'Assessed', 'Routine', 'Pending', 'Retained', 'priority',
          'changed', 'current_only', 'current_only_priority', 'lead')


def _group(rows):
    groups = {k: [] for k in TOPICS}
    for i, row in enumerate(rows):
        current, earlier = row['current'], row['earlier']
        priority = any(v.get('priority') == 'Priority' for v in current + earlier)
        groups['all'].append(i)
        groups[row['current_disposition']].append(i)
        if priority:
            groups['priority'].append(i)
        if len(row['open_versions']) > 1:
            groups['changed'].append(i)
        if any(v.get('attachment_lead') for v in current):
            groups['lead'].append(i)
        if current and not earlier:
            groups['current_only'].append(i)
            if priority:
                groups['current_only_priority'].append(i)
    return groups


def _pointers(body):
    """Only literal fields and numeric offsets generated from the checked body."""
    paths = defaultdict(list)
    for key in ('technical', 'ownership'):
        for i, item in enumerate(body['research_handoff'][key]):
            paths[item['decision_id']].append('/research_handoff/' + key + '/' + str(i))
    for i, item in enumerate((body.get('filing_subset') or {}).get('completed', [])):
        paths[item['result']['decision_id']].append('/filing_subset/completed/' + str(i))
    return paths


def _read(body, path):
    for field in path.split('/')[1:]:
        body = body[int(field)] if isinstance(body, list) else body[field]
    return body


def _item(body, row, i, pointers):
    item = dict(worklist_index=i, worklist_row_sha256=digest(row), pointer_only=True)
    links = [q['pointer'] for q in row['current'] + row['earlier']]
    answers = [ref for q in row['current'] for ref in pointers.get(q.get('decision_id'), ())]
    links.extend(answers)
    refs = dict(source_key=row['source_key'], current_disposition=row['current_disposition'],
                question_versions=len(row['open_versions']), packet_pointers=links)
    origin = _read(body, links[0])
    label = dict(security=origin.get('security'), published=origin.get('public_time'),
                 event=origin.get('event_summary'))
    if len(encode(label)) > 512:
        label.pop('event')
    if len(encode(label)) <= 512:
        item['label'] = label
    if len(encode(refs)) <= 2048:
        item.update(refs)
        # The worklist already holds the exact questions. Duplicate copies of
        # prior queues would displace the original assessment evidence.
        detail = dict(work=row, findings=[dict(pointer=k, value=_read(body, k)) for k in answers])
        if len(encode(detail)) <= 10240:
            item.update(detail, pointer_only=False)
    # An oversized source remains explicitly addressable by worklist index and
    # row hash. Never silently truncate a question, body passage or warning.
    return item


def _view(received, raw, *, run, packet_sha256, topic=None, offset=0, count=1):
    require(received['status'] == 'PRELIMINARY' and received['slot']['run'] == run
            and sha(raw) == received['packet_sha256'] == packet_sha256
            and received['producer_source_sha256'] == producer_source_sha256()
            and received['claims'] == _pickup_claims(preliminary=True)
            and all(received[k] is v for k, v in FLAGS.items()))
    body = parse(raw)
    require(body['slot'] == received['slot'])
    inventory = worklist(body)
    rows = inventory.pop('rows')
    require(inventory == received['research_inventory'] and digest(rows) == inventory['inventory_sha256'])
    groups = _group(rows)
    answer = dict(schema='TITAN_PRIVATE_VIEW_1', status='PRELIMINARY', view_only=True, **FLAGS,
                  claims=received['claims'], slot=body['slot'], packet_id=received['packet_id'],
                  packet_sha256=packet_sha256, inventory_sha256=inventory['inventory_sha256'],
                  no_work_claim_allowed=False, original_questions_closed=False,
                  instruction='Read original packet, gaps, warnings and route audit before decisions. Views never close questions.')
    if 'scan_checklist' in body:
        check = body['scan_checklist']
        require(received['scan_checklist'] == check)
        answer.update(checklist_counts=check['counts'], checklist_sha256=digest(check))
        if topic in CHECKLIST:
            return _checked_page(answer, check, topic, offset, count)
    if topic == 'assigned':
        queue = batches.build(body, dict(inventory,rows=rows))
        batch = batches.page(queue, offset, count)
        require(batch['items'])
        answer.update(topic=topic, offset=offset, instruction=batch['instruction'],
                      total=batch['total'], priority=batch['priority'], items=[],
                      warnings=received['warnings'], gap_count=len(received['gaps']),
                      parent_gaps=inventory['unresolved_parents'],
                      additional_references=len(queue['additional_pointers']))
        # One checked export, size-limited rendering only. A large item is
        # available by pointer and hash. Never mark it read automatically.
        for item in batch['items']:
            if len(encode(item)) > 11000:
                item=dict(task_id=item['task_id'], item_sha256=digest(item),
                          pointer=item['pointer'], pointer_only=True, review_required=True)
            end=offset+len(answer['items'])+1
            expanded=dict(answer, items=answer['items']+[item],
                          next_offset=end if end<batch['total'] else None)
            if len(encode(expanded))>=MAX_OUTPUT:
                break
            answer=expanded
        require(answer['items'])
        return answer
    if topic is None:
        answer.update(review_instruction=batches.INSTRUCTION,
                      assigned_current=len(body['queue']['active'] or []), inventory=inventory, route_status=received['route_status'],
                      gap_count=len(received['gaps']), warnings=received['warnings'],
                      topics_overlap=True, topics={k: len(v) for k, v in groups.items()})
    else:
        return _page(answer, body, groups, rows, topic, offset, count)
    require(len(encode(answer)) < MAX_OUTPUT)
    return answer


def _checked_page(answer, check, topic, offset, count):
    require(type(offset) is int and type(count) is int and 1 <= count <= 25)
    path = 'inputs/datasets' if topic == 'datasets' else 'filings'
    records = check['inputs']['datasets'] if topic == 'datasets' else check['filings']
    pairs = [(i, r) for i, r in enumerate(records)
             if topic in ('datasets', 'filings')
             or (topic=='priority_references' and r['priority'] and r.get('reference_url'))
             or (topic=='fresh_filings' and r['fresh'] and r['priority'])
             or (topic=='priority_links' and r['priority'] and r['link'])]
    require(0 <= offset < len(pairs))
    answer.update(topic=topic, offset=offset, total=len(pairs), items=[])
    for i, row in pairs[offset:offset+count]:
        part = dict(pointer='/scan_checklist/' + path + '/' + str(i),
                    row_sha256=digest(row), pointer_only=True)
        if len(encode(row)) <= 10240:
            part.update(record=row, pointer_only=False)
        end = offset + len(answer['items']) + 1
        expanded = dict(answer, items=answer['items'] + [part],
                        next_offset=end if end < len(pairs) else None)
        if len(encode(expanded)) >= MAX_OUTPUT:
            break
        answer = expanded
    require(answer['items'])
    return answer


def _page(answer, body, groups, rows, topic, offset, count):
    answer = dict(answer)
    require(topic in groups and type(offset) is int and type(count) is int and 1 <= count <= 25)
    matches = groups[topic]
    require(0 <= offset < len(matches))
    answer.update(topic=topic, offset=offset, total=len(matches), items=[], next_offset=offset)
    pointers = _pointers(body)
    for i in matches[offset:offset + count]:
        item = _item(body, rows[i], i, pointers)
        end = offset + len(answer['items']) + 1
        expanded = dict(answer, items=answer['items'] + [item],
                        next_offset=end if end < len(matches) else None)
        if len(encode(expanded)) >= MAX_OUTPUT:
            break
        answer = expanded
    require(answer['items'])
    require(len(encode(answer)) < MAX_OUTPUT)
    return answer


def _checked(args):
    bindings = args.bindings.read_bytes()
    require(sha(bindings) == args.bindings_sha256
            and parse(bindings)['metadata_profile'] == REVISION_PROFILE)
    # Never consume a cached summary or an unverified packet in isolation.
    received = read_export(args.folder, bindings=bindings, bindings_sha256=args.bindings_sha256,
                           mode=args.mode, target=args.target, as_of=datetime.now(IST))
    if received['status'] != 'PRELIMINARY':
        return dict(status=received['status'], claims=_pickup_claims(), **FLAGS)
    ident = received['packet_id']
    require(re.fullmatch(r'[A-Za-z0-9_-]{1,200}', ident))
    path = args.folder / 'objects' / ident
    require(path.is_file() and not path.is_symlink() and not path.parent.is_symlink())
    return _view(received, path.read_bytes(), run=args.run, packet_sha256=args.packet_sha256,
                 topic=args.topic, offset=args.offset, count=args.count)


def main():
    parser = ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--drive-index', action='store_true')
    mode.add_argument('--drive-page', action='store_true')
    parser.add_argument('folder', type=Path)
    parser.add_argument('bindings', type=Path)
    parser.add_argument('bindings_sha256')
    parser.add_argument('mode', choices=tuple(_TIMES))
    parser.add_argument('target')
    parser.add_argument('run')
    parser.add_argument('packet_sha256')
    parser.add_argument('topic', nargs='?', choices=TOPICS + CHECKLIST + ('assigned',))
    parser.add_argument('offset', nargs='?', type=int)
    parser.add_argument('count', nargs='?', type=int)
    args = parser.parse_args()
    try:
        require(all((v is not None) == args.drive_page for v in (args.topic, args.offset, args.count)))
        view = _checked(args)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, IndexError,
            RecursionError, OverflowError):
        view = dict(status='REJECTED', claims=_pickup_claims(), **FLAGS)
    sys.stdout.buffer.write(encode(view) + b'\n')
    return 0 if view['status'] == 'PRELIMINARY' else 1
