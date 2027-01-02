"""Read a verified research packet without installing the producer dependencies.

The scheduled task supplies the verified calendar target, current frozen revision
and independently pinned index hash. Never select evidence by file time.
"""
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import re

from titan.pipeline.preliminary import FLAGS, sha, producer_source_sha256
from titan.pipeline.review_contract import IST, parse, require
from titan.pipeline.worker_status import worker_status


def _pickup_claims(*, preliminary=False):
    # These are input-time states only. Downstream evidence must establish each
    # outcome independently. A research receipt cannot verify a decision or PDF.
    return dict(research_completeness='PRELIMINARY' if preliminary else 'UNASSESSED',
                original_forecast_record='Unverified', pdf_delivery='Pending')


def read_preliminary(fetch, *, reference, expected, as_of, withdrawn=()):
    """Read only the separately pinned current receipt. No search or fallback by date.

    expected comes from the independent slot and revision selection. reference comes
    from an authenticated receipt index. This method never selects the last good run.
    """
    from titan.pipeline.preliminary import FLAGS, VERSION, sha, validate_body
    from titan.pipeline.review_contract import parse
    missing = dict(status='MISSING_OR_UNCONFIRMED', evidence=None, claims=_pickup_claims(), **FLAGS)
    rejected = dict(missing, status='REJECTED')
    if not reference:
        return missing
    try:
        if reference.get('status') == 'WITHHELD' or reference.get('state') == 'WITHHELD':
            return dict(missing, original='WITHHELD')
        require(reference['status'] == 'PRELIMINARY' and reference['slot'] == expected
                and expected['revision'] not in withdrawn and reference['receipt_sha256'] not in withdrawn
                and as_of.utcoffset() is not None
                and as_of.astimezone(IST).date().isoformat() == expected['session'])
        receipt_bytes = fetch(reference['receipt_id'])
        require(sha(receipt_bytes) == reference['receipt_sha256'])
        proof = parse(receipt_bytes)
        require(proof['schema'] == VERSION and proof['status'] == 'PRELIMINARY'
                and proof['producer_source_sha256'] == producer_source_sha256()
                and proof['producer_source_sha256'] not in withdrawn
                and proof['slot'] == expected and all(proof[k] is v for k,v in FLAGS.items()))
        cutoff = datetime.fromisoformat(expected['cutoff'])
        checked = datetime.fromisoformat(proof['checked_at'])
        committed = datetime.fromisoformat(reference['committed_at'])
        require(datetime.fromisoformat(expected['observed']) <= checked <= committed <= min(cutoff,as_of))
        data = fetch(proof['data_id'])
        require(len(data) == proof['data_bytes'] and sha(data) == proof['data_sha256'])
        body = parse(data)
        validate_body(body, expected)
        from titan.pipeline.filing_subset import check_time
        check_time(body, checked)
        require(body['archive_sha256'] == proof['archive_sha256'])
        return dict(status='PRELIMINARY', evidence=body, claims=_pickup_claims(preliminary=True), **FLAGS)
    except FileNotFoundError:
        return missing
    except (ValueError, TypeError, KeyError, AttributeError, OverflowError, RecursionError):
        return rejected
    except Exception:
        # Unavailable storage cannot authorize reuse of an older publication.
        return missing


def read_private_slot(client, folder_id, *, reference, expected, as_of, withdrawn=()):
    """Select by an independent current run pin within the designated private folder."""
    from titan.pipeline.preliminary import FLAGS
    missing = dict(status='MISSING_OR_UNCONFIRMED', evidence=None, claims=_pickup_claims(), **FLAGS)
    rejected = dict(missing, status='REJECTED')
    if not reference:
        return missing
    try:
        require(reference['slot'] == expected)
        prefix = 'RESEARCH-{session}-{mode}-{run}'.format(**expected)

        def lookup(suffix):
            name = prefix + suffix
            row = client.find_file(folder_id, name, require_unique=True)
            if not row:
                raise FileNotFoundError
            require(row['name'] == name and row['id'] and row['sha256Checksum'] and row['version'])
            return row['id'], row['sha256Checksum'], row['version']

        first = lookup('.receipt.json')
        content = lookup('.json')
        require(first[0] != content[0])

        def fetch(ident):
            require(ident in (first[0],content[0]))
            value = client.download_bytes(ident)
            require(sha256(value).hexdigest() == (first if ident == first[0] else content)[1])
            return value

        # The producer pin must be independent of this Drive listing.
        require((reference['receipt_id'], reference['receipt_sha256']) == first[:2])
        result = read_preliminary(fetch, reference=reference, expected=expected, as_of=as_of, withdrawn=withdrawn)
        require(content == lookup('.json') and first == lookup('.receipt.json'))
        return result
    except FileNotFoundError:
        return missing
    except (ValueError, TypeError, KeyError, AttributeError):
        return rejected
    except Exception:
        return missing


def research_summary(result):
    """Give the reviewer a bounded first read. Keep full questions and numeric evidence in Python."""
    from titan.pipeline.preliminary import FLAGS
    if result['status'] != 'PRELIMINARY':
        return dict(status=result['status'], claims=_pickup_claims(), **FLAGS)
    body = result['evidence']
    from titan.pipeline.review_routes import audit_routes
    q, obs = body['queue'], body['observations']
    supplement = {k:body[k] for k in ('research_handoff','filing_subset','sector_evidence','scan_checklist') if k in body}
    if 'research_handoff' in body:
        from titan.pipeline.review_worklist import inventory
        supplement['research_inventory'] = inventory(body)
    return dict(status='PRELIMINARY', slot=body['slot'], claims=_pickup_claims(preliminary=True),
                signal_or_reference_session=body['price_session'],
                original=body['original'], gaps=body['gaps'], metrics=body['metrics'],
                route_audit=audit_routes(body['routes'], observed=body['slot']['observed'],
                                         supplements=body.get('route_supplements')),
                route_status={r['route_id']: r['status'] for r in body['routes']},
                recorded_active=q['recorded_active_count'], retained_morning=len(q['retained_only']),
                continuity=q['continuity'], no_work_claim_allowed=False, warnings=len(body['warnings']),
                bse_status=obs['status'], observed_ids=obs['observed_count'], earlier_only=len(obs['earlier_only']),
                missing_positions=obs['positions_unobserved'], reported_peak=obs['peak'],
                verified_signal_rows=len(body['signals']), provisional_snapshot=body['snapshot'] is not None,
                **supplement, **FLAGS)


def read_indexed_slot(client, index_folder, evidence_folder, *, index_sha256, expected, as_of, withdrawn=()):
    """Require the independent release pin, never trust the folder as its own authority."""
    from titan.pipeline.review_contract import parse
    from titan.pipeline.preliminary import FLAGS
    missing = dict(status='MISSING_OR_UNCONFIRMED', evidence=None, claims=_pickup_claims(), **FLAGS)
    if not index_sha256:
        return missing
    try:
        name = 'PIN-{session}-{mode}-{run}.json'.format(**expected)
        def select():
            return client.find_file(index_folder, name, require_unique=True)
        entry = select()
        if not entry:
            return missing
        raw = client.download_bytes(entry['id'])
        require(index_sha256 not in withdrawn and sha256(raw).hexdigest() == index_sha256
                and entry['name'] == name and entry['sha256Checksum'] == index_sha256)
        result = read_private_slot(client, evidence_folder, reference=parse(raw),
                                   expected=expected, as_of=as_of, withdrawn=withdrawn)
        require(entry == select())
        return result
    except (ValueError, KeyError, TypeError, AttributeError):
        return dict(missing, status='REJECTED')
    except Exception:
        return missing


_TIMES = {'MORNING_SCAN': '08:30', 'POST_MARKET_REVIEW': '16:30', 'EVENING_DISCOVERY': '22:00'}


def _ordinary(raw, slot):
    """Classify the normal publication for routing only. Never promote it here."""
    if raw is None:
        return 'ABSENT'
    proof = parse(raw)
    run = proof['run']
    day = datetime.strptime(run['session_date'], '%Y-%m-%d').date().isoformat()
    if day < slot['session']:
        return 'STALE_REJECTED'
    require(day == slot['session'])
    if run['mode'] != slot['mode']:
        return 'OTHER_MODE_REJECTED'
    require(run['run_id'] == slot['run'] and proof['revision_sha256'] == slot['revision']
            and proof['frozen_sha256'] == slot['parent'])
    return 'USE_STANDARD_VALIDATOR'


def read_snapshot(folder, *, control, control_sha256, mode, target, as_of, withdrawals=()):
    """Verify a local copy of the three current files, after exact-name Drive pickup.

    control bytes and their independently authenticated SHA-256 must come from the
    trusted selection channel. The caller checks source folders, unique Drive IDs,
    calendar, approved SOP and history. No implicit lookup or publication here.
    """
    stopped = dict(status='MISSING_OR_UNCONFIRMED', claims=_pickup_claims(),
                   worker=dict(status='NOT_CHECKED'), **FLAGS)
    try:
        if not control or not control_sha256:
            return stopped
        require(sha(control) == control_sha256 and as_of.utcoffset() is not None)
        trust = parse(control)
        slot = trust['slot']
        day = as_of.astimezone(IST).date().isoformat()
        require(trust['schema'] == 'TITAN_REVIEW_SELECTION_1' and mode in _TIMES
                and slot['session'] == day and slot['mode'] == mode and slot['target'] == target
                and datetime.strptime(target, '%Y-%m-%d').date().isoformat() == target
                and (target > day if mode == 'EVENING_DISCOVERY' else target == day)
                and slot['cutoff'] == day + 'T' + _TIMES[mode] + ':00+05:30'
                and datetime.fromisoformat(slot['observed']).astimezone(IST).date().isoformat() == day
                and datetime.fromisoformat(slot['observed']).utcoffset() == IST.utcoffset(None)
                and re.fullmatch(r'[A-Za-z0-9_-]{1,120}', slot['run'])
                and isinstance(trust['withdrawn'], list)
                and all(re.fullmatch(r'[a-f0-9]{64}', h) for h in (
                    slot['parent'], slot['revision'], trust['index_sha256'], *trust['withdrawn'])))
        blocked = set(trust['withdrawn']).union(withdrawals)
        require(not blocked.intersection((slot['parent'], slot['revision'], trust['index_sha256'])))
        root = Path(folder)

        def load(name):
            file = root / name
            require(not file.is_symlink())
            return file.read_bytes()

        def ordinary_bytes():
            try:
                return load('sop_v3_publication_receipt.json')
            except FileNotFoundError:
                return None

        normal = ordinary_bytes()
        stopped['ordinary_receipt'] = state = _ordinary(normal, slot)
        if state == 'USE_STANDARD_VALIDATOR':
            return dict(stopped, status='STANDARD_REVIEW_REQUIRED')
        stem = '{session}-{mode}-{run}'.format(**slot)
        index = load(f'PIN-{stem}.json')
        require(sha(index) == trust['index_sha256'])
        ref = parse(index)
        require(ref['slot'] == slot and ref['status'] == 'PRELIMINARY')
        receipt = load(f'RESEARCH-{stem}.receipt.json')
        require(sha(receipt) == ref['receipt_sha256'])
        proof = parse(receipt)
        require(proof['slot'] == slot and proof['data_id'] and ref['receipt_id']
                and proof['data_id'] != ref['receipt_id']
                and not blocked.intersection((proof['archive_sha256'], proof['data_sha256'], sha(receipt))))
        files = {ref['receipt_id']: receipt, proof['data_id']: load(f'RESEARCH-{stem}.json')}
        result = read_preliminary(files.__getitem__, reference=ref, expected=slot, as_of=as_of, withdrawn=blocked)
        if result['status'] != 'PRELIMINARY':
            return dict(stopped, status=result['status'])
        body = result['evidence']
        parents = body.get('evidence_parents', {})
        require(not blocked.intersection(parents.get('source_hashes', []))
                and not blocked.intersection(parents.get(k) for k in
                                             ('earlier_sha256', 'index_sha256', 'prior_sha256')))
        obs = body['observations']
        q = body['queue']
        require(all(r['status'] in ('Done', 'Partial', 'Unavailable') for r in body['routes']))
        require(not q['retained_only'] or q['active'] or q['active'] is None)
        require(q['active'] is not None or q['continuity'] == 'BLOCKED')
        require(all(m['reason'].strip() and (m['verified_count'] > 0 or m['availability'] == 'N/A')
                    for m in body['metrics'].values()))
        summary = research_summary(result)
        summary['worker'] = worker_status(root, trust, body, as_of, blocked)
        summary.update(ordinary_receipt=state, unaccounted_observed=obs['unaccounted'],
                       producer_source_sha256=proof['producer_source_sha256'],
                       coverage_complete=False, active_queue_present=q['active'] is not None,
                       provisional_values_usable_as_verified=False,
                       scoped_links=obs.get('scoped_links', 0), packet_sha256=proof['data_sha256'])
        if q['active'] is None:
            summary['recorded_active'] = None
        require(load(f'PIN-{stem}.json') == index and load(f'RESEARCH-{stem}.receipt.json') == receipt
                and sha(load(f'RESEARCH-{stem}.json')) == proof['data_sha256']
                and ordinary_bytes() == normal)
        return summary
    except FileNotFoundError:
        return stopped
    except (KeyError, ValueError, TypeError, AttributeError, OverflowError, RecursionError):
        return dict(stopped, status='REJECTED')
    except OSError:
        return stopped


def main():
    """Only the current IST clock may be used at the production command line."""
    from argparse import ArgumentParser
    import json
    parser = ArgumentParser(description=__doc__)
    parser.add_argument('folder', type=Path)
    parser.add_argument('control', type=Path)
    parser.add_argument('control_sha256')
    parser.add_argument('mode', choices=tuple(_TIMES))
    parser.add_argument('target')
    args = parser.parse_args()
    try:
        raw = args.control.read_bytes()
    except OSError:
        raw = None
    summary = read_snapshot(args.folder, control=raw, control_sha256=args.control_sha256,
                            mode=args.mode, target=args.target, as_of=datetime.now(IST))
    print(json.dumps(summary, ensure_ascii=False, allow_nan=False))
    return 0 if summary['status'] == 'PRELIMINARY' else 1


if __name__ == '__main__':
    raise SystemExit(main())
