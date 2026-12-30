"""Read-only verification of a post-market observed-row worker's empty plan.

The independently authenticated selection can contain a worker reference with
slot, started, binding and sha256. No directory scan or inference from an empty
queue. Missing proof does not establish that the worker failed to run.
"""
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import re

from titan.pipeline.review_contract import IST, digest, parse, require


def worker_status(folder, trust, body, as_of, blocked):
    """Verify the auxiliary receipt separately from the research packet."""
    missing = dict(status='MISSING_WORKER_RECEIPT')
    slot = body['slot']
    if slot['mode'] != 'POST_MARKET_REVIEW':
        return dict(status='NOT_APPLICABLE')
    if 'worker' not in trust:
        return missing

    try:
        ref = trust['worker']
        require(set(ref) == {'slot', 'started', 'sha256', 'binding'}
                and ref['slot'] == slot == trust['slot'])
        started = datetime.fromisoformat(ref['started'])
        observed = datetime.fromisoformat(slot['observed'])
        require(started.utcoffset() == IST.utcoffset(None)
                and started.date().isoformat() == slot['session'] and started <= observed)
        binding = ref['binding']
        require(set(binding) == {'scope', 'manifest', 'summary', 'items', 'held_links',
                                'held_sha256', 'quarantined', 'peak', 'missing_positions',
                                'coverage_complete', 'watermark_advance'})
        for h in (ref['sha256'], binding['manifest'], binding['summary'], binding['items'], binding['held_sha256']):
            require(re.fullmatch('[a-f0-9]{64}', h) and h not in blocked)
        file = Path(folder) / ('pm-result-' + started.strftime('%Y%m%d%H%M%S%f') + '.json')
        require(not file.is_symlink())
        raw = file.read_bytes()
        require(sha256(raw).hexdigest() == ref['sha256'])
        row = parse(raw)
        require(set(row) == {'day', 'started', 'digest', 'captured', 'skipped', 'eligible',
                             'publishable', 'forecast_credit', 'trade_clearance', 'assessment_complete',
                             'stored_candidates', 'upstream', 'recovery_only', 'binding',
                             'requests', 'saved', 'completed', 'zero_eligible_links'})
        completed = datetime.fromisoformat(row['completed'])
        require(row['day'] == slot['session'] and row['started'] == ref['started']
                and completed.utcoffset() == IST.utcoffset(None)
                and observed <= completed <= min(as_of, datetime.fromisoformat(slot['cutoff']))
                and digest(row['binding']) == digest(binding) and row['digest'] is None
                and row['upstream'] == 'PARTIAL_OR_BLOCKED'
                and row['recovery_only'] is row['zero_eligible_links'] is True
                and all(row[k] is False for k in ('publishable', 'trade_clearance',
                                                   'forecast_credit', 'assessment_complete'))
                and all(type(row[k]) is int and row[k] == 0
                        for k in ('eligible', 'stored_candidates', 'requests', 'saved')))
        skipped = row['skipped']
        require(isinstance(skipped, dict) and set(skipped) <= {'inline', 'previous_or_held', 'private_held',
                                                               'prior_day_scope', 'prior_url'})
        for n in (row['captured'], *skipped.values(), binding['held_links'], binding['quarantined'],
                  binding['peak'], binding['missing_positions']):
            require(type(n) is int and n >= 0)
        obs = body['observations']
        require(binding['scope'] == 'OBSERVED_ROWS_ONLY'
                and binding['coverage_complete'] is binding['watermark_advance'] is False
                and binding['quarantined'] == 0 and obs['status'] == 'PARTIAL'
                and binding['peak'] == obs['peak'] and binding['missing_positions'] == len(obs['positions_unobserved'])
                and sum(skipped.values()) == row['captured']
                and row['captured'] + binding['held_links'] == len(obs['rows']) > 0
                and all(item['evidence']['manifest_sha256'] == binding['manifest']
                        and item['evidence']['run_id'] == slot['run'] for item in obs['rows']))
        if body.get('snapshot'):
            require(body['snapshot']['summary_sha256'] == binding['summary'])
        require(file.read_bytes() == raw)
        return dict(status='VERIFIED_ZERO_WORK', scope=binding['scope'], eligible=0,
                    held_links=binding['held_links'], receipt_sha256=ref['sha256'], completed=row['completed'])
    except FileNotFoundError:
        return missing
    except (OSError, ValueError, KeyError, AttributeError, TypeError, OverflowError, RecursionError):
        return dict(status='UNVERIFIED')
