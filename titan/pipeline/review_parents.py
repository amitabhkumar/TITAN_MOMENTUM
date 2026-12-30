"""Optional same-session evidence for a partially observed evening inventory.

TITAN_P0_PARENT_INDEX points at a single read-only file. A trusted orchestrator
supplies TITAN_P0_PARENT_INDEX_SHA256 separately for this run. The file has
schema TITAN_P0_PARENTS_1, current as returned by binding(), earlier and
optionally prior. Each source contains exactly id and sha256. Neither a folder
listing nor a hash inside the file establishes trust.
"""
from datetime import datetime
from hashlib import sha256
import os
from pathlib import Path
import re

from titan.pipeline.observation_register import register
from titan.pipeline.review_contract import IST, parse, require


def binding(current, revision):
    fields = ('session', 'mode', 'run_id', 'target', 'observed', 'cutoff',
              'queue_sha256', 'manifest_sha256')
    return dict({k: current[k] for k in fields}, revision=revision)


def _sources(sync, current, revision, env):
    path, pin = env.get('TITAN_P0_PARENT_INDEX'), env.get('TITAN_P0_PARENT_INDEX_SHA256')
    direct = getattr(sync, 'private_review_parents', None)
    if path is None and pin is None:
        # Trusted callers may pass already pinned source IDs and hashes in memory.
        return direct, None
    require(direct is None and path and pin and re.fullmatch('[a-f0-9]{64}', pin))
    index = Path(path)
    require(index.is_absolute() and index.is_file() and not index.is_symlink())
    with index.open('rb') as handle:
        data = handle.read(16385)
    require(len(data) <= 16384 and sha256(data).hexdigest() == pin)
    source = parse(data)
    require(source['schema'] == 'TITAN_P0_PARENTS_1'
            and source['current'] == binding(current, revision)
            and set(source) - {'prior'} == {'schema', 'current', 'earlier'})
    refs = {}
    for k in ('earlier', 'prior'):
        if k in source:
            ref = source[k]
            require(set(ref) == {'id', 'sha256'} and re.fullmatch('[a-zA-Z0-9_-]{1,200}', ref['id']))
            refs[k] = ref['id'], ref['sha256']
    return refs, pin


def resolve(sync, doc, current, revision, *, env=None):
    """Keep unverified parents out of the packet. Preserve independent current evidence.

    The caller must still prepare and validate the current packet. Never use
    an invalid scope as permission to select an alternative source.
    """
    def fetch(ref):
        ident, expected = ref
        require(ident and re.fullmatch('[a-f0-9]{64}', expected))
        raw = sync.client.download_bytes(ident)
        require(sha256(raw).hexdigest() == expected)
        return parse(raw)

    try:
        require(current['mode'] == 'EVENING_DISCOVERY')
        refs, pin = _sources(sync, current, revision, os.environ if env is None else env)
        if refs is None:
            control = getattr(sync, 'private_review_control', None)
            if not control:
                return None, None, dict(status='UNCONFIRMED')
            from titan.pipeline.review_delivery import earlier_capture
            earlier, evidence = earlier_capture(sync.client, control, current, revision,
                                                sync.private_review_withdrawals)
            register(doc, current=current, earlier=earlier)
        else:
            require(set(refs) - {'prior'} == {'earlier'}
                    and len({value[0] for value in refs.values()}) == len(refs))
            earlier = fetch(refs['earlier'])
            require(earlier['mode'] == 'POST_MARKET_REVIEW'
                    and earlier['target'] == earlier['session'] == current['session'])
            register(doc, current=current, earlier=earlier)
            evidence = dict(status='VERIFIED', index_sha256=pin, earlier_sha256=refs['earlier'][1])
    except Exception:
        # Earlier evidence can fail independently. Never retry or silently substitute.
        return None, None, dict(status='UNVERIFIED')
    try:
        if refs is None:
            from titan.pipeline.review_delivery import prior_answers
            prior, prior_hash = prior_answers(sync.client, control, current, sync.private_review_withdrawals)
            if prior is None:
                return earlier, None, evidence
            evidence['source_hashes'].append(prior['bundle_sha256'])
        elif 'prior' in refs:
            prior = fetch(refs['prior'])
            prior_hash = refs['prior'][1]
        else:
            return earlier, None, evidence
        for key in ('receipt_time', 'as_of'):
            when = datetime.fromisoformat(prior[key])
            require(when.utcoffset() == IST.utcoffset(None) and when.date().isoformat() == current['session'])
        register(doc, current=current, earlier=earlier, prior=prior)
        evidence['prior_sha256'] = prior_hash
    except Exception:
        return earlier, None, dict(evidence, status='PRIOR_UNVERIFIED')
    return earlier, prior, evidence
