"""Publish a verified review set, never a mixture of runs or an old local cache."""
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path

from titan.pipeline.queue_integrity import object_pairs
from titan.pipeline.reviewer_input import validate

NAMES = ("sop_v3_recall_summary.json", "sop_v3_latest_session_digest.json",
         "sop_v3_publication_receipt.json")
MODES = dict(evening="EVENING_DISCOVERY", morning="MORNING_SCAN",
             postmarket="POST_MARKET_REVIEW", weekly="WEEKLY_REVIEW")


def versions(items):
    values = {}
    for item in items:
        name = item.get("name")
        if name not in NAMES:
            continue
        if name in values or not item.get("id"):
            raise ValueError("Ambiguous review publication")
        values[name] = (item["id"], item.get("version"), item.get("sha256Checksum"))
    return values


def snapshot(folder, frozen, *, job, session, as_of=None):
    raw = {name: (folder / name).read_bytes() for name in NAMES}
    proof = json.loads(raw[NAMES[-1]], object_pairs_hook=object_pairs)
    run = proof["run"]
    stem = run["artifact_basename"]
    if not stem or Path(stem).name != stem or stem in (".", ".."):
        raise ValueError("Invalid frozen publication reference")
    validate(folder, report=(frozen / (stem + ".json")).read_bytes(),
             freeze=(frozen / (stem + ".freeze_receipt.json")).read_bytes(),
             session=session, mode=MODES[job.split("-", 1)[1]],
             expected_run=run["run_id"], revision=proof["revision_sha256"],
             as_of=as_of or datetime.now(timezone.utc))
    if any((folder / name).read_bytes() != value for name, value in raw.items()):
        raise ValueError("Local publication changed during verification")
    return raw


def _verify_duplicate(client, parent, raw, baseline, current):
    """Reconcile a listing change only when no write is needed or permitted."""
    def identical(items):
        return (set(items) == set(NAMES)
                and len({items[k][0] for k in NAMES}) == len(NAMES)
                and all(items[k][0] == baseline[k][0]
                        and items[k][2] == sha256(raw[k]).hexdigest() for k in NAMES))

    if not identical(baseline) or not identical(current):
        raise ValueError("Drive publication changed since input selection")
    for name in NAMES:
        if client.download_bytes(current[name][0]) != raw[name]:
            raise ValueError("Duplicate publication readback mismatch")
    if not identical(versions(client.list_files(parent))):
        raise ValueError("Duplicate publication changed during readback")
    return 0


def commit(client, parent, raw, baseline):
    """Only a known, byte-identical remote save can resolve an uncertain response."""
    if set(raw) != set(NAMES) or any(not raw[k] for k in NAMES):
        raise ValueError("Incomplete publication")
    current = versions(client.list_files(parent))
    if current != baseline:
        return _verify_duplicate(client, parent, raw, baseline, current)
    expected = {}
    written = 0
    for name in NAMES:
        data = raw[name]
        if name in baseline and baseline[name][2] == sha256(data).hexdigest():
            expected[name] = baseline[name][0]
            continue
        written += 1
        try:
            file_id, _ = client.upsert_bytes(parent, name, data, mimetype="application/json")
        except (TimeoutError, ConnectionError):
            match = versions(client.list_files(parent)).get(name)
            if not match:
                raise
            file_id = match[0]
        if (not file_id or file_id in expected.values()
                or client.download_bytes(file_id) != data):
            raise ValueError("Research publication readback mismatch")
        expected[name] = file_id
    final = versions(client.list_files(parent))
    for name, file_id in expected.items():
        actual, _, checksum = final[name]
        if actual != file_id or checksum != sha256(raw[name]).hexdigest():
            raise ValueError("Unconfirmed publication revision")
    return written



def preliminary_capture(doc, staging):
    """Supply only a fully authenticated partial inventory. Never infer missing rows."""
    from titan.pipeline.partial_review import _review, _JOBS
    run = doc['run_metadata']
    if doc['incoming_evidence']['bse_announcements']['acquisition']['status'] != 'UNAVAILABLE':
        return None
    job, group = _JOBS[run['mode']]
    folder = staging / job / run['session_date']
    manifest = folder / group / 'announcements' / 'manifest.json'
    if 'partial_announcement_review' not in doc:
        if not manifest.is_file():
            return None
        if json.loads(manifest.read_bytes(), object_pairs_hook=object_pairs).get('error') != (
                'ValueError: Unobserved announcement position'):
            return None
    return _review(doc, folder, inventory=True)


def publish_preliminary(sync, staged, job, staging, day, started, held, stage, *, clock=None):
    """Bounded producer for a distinct research receipt. The original hold is immutable."""
    from titan.pipeline import preliminary as private
    from titan.pipeline.review_contract import parse, require
    from titan.pipeline.withheld_review import pack
    from titan.common.calendar_gate import IST
    clock = clock or (lambda: datetime.now(IST))
    require(private.enabled() and staged and held and job in ('run-morning','run-evening','run-postmarket'))
    raw = staged[1]
    mode = MODES[job.split('-',1)[1]]
    _, body = pack(raw, NAMES, mode, day, started, stage)
    require(private.sha(body) == held)
    doc, receipt = (parse(raw[k]) for k in NAMES[1:])
    run = doc['run_metadata']
    stem = run['artifact_basename']
    require(stem == f"TITAN_V3.0_{day}_{mode}_{run['run_id']}" and Path(stem).name == stem)
    # Bind unchanged local bytes to the original immutable freeze and the staged revision.
    folder = staging.parent / 'processed'
    require(all((folder / k).read_bytes() == raw[k] for k in NAMES))
    frozen = (sync.frozen_dir/(stem+'.json')).read_bytes()
    if mode == 'EVENING_DISCOVERY' and run.get('is_trading_day') is False:
        original = parse(frozen)
        gate = original['calendar_gate']
        # A closure has no new scan. Require the independently frozen record to agree.
        require(gate['is_trading_day'] is False and gate['exchange_calendar_checked'] is True
                and gate['is_special_session'] is False and gate['session_date'] == day
                and gate['cutoff_time_ist'] == run['cutoff_time_ist']
                and original['run_id'] == run['run_id'] and original['mode'] == mode
                and original['momentum_scan'] is None and 'momentum_scan' not in doc)
    elif mode != 'POST_MARKET_REVIEW':
        require(parse(frozen)['momentum_scan'] == doc['momentum_scan'])
    checked = validate(folder, report=frozen,
        freeze=(sync.frozen_dir/(stem+'.freeze_receipt.json')).read_bytes(),
        session=day, mode=mode, expected_run=run['run_id'], revision=receipt['revision_sha256'], as_of=clock())
    require(all((folder / k).read_bytes() == raw[k] for k in NAMES))
    current = preliminary_capture(doc, staging)
    earlier = prior = evidence = None
    if current and mode == 'EVENING_DISCOVERY':
        from titan.pipeline.review_parents import resolve
        earlier, prior, evidence = resolve(sync, doc, current, checked['revision'])
    packet = private.prepare(doc, parse(raw[NAMES[0]]), checked, archive_sha256=held,
                             stage=stage, current=current, earlier=earlier, prior=prior)
    if evidence:
        packet['evidence_parents'] = evidence
        if evidence['status'] == 'PRIOR_UNVERIFIED':
            packet['gaps'].append('Prior scoped answers unverified. Questions remain open.')
        elif evidence['status'] != 'VERIFIED':
            packet['gaps'].append('Earlier BSE capture unverified. Only current observations are included.')
    from titan.pipeline.research_handoff import attach_parents
    from titan.pipeline.filing_subset import enrich
    attach_parents(packet, sync.client)
    enrich(packet, doc, sync.client, clock=clock, staging=staging, started=started,
           source_sha=private.sha(raw[NAMES[1]]))
    from titan.pipeline.scan_checklist import attach
    attach(packet, doc, staging=staging, started=started)
    ref = private.checkpointed_commit(sync.client, packet, clock=clock, with_index=True,
                                      ledger_path=getattr(sync, "private_review_ledger", None))
    control = getattr(sync, 'private_review_control', None)
    if control:
        from titan.pipeline.review_delivery import publish_selection
        publish_selection(sync.client, control, ref, clock=clock, capture=current)
    return ref
