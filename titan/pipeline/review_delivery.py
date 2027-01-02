"""Private selection channel for an independently configured, read-only Drive client.

Only an authenticated, separately provisioned control folder selects a slot.
The packet cannot select itself. A restricted publisher may create selections.
The reader must receive folder IDs and the withdrawal file ID out of band.
No Drive credentials, network imports or implicit folder creation in the reader.
"""
from datetime import datetime
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from titan.pipeline.preliminary import FLAGS, encode, put_once, sha
from titan.pipeline.review_contract import IST, parse, require
from titan.pipeline.scheduled_reader import _TIMES, _pickup_claims, read_snapshot

SCHEMA = 'TITAN_REVIEW_SELECTION_1'
WITHDRAWALS = 'TITAN_REVIEW_WITHDRAWALS.json'
ORDINARY = 'sop_v3_publication_receipt.json'


def control_folder(env):
    value = env.get('TITAN_P0_CONTROL_FOLDER_ID', '')
    require(re.fullmatch(r'[A-Za-z0-9_-]{1,200}', value) and value != env.get('GDRIVE_ROOT_FOLDER_ID'))
    require(re.fullmatch(r'[A-Za-z0-9_-]{1,200}', env.get('TITAN_P0_WITHDRAWALS_ID', '')))
    return value


def _name(day, mode):
    require(mode in _TIMES and datetime.strptime(day, '%Y-%m-%d').date().isoformat() == day)
    return f'SELECT-{day}-{mode}.json'


def _stem(slot):
    require(re.fullmatch(r'[A-Za-z0-9_-]{1,120}', slot['run']))
    return '{session}-{mode}-{run}'.format(**slot)


def _lookup(client, folder, name):
    row = client.find_file(folder, name, require_unique=True)
    if row is None:
        return None
    if 'contentRevision' in row:
        require('version' not in row and row['contentRevision'])
        marker = ('content-revision', row['contentRevision'], row['size'])
    else:
        require(row['version'])
        marker = ('version', str(row['version']))
    require(row['name'] == name and row['id'] and re.fullmatch('[a-f0-9]{64}', row['sha256Checksum']))
    return (row['id'], row['sha256Checksum'], marker, row.get('modifiedTime'))


class _Snapshot:
    """Read exact files once, then detect removals, additions or version changes."""
    def __init__(self, client):
        self.client = client
        self.seen = {}

    def get(self, folder, name, *, optional=False, expected=None, metadata_only=False):
        entry = _lookup(self.client, folder, name)
        self.seen[folder, name] = entry
        if entry is None:
            if optional:
                return None, None
            raise FileNotFoundError(name)
        ident, checksum = entry[:2]
        if expected is not None:
            require(ident == expected)
        if metadata_only:
            return entry, None
        data = self.client.download_bytes(ident)
        require(sha(data) == checksum)
        return entry, data

    def confirm(self):
        for (folder, name), before in self.seen.items():
            require(before == _lookup(self.client, folder, name))


def _freeze(snapshot, folder, slot, *, download, parent=None):
    stem = 'TITAN_V3.0_{session}_{mode}_{run}'.format(**slot)
    record, raw = snapshot.get(folder, stem + '.json', metadata_only=not download)
    seal, encoded = snapshot.get(folder, stem + '.freeze_receipt.json')
    proof = parse(encoded)
    require(proof['artifact_basename'] == stem and proof['json_state'] == 'Verified'
            and proof['durably_frozen'] is True and proof['json_file_id'] == record[0]
            and proof['json_sha256'] == record[1] == slot['parent']
            and datetime.fromisoformat(slot['observed']) <= datetime.fromisoformat(proof['verified_at_ist'])
            <= datetime.fromisoformat(slot['cutoff']))
    if download:
        frozen = parse(raw)
        require(frozen['freeze_record']['artifact_basename'] == stem and frozen['run_id'] == slot['run']
                and frozen['mode'] == slot['mode'] and frozen['calendar_gate']['session_date'] == slot['session'])
        if parent is not None:
            parent.update(frozen)
    return dict(source_id=record[0], receipt_id=seal[0], receipt_sha256=seal[1])


def _write(client, folder, name, raw):
    # A verified checkpoint may already have a selection. Never replace it.
    entry = _lookup(client, folder, name)
    if entry is None:
        return put_once(client, folder, name, raw)
    require(entry[1] == sha(raw) and client.download_bytes(entry[0]) == raw
            and entry == _lookup(client, folder, name))
    return entry[0]


def publish_selection(client, control, ref, *, clock, capture=None):
    """Called only after successful sealing of a verified private delivery stage."""
    slot = ref['slot']
    name = _name(slot['session'], slot['mode'])
    stem = _stem(slot)
    cutoff = datetime.fromisoformat(slot['cutoff'])
    require(ref['status'] == 'PRELIMINARY' and datetime.fromisoformat(ref['committed_at']) <= clock() <= cutoff)
    index, evidence, frozen = (client.ensure_folder(n) for n in ('preliminary_index', 'preliminary_reviews', 'frozen'))
    require(len({control, index, evidence, frozen, client.ensure_folder('processed')}) == 5)
    snap = _Snapshot(client)
    pin, raw = snap.get(index, f'PIN-{stem}.json')
    require(raw == encode(ref))
    freeze = _freeze(snap, frozen, slot, download=False)
    selected = dict(schema=SCHEMA, slot=slot, index_sha256=pin[1], index_id=pin[0], freeze=freeze,
                    index_folder=index, evidence_folder=evidence, frozen_folder=frozen, withdrawn=[])
    if capture is not None and slot['mode'] == 'POST_MARKET_REVIEW':
        require((capture['mode'], capture['session'], capture['run_id'], capture['observed']) ==
                (slot['mode'], slot['session'], slot['run'], slot['observed']))
        data = encode(capture)
        ident = _write(client, evidence, f'CAPTURE-{stem}.json', data)
        selected['capture'] = dict(id=ident, sha256=sha(data))
    snap.confirm()
    require(clock() <= cutoff)
    ident = _write(client, control, name, encode(selected))
    require(clock() <= cutoff)
    return ident


def _blocked(raw):
    record = parse(raw)
    require(record['schema'] == 'TITAN_REVIEW_WITHDRAWALS_1' and isinstance(record['withdrawn'], list)
            and all(re.fullmatch('[a-f0-9]{64}', item) for item in record['withdrawn']))
    return set(record['withdrawn'])


def earlier_capture(client, control, current, revision, withdrawals_id):
    """Bind an optional earlier, post-market capture to the now-known evening inputs."""
    from titan.pipeline.review_parents import binding
    snap = _Snapshot(client)
    day = current['session']
    row, data = snap.get(control, _name(day, 'POST_MARKET_REVIEW'))
    sel = parse(data)
    slot = sel['slot']
    require(sel['schema'] == SCHEMA and slot['mode'] == 'POST_MARKET_REVIEW'
            and slot['target'] == slot['session'] == day and not sel['withdrawn']
            and datetime.fromisoformat(slot['observed']) < datetime.fromisoformat(current['observed']))
    require(withdrawals_id and sel['evidence_folder'] == client.ensure_folder('preliminary_reviews')
            and sel['frozen_folder'] == client.ensure_folder('frozen')
            and sel['index_folder'] == client.ensure_folder('preliminary_index'))
    _, revoked = snap.get(control, WITHDRAWALS, expected=withdrawals_id)
    ref = sel['capture']
    require(not _blocked(revoked).intersection((row[1], sel['index_sha256'], slot['parent'],
                                                slot['revision'], ref['sha256'], sel['freeze']['receipt_sha256'])))
    pin, earlier_ref = snap.get(sel['index_folder'], 'PIN-' + _stem(slot) + '.json', expected=sel['index_id'])
    require(pin[1] == sel['index_sha256'] and parse(earlier_ref)['slot'] == slot
            and datetime.fromisoformat(parse(earlier_ref)['committed_at']) <= datetime.fromisoformat(row[3])
            <= datetime.fromisoformat(slot['cutoff']))
    require(_freeze(snap, sel['frozen_folder'], slot, download=False) == sel['freeze'])
    entry, raw = snap.get(sel['evidence_folder'], 'CAPTURE-' + _stem(slot) + '.json',
                        expected=ref['id'])
    require(entry[1] == ref['sha256'])
    snap.confirm()
    earlier = parse(raw)
    require((earlier['mode'], earlier['session'], earlier['target'], earlier['run_id'], earlier['observed']) ==
            (slot['mode'], day, day, slot['run'], slot['observed']))
    pin = sha(encode(dict(current=binding(current, revision), selection=row[1], earlier=ref)))
    return earlier, dict(status='VERIFIED', index_sha256=pin, earlier_sha256=entry[1],
                         source_hashes=[row[1], sel['index_sha256'], slot['parent'],
                                        slot['revision'], sel['freeze']['receipt_sha256']])


def prior_answers(client, control, current, withdrawals_id):
    """Only an already approved, date-specific private answer record can add links."""
    snap = _Snapshot(client)
    row, data = snap.get(control, 'ANSWERS-' + current['session'] + '.json', optional=True)
    if row is None:
        return None, None
    _, revoked = snap.get(control, WITHDRAWALS, expected=withdrawals_id)
    prior = parse(data)
    require(datetime.fromisoformat(prior['receipt_time']) <= datetime.fromisoformat(row[3])
            <= datetime.fromisoformat(current['observed'])
            and not _blocked(revoked).intersection((row[1], prior['bundle_sha256'])))
    snap.confirm()
    return prior, row[1]


def read_delivery(client, *, folders, withdrawals_id, mode, target, as_of):
    """Consume current private Drive inputs. Supply an authenticated read-only adapter.

    Calendar and approved manual/history checks belong to the caller. The returned
    packet ID is available only after validating the entire matching snapshot.
    """
    stopped = dict(status='MISSING_OR_UNCONFIRMED', claims=_pickup_claims(),
                   worker=dict(status='NOT_CHECKED'), **FLAGS)
    try:
        require(as_of.utcoffset() is not None and withdrawals_id)
        day = as_of.astimezone(IST).date().isoformat()
        control, processed, frozen, index, evidence = (
            folders[k] for k in ('control', 'processed', 'frozen', 'index', 'evidence'))
        require(all((control, processed, frozen, index, evidence))
                and len({control, processed, frozen, index, evidence}) == 5)
        snap = _Snapshot(client)
        entry, raw = snap.get(control, _name(day, mode))
        trust = parse(raw)
        slot = trust['slot']
        require(trust['schema'] == SCHEMA and trust['withdrawn'] == []
                and (slot['session'], slot['mode'], slot['target']) == (day, mode, target)
                and (trust['index_folder'], trust['evidence_folder'], trust['frozen_folder']) ==
                (index, evidence, frozen))
        stem = _stem(slot)
        _, revoked = snap.get(control, WITHDRAWALS, expected=withdrawals_id)
        blocked = _blocked(revoked)
        parent = {}
        freeze = _freeze(snap, frozen, slot, download=True, parent=parent)
        require(freeze == trust['freeze'] and not blocked.intersection((entry[1], freeze['receipt_sha256'])))
        pin, pin_data = snap.get(index, f'PIN-{stem}.json', expected=trust['index_id'])
        require(pin[1] == trust['index_sha256'])
        ref = parse(pin_data)
        require(ref['slot'] == slot and datetime.fromisoformat(ref['committed_at'])
                <= datetime.fromisoformat(entry[3]) <= min(as_of, datetime.fromisoformat(slot['cutoff'])))
        receipt, proof = snap.get(evidence, f'RESEARCH-{stem}.receipt.json', expected=ref['receipt_id'])
        require(receipt[1] == ref['receipt_sha256'])
        packet, body = snap.get(evidence, f'RESEARCH-{stem}.json', expected=parse(proof)['data_id'])
        _, ordinary = snap.get(processed, ORDINARY, optional=True)
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / f'PIN-{stem}.json').write_bytes(pin_data)
            (root / f'RESEARCH-{stem}.receipt.json').write_bytes(proof)
            (root / f'RESEARCH-{stem}.json').write_bytes(body)
            if ordinary is not None:
                (root / ORDINARY).write_bytes(ordinary)
            result = read_snapshot(root, control=raw, control_sha256=entry[1], mode=mode, target=target,
                                   as_of=as_of, withdrawals=blocked)
        snap.confirm()
        if result['status'] == 'PRELIMINARY':
            from titan.pipeline.review_routes import audit_routes
            packet_doc = parse(body)
            result['route_audit'] = audit_routes(
                packet_doc['routes'], frozen=parent, price_session=packet_doc['price_session'],
                observed=slot['observed'], cutoff=slot['cutoff'], supplements=packet_doc.get('route_supplements'))
            result.update(selection_id=entry[0], selection_sha256=entry[1], packet_id=packet[0])
        return result
    except (KeyError, ValueError, TypeError, AttributeError, OverflowError, RecursionError):
        return dict(stopped, status='REJECTED')
    except Exception:
        return stopped
