"""Add separately receipted, as-of BSE quantities to verified daily prices.

Historical seeds live in private storage. Newer days roll forward in the
existing processed digest. A missing day never shifts the comparison window.
"""
from base64 import b64decode, b64encode
import csv
from datetime import date, datetime
import gzip
from hashlib import sha256
from io import BytesIO, StringIO
import json
from pathlib import Path
import re
import zipfile

PREFIX = 'sop_v3_bse_delivery_'
MAX = 16_000_000
_HISTORY = Path(__file__).resolve().parents[1] / 'calendars' / 'bse_history'


def require(ok):
    if not ok:
        raise ValueError('Unverified BSE delivery receipt')


def digest(raw):
    return sha256(raw).hexdigest()


def unique(items):
    result = dict(items)
    require(len(result) == len(items))
    return result


def unpack(raw):
    require(len(raw) <= MAX)
    with gzip.GzipFile(fileobj=BytesIO(raw)) as fp:
        body = fp.read(MAX + 1)
    require(len(body) <= MAX)
    return json.loads(body, object_pairs_hook=unique)


def read_download(folder, day, cutoff):
    """Check collector receipt, exact filename, two hashes and every row."""
    filename = f'SCBSEALL{day:%d%m}'
    meta = json.loads((folder / 'manifest.json').read_bytes(), object_pairs_hook=unique)
    require(meta['status'] == 'VALIDATED_DATED_RECORDS' and
            meta['requested_report_date'] == str(day) and meta['dataset'] == 'delivery')
    item, = meta['downloads']
    member, = meta['archive_members']
    finished = datetime.fromisoformat(meta['finished_at'])
    require(datetime.fromisoformat(item['retrieved_at']) <= finished <= cutoff)
    require(item['file'] == '00_' + filename + '.zip' and
            item['source_url'] == f'https://www.bseindia.com/BSEDATA/gross/{day.year}/{filename}.zip')
    path = folder / item['file']
    require(not path.is_symlink() and path.stat().st_size <= MAX)
    raw = path.read_bytes()
    require(len(raw) == item['bytes'] and digest(raw) == item['sha256'])
    with zipfile.ZipFile(BytesIO(raw)) as archive:
        info, = archive.infolist()
        require(info.filename == member['member'] == filename + '.TXT' and info.file_size <= MAX)
        body = archive.read(info)
    require(digest(body) == member['sha256'] and len(body) == member['bytes'])
    rows = {}
    for record in csv.DictReader(StringIO(body.decode('utf-8-sig')), delimiter='|'):
        code = record['SCRIP CODE']
        require(record['DATE'] == day.strftime('%d%m%Y') and re.fullmatch('[0-9]{6}', code))
        vol, qty = int(record["DAY'S VOLUME"]), int(record['DELIVERY QTY'])
        require(code not in rows and 0 <= qty <= vol and
                (not vol or abs(float(record['DELV. PER.']) - qty * 100 / vol) < 0.011))
        rows[code] = [vol, qty]
    require(rows)
    return dict(day=str(day), source=digest(raw), available=finished.isoformat(), rows=rows)


def validate(item, key, cutoff):
    require(str(date.fromisoformat(key)) == item['day'] == key)
    require(re.fullmatch('[a-f0-9]{64}', item['source']))
    stamp = datetime.fromisoformat(item['available'])
    require(stamp.utcoffset() is not None and stamp <= cutoff and stamp.date() >= date.fromisoformat(key))
    require(isinstance(item['rows'], dict) and item['rows'])
    for code, pair in item['rows'].items():
        require(re.fullmatch('[0-9]{6}', code) and isinstance(pair, list) and len(pair) == 2)
        require(all(type(n) is int for n in pair) and 0 <= pair[1] <= pair[0])
    return item


def seed(client, cutoff):
    files = client.list_files(client.ensure_folder('processed'))
    hit, = [r for r in files if r['name'].startswith(PREFIX)]
    received = datetime.fromisoformat(hit['modifiedTime'])
    require(received <= cutoff)
    raw = client.download_bytes(hit['id'])
    require(hit['name'] == PREFIX + digest(raw) + '.json.gz')
    bundle = unpack(raw)
    require(bundle['schema'] == 1 and bundle['scope'] == 'BSE_DELIVERY_ONLY')
    require(1 <= len(bundle['days']) <= 21)
    return {k: validate(v, k, received) for k, v in bundle['days'].items()}, digest(raw)


def _previous(file, cutoff):
    if not file.is_file():
        return {}
    return decode_history(json.loads(file.read_bytes()).get('bse_delivery_history'), cutoff)


def decode_history(prior, cutoff):
    """Only checksummed, dated quantities can cross a review boundary."""
    if not prior:
        return {}
    raw = b64decode(prior['payload'], validate=True)
    require(prior['sha256'] == digest(raw))
    data = unpack(raw)
    require(len(data) <= 21)
    return {k: validate(v, k, cutoff) for k, v in data.items()}


def prepare(client, root, cutoff):
    """Read only. An optional source failure cannot remove the price series."""
    inputs = dict(seed={}, recent={}, errors=[], status={}, seed_sha256=None)
    try:
        inputs['recent'] = _previous(Path(root).parent / 'processed' /
                                     'sop_v3_latest_session_digest.json', cutoff)
    except Exception as exc:
        inputs['errors'].append('prior ' + type(exc).__name__)
    if client is not None and len(inputs['recent']) < 21:
        try:
            inputs['seed'], inputs['seed_sha256'] = seed(client, cutoff)
        except Exception as exc:
            inputs['errors'].append('seed ' + type(exc).__name__)
    return inputs


def _packaged(day, cutoff):
    """Read an immutable historical receipt only after its separate acceptance."""
    folder = _HISTORY / day.isoformat() / 'bse_data' / 'delivery'
    for path in (_HISTORY, folder.parent.parent, folder.parent, folder):
        require(not path.is_symlink())
    if not folder.exists():
        return None
    approval, manifest = folder / 'recovery.json', folder / 'manifest.json'
    for path in (approval, manifest):
        require(not path.is_symlink() and path.is_file() and path.stat().st_size <= MAX)
    proof = json.loads(approval.read_bytes(), object_pairs_hook=unique)
    require(proof['scope'] == 'BSE_DELIVERY_ONLY' and proof['day'] == str(day))
    require(proof['manifest_sha256'] == digest(manifest.read_bytes()))
    accepted = datetime.fromisoformat(proof['accepted_at'])
    require(accepted.utcoffset() is not None and accepted <= cutoff)
    item = validate(read_download(folder, day, accepted), str(day), accepted)
    require(item['source'] == proof['archive_sha256'])
    # Never move corrected evidence back to the original download time.
    return validate(dict(item, available=accepted.isoformat()), str(day), cutoff)


def attach(inputs, folder, day, cutoff, daily):
    """Volume must agree exactly on the same date, venue and scrip code."""
    key = str(day)
    info = inputs['status'][key] = dict(matched=0, expected=0, state='Unavailable')
    entries = {k: v for k, v in daily.items() if k[0] == 'BSE'}
    info['expected'] = len(entries)
    if not entries:
        return
    try:
        sources = [s[key] for s in (inputs['recent'], inputs['seed']) if key in s]
        location = folder / 'bse_data' / 'delivery'
        if (location / 'manifest.json').is_file():
            record = validate(read_download(location, day, cutoff), key, cutoff)
            sources.append(record)
        recovered = False
        if (not sources and not inputs.get('errors')
                and not location.exists() and not location.is_symlink()
                and not location.parent.is_symlink() and not folder.is_symlink()):
            record = _packaged(day, cutoff)
            if record is not None:
                sources.append(record)
                recovered = True
                info.update(recovery='packaged', accepted_at=record['available'])
        if not sources:
            return
        current = sources[-1]
        changes = {}
        for k, (security, bar, prev) in entries.items():
            pairs = [s['rows'].get(k[1]) for s in sources]
            pair = pairs[-1]
            if not pair or any(p != pair for p in pairs) or not bar.volume or pair[0] != bar.volume:
                continue
            if bar.deliverable_qty is not None and bar.deliverable_qty != pair[1]:
                continue
            changes[k] = (security, bar.model_copy(update={'deliverable_qty': pair[1]}), prev)
        if len(sources) > 1:
            require(all(s['source'] == current['source'] for s in sources))
        daily.update(changes)
        if key not in inputs['seed'] and (not recovered or len(changes) == len(entries)):
            inputs['recent'][key] = current
        info.update(matched=len(changes), source=current['source'],
                    state='Matched' if len(changes) == len(entries) else 'Partial')
    except Exception as exc:
        info.update(state='Held', reason=type(exc).__name__)


def export(inputs):
    if not inputs:
        return {}
    keys = sorted(inputs['recent'])[-21:]
    raw = gzip.compress(json.dumps({k: inputs['recent'][k] for k in keys},
                                   sort_keys=True, separators=(',', ':')).encode(), mtime=0)
    return dict(days=inputs['status'], issues=inputs['errors'], seed_sha256=inputs['seed_sha256'],
                payload=b64encode(raw).decode('ascii'), sha256=digest(raw),
                scope='Quantities only. No settlement evidence or trading permission.')
