"""Explicit current-revision profile for a connector that omits Drive file versions."""
import pytest

from test_preliminary import case
from test_review_delivery import published, export
from titan.pipeline import connector_pickup as pickup
from titan.pipeline.preliminary import sha, encode
from titan.pipeline.review_contract import parse


def example(tmp_path, published):
    drive, args, _, _ = published
    opts = export(tmp_path, drive, args)
    raw = encode(dict(parse(opts["bindings"]), metadata_profile=pickup.REVISION_PROFILE))
    opts.update(bindings=raw, bindings_sha256=sha(raw))
    rows = parse((tmp_path / 'before.json').read_bytes())
    for row in rows:
        file, = row['matches']
        ident = file['id']
        meta = dict(file_or_folder="file", mime_type="application/json", title=file["name"],
                    size=str(len(drive.files[ident])), modified_time=file["modifiedTime"],
                    sha256_checksum=file["sha256Checksum"], parent_ids=file["parents"], id=ident)
        revision = dict(id='opaque', size=meta['size'], mimeType=meta['mime_type'],
                        modifiedTime=meta['modified_time'])
        history = dict(currentRevisionId=revision['id'], fileId=ident,
                       revisions=[revision, dict(revision, id='another')])
        row['matches'] = [dict(metadata=meta, history=history)]
    for phase in ('before', 'after'):
        (tmp_path / (phase+'.json')).write_bytes(encode(rows))
    return opts, rows


def test_current_content_revision_requires_independent_opt_in(tmp_path, published):
    opts, _ = example(tmp_path, published)
    result = pickup.read_export(tmp_path, **opts)
    assert result["status"] == "PRELIMINARY" and result['ordinary_receipt'] == "STALE_REJECTED"
    cfg = parse(opts['bindings'])
    del cfg['metadata_profile']
    raw = encode(cfg)
    opts.update(bindings=raw, bindings_sha256=sha(raw))
    assert pickup.read_export(tmp_path, **opts)["status"] == "REJECTED"


@pytest.mark.parametrize("change", ["replaced", "missing", "multiple", "wrong_id", "timestamp",
                                     "size", "shortcut", "sha", "wrong_parent", "mimetype"])
def test_changed_or_incomplete_revision_evidence_is_refused(tmp_path, published, change):
    opts, rows = example(tmp_path, published)
    item = rows[0]['matches'][0]
    meta, history = item['metadata'], item['history']
    first = history['revisions'][0]
    if change == "replaced":
        history['currentRevisionId'] = "another"
    elif change == "missing":
        del history['currentRevisionId']
    elif change == "multiple":
        history['revisions'].append(first)
    elif change == "wrong_id":
        history['fileId'] = "unrelated"
    elif change == "timestamp":
        first['modifiedTime'] = '2026-03-02T20:01:12+05:30'
    elif change == "size":
        first['size'] = meta['size'] = '5'
    elif change == "shortcut":
        meta['shortcut_target_id'] = 'untrusted'
    elif change == "sha":
        meta['sha256_checksum'] = 'a'*64
    elif change == "wrong_parent":
        meta['parent_ids'] = ['somewhere-else']
    elif change == "mimetype":
        first['mimeType'] = 'application/pdf'
    (tmp_path/'after.json').write_bytes(encode(rows))
    row = pickup.read_export(tmp_path, **opts)
    assert row['status'] == 'REJECTED' and 'packet_id' not in row
