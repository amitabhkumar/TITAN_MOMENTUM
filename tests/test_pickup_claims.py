"""A handoff supplies research input. Later outcomes need their own records."""
from pathlib import Path

import pytest

from test_preliminary import case
from test_scheduled_reader import selection
from titan.pipeline.preliminary import enabled, encode
from titan.pipeline.scheduled_reader import read_snapshot


def test_reader_claims_are_independent_of_receipt_success(selection):
    root, kw, ref = selection
    row = read_snapshot(root, **kw)
    assert row['claims'] == dict(research_completeness='PRELIMINARY',
                                 original_forecast_record='Unverified', pdf_delivery='Pending')
    assert row['status'] == 'PRELIMINARY'
    assert not row['issuance_verified'] and not row['forecast_credit'] and not row['decision_verified']
    # A reader must never derive a decision or linked PDF from the existence of a receipt.
    file = root / Path(ref['receipt_id']).name
    file.write_bytes(encode(dict(claims={'pdf_delivery': 'Linked', 'original_forecast_record': 'Verified'})))
    rejected = read_snapshot(root, **kw)
    file.unlink()
    missing = read_snapshot(root, **kw)
    assert rejected['status'] == 'REJECTED' and missing['status'] == 'MISSING_OR_UNCONFIRMED'
    for result in (rejected, missing):
        assert result['claims'] == dict(research_completeness='UNASSESSED',
                                        original_forecast_record='Unverified', pdf_delivery='Pending')
        assert result['worker']['status'] == 'NOT_CHECKED'


def test_current_ordinary_publication_cannot_supply_review_outcomes(selection):
    root, kw, ref = selection
    slot = ref['slot']
    proof = dict(run=dict(session_date=slot['session'], mode=slot['mode'], run_id=slot['run']),
                 revision_sha256=slot['revision'], frozen_sha256=slot['parent'])
    (root/'sop_v3_publication_receipt.json').write_bytes(encode(proof))
    result = read_snapshot(root, **kw)
    assert result['status'] == 'STANDARD_REVIEW_REQUIRED'
    assert result['claims']['research_completeness'] == 'UNASSESSED'
    assert result['claims']['original_forecast_record'] == 'Unverified'
    assert result['claims']['pdf_delivery'] == 'Pending'


@pytest.mark.parametrize('value', [None, '0', 'true', ' 1', '1'])
def test_only_literal_one_enables_the_private_path(value, monkeypatch):
    if value is None:
        monkeypatch.delenv('TITAN_P0_PRIVATE_REVIEW', raising=False)
    else:
        monkeypatch.setenv('TITAN_P0_PRIVATE_REVIEW', value)
    assert enabled() is (value == '1')
