from datetime import datetime, timedelta
from hashlib import sha256

import pytest

from titan.common.industry import MASTER, encode, resolve
from titan.common.industry_extract import checked_extract
from titan.ingest.industry_cache import previous

NOW = datetime.fromisoformat("2026-12-15T18:00:00+05:30")
ISIN = "INE117A01022"


def batch():
    rows = [dict(isin=ISIN, bse_code="500002", macro="Industrials", sector="Capital Goods",
                 industry="Electrical Equipment", basic_industry="Heavy Electrical Equipment")]
    return dict(source="BSE Sectoral Classification", observed=NOW.isoformat(), effective=NOW.isoformat(),
                source_sha256="b"*64, rows_sha256=sha256(encode(rows)).hexdigest(), rows=rows)


def test_normalized_input_cannot_bypass_cutoff_or_row_checksum():
    data = batch()
    with pytest.raises(ValueError):
        checked_extract(data, NOW-timedelta(seconds=1))
    assert not checked_extract(data, NOW+timedelta(days=91))
    data["rows"][0]["industry"] = "Changed"
    with pytest.raises(ValueError):
        checked_extract(data, NOW)


def test_issuer_reference_bootstraps_an_empty_worker_without_mutating_staging(tmp_path):
    folder = tmp_path/"staging/ingest-morning/2026-12-16"
    seed = tmp_path/"issuer_reference/TITAN_Issuer_Reference.json"
    seed.parent.mkdir()
    obj = dict(session="2026-12-15", version=1, profiles={}, gaps=[], last_attempt={}, extracts=[batch()])
    receipt = dict(file=MASTER, status="Partial", completed=NOW.isoformat(), sha256=sha256(encode(obj)).hexdigest())
    seed.write_bytes(encode(dict(snapshot=obj, receipt=receipt)))
    loaded, errors = previous(folder, NOW)
    assert not errors and resolve(loaded, NOW)[0][ISIN]["sector"] == "Capital Goods"
    assert not folder.exists()
    assert previous(folder, NOW-timedelta(seconds=1))[1]
