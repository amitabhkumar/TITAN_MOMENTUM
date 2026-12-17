import json
from datetime import timedelta
from unittest.mock import Mock

import pytest
from test_issuer_industry import ABB, BHEL, END, NOW, URL, sample
from titan.ingest import industry_backfill as backfill
from titan.ingest import issuer_profiles as reader

PAIR = {ABB:("BSE","500002",URL), BHEL:("BSE","500103",URL.replace("500002","500103"))}
QUEUE = {k: v[1:] for k,v in PAIR.items()}


def empty():
    return dict(profiles={}, last_attempt={}, gaps=[])


@pytest.mark.parametrize("reason", ["HTTP 403", "HTTP 401", "HTTP 429"])
def test_denial_is_a_single_attempt_and_remaining_names_are_deferred(monkeypatch,reason):
    obj = empty()
    fetch = Mock(side_effect=ValueError(reason))
    monkeypatch.setattr(reader, "read_page", fetch)
    audit = reader.enrich(obj, PAIR, None, lambda: NOW, END)
    assert audit["deferred"] == {"BSE "+reason:[BHEL]}
    assert audit["counts"] == {"Failed":1,"Deferred":1}
    assert obj["last_attempt"] == {ABB:NOW.isoformat()}
    fetch.assert_called_once()


def test_timeout_checkpoint_rotation(monkeypatch):
    obj = empty()
    monkeypatch.setattr(reader, "read_page", Mock(side_effect=TimeoutError()))
    a = reader.enrich(obj, PAIR, None, lambda:NOW, END, 1)
    assert a["attempts"][ABB]["reason"] == "TimeoutError"
    assert a["deferred"] == {"BSE Limit":[BHEL]}
    b = reader.enrich(obj, PAIR, None, lambda:NOW, END, 1)
    assert list(b["attempts"]) == [BHEL] and not obj["profiles"]


def test_late_response_is_counted_and_stale_evidence_not_refreshed(monkeypatch):
    obj = empty()
    old = sample()
    old["observed"] = (NOW-timedelta(days=35)).isoformat()
    obj["profiles"][ABB] = old
    clock = Mock(return_value=NOW)
    def late(*args):
        clock.return_value = END+timedelta(seconds=1)
        return sample()
    monkeypatch.setattr(reader, "read_page", late)
    audit = reader.enrich(obj, PAIR, None, clock, END)
    assert audit["attempts"][ABB]["reason"] == "Late profile withheld"
    assert obj["profiles"][ABB] == old and audit["deferred"] == {"BSE Deadline":[BHEL]}


def test_saved_profile_checkpoint_survives_interruption(tmp_path, monkeypatch):
    fetch = Mock(side_effect=[sample(),TimeoutError()])
    monkeypatch.setattr(backfill, "read_page", fetch)
    backfill.collect(tmp_path, QUEUE, None, 1, END, lambda:NOW)
    a = (tmp_path / (ABB+".json")).read_bytes()
    backfill.collect(tmp_path, QUEUE, None, 2, END, lambda:NOW)
    assert (tmp_path / (ABB+".json")).read_bytes() == a
    assert json.loads((tmp_path / (BHEL+".json")).read_bytes())["item"]["error"]=="TimeoutError"
    assert fetch.call_count == 2
    assert json.loads(a)["sha256"] == backfill.pin(json.loads(a)["item"])


def test_bad_master_not_silent(tmp_path):
    path = tmp_path/"bse_data/security_master/security_master.csv"
    path.parent.mkdir(parents=True)
    path.write_text("Status,Segment,ISIN_NUMBER,SCRIP_CD,NSURL\nActive,Equity,invalid,500002,"+URL+"\n")
    gaps = []
    assert not reader.universe(tmp_path,gaps)
    assert gaps == [["BSE master line 2","Missing or malformed ISIN"]]
