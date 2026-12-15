from datetime import date, datetime, timedelta
from hashlib import sha256
import json
from types import SimpleNamespace

import pytest

from test_eod_sync import Drive
from test_research_handoff import original
from titan.ingest.filing_bodies import acquire, document_url, verified_body
from titan.pipeline.bse_triage import procedural_body
from titan.pipeline.learning_inputs import measured, verified_input
from titan.pipeline.research_archive import pin
from titan.pipeline.research_metrics import compare_peers
from titan.pipeline.weekly import PreCutoffBaselineCandidate, build_same_cutoff_rvol20_baseline
from titan.storage.evidence_store import publish_index, remote_lookup, INDEX
from titan.storage.scan_inputs import BASELINE, ScanInputs, validated_snapshot

DAY = date(2026, 12, 14)
NOW = datetime.fromisoformat("2026-12-15T08:15:00+05:30")
END = NOW.replace(minute=30)
CREATED = datetime.fromisoformat("2026-12-14T21:00:00+05:30")


def baseline():
    pick = PreCutoffBaselineCandidate(issuer_name="Example", ticker="EXAMPLE", exchange="NSE",
         series="EQ", isin="INE009A01021", prior_return_pct=1.5, rvol20=4, reported_turnover_inr=500000)
    return build_same_cutoff_rvol20_baseline(session_date="2026-12-15",cutoff_time_ist=END.isoformat(),
        created_at_ist=CREATED.isoformat(), candidates=[pick]).model_dump_json().encode()


def test_date_hash_checked_cold_start_and_no_retrospective_baseline(tmp_path):
    remote = tmp_path/"remote"
    drive = Drive(remote)
    rel = "pipeline-evening/2026-12-14/"+BASELINE
    path = remote/"staging"/rel
    path.parent.mkdir(parents=True)
    path.write_bytes(baseline())
    created = CREATED
    drive.list_files = lambda parent: [dict(id=str(path),name=BASELINE,modifiedTime=created.isoformat())]
    staging = tmp_path/"staging"
    context = ScanInputs(drive, staging, END, {}).restore("run-morning",NOW.date(),True)
    assert context["verified"][rel]["sha256"] == sha256(baseline()).hexdigest()
    assert verified_input(staging, staging/rel, END) == baseline()
    (staging/rel).write_bytes(b"different")
    with pytest.raises(ValueError):
        verified_input(staging, staging/rel, END)
    created = END + timedelta(seconds=1)
    restore = ScanInputs(drive, tmp_path/"second/staging", END+timedelta(days=4),{})
    restore.learning("pipeline-evening", BASELINE, [DAY])
    assert not restore.log["verified"] and "after forecast cutoff" in restore.log["gaps"][0]


def test_outcomes_cannot_rewrite_baseline():
    original_bytes = baseline()
    base = validated_snapshot(BASELINE, original_bytes, DAY, END)
    row = dict(exchange="NSE", ticker="EXAMPLE", series="EQ", previous=100, close=103,
               source=dict(sha256="b"*64, available_at="2026-12-15T18:00:00+05:30"))
    result = dict(session="2026-12-15", baseline_sha256=sha256(original_bytes).hexdigest(),
                  cutoff="2026-12-15T22:00:00+05:30",rows={"INE009A01021":row})
    later = END + timedelta(days=2)
    score = measured(base, original_bytes, json.dumps(result), later)
    assert score.top5_positive[0].realized_signed_return_pct == pytest.approx(3)
    assert base.top5_positive[0].realized_signed_return_pct is None
    with pytest.raises(ValueError):
        measured(base, b"changed", json.dumps(result), later)
    with pytest.raises(ValueError):
        validated_snapshot(BASELINE, score.model_dump_json(), DAY, later)


def test_review_index_restores_on_empty_worker_and_detects_tampering(tmp_path):
    root = tmp_path/"research_archive"
    index = tmp_path/"processed"/INDEX
    index.parent.mkdir()
    page = pin(root, dict(digest_id="run",groups=["g"]))
    audit = pin(root, dict(digest_id="run",events=[{"event_id":"event.ref"}]))
    lookup = pin(root, dict(audit=audit, pages={"page-01":page}, references={"e1":["event.ref","events",0]}))
    index.write_text(json.dumps(dict(digest_id="run",audit=audit,page_ids=["page-01"],retrieval_map=lookup,
                                     decision_input=pin(root,dict(digest_id="run")))))
    store = {}
    def create(folder, name, data, **kwargs):
        store[name] = data
        return name, None
    drive = SimpleNamespace(ensure_folder=lambda name:name,find_file=lambda *a,**kw:None,
                            create_bytes=create,download_bytes=store.__getitem__)
    linked = json.loads(publish_index(drive,index))
    reader = remote_lookup(drive,linked)
    assert reader.fetch("page-01")["groups"] == ["g"]
    assert reader.fetch("e1")["event_id"] == "event.ref"
    store[page["sha256"]] = b"altered"
    with pytest.raises(ValueError,match="checksum"):
        reader.fetch("page-01")


def test_host_and_window_guard_for_filing_bodies(tmp_path):
    url = "https://nsearchives.nseindia.in/corporate/today.pdf"
    assert document_url("NSE",url) == url
    assert document_url("NSE",url.replace(".in/",".in.invalid/")) is None
    row = dict(HEADLINE="Credit rating downgrade",ATTACHMENTNAME=url)
    calls = []
    acquire(tmp_path,[("yesterday",row,"NSE",CREATED),("today",row,"NSE",NOW)],
            fetch=lambda u,limit:calls.append(u) or original(),start=CREATED,cutoff=END,clock=lambda:NOW)
    received = json.loads((tmp_path/"bodies.json").read_bytes())
    assert calls == [url] and "gap" in received["yesterday"]
    _, text = verified_body(tmp_path,received["today"],END,url,NOW)
    assert "INR 5 crore" in json.loads(text)["source_passages"][0]["text"]


def test_procedural_requires_whole_document():
    row = dict(HEADLINE="Trading window",CATEGORYNAME="Others")
    assert "page 1" in procedural_body(row, ["Closure of trading window"])
    assert not procedural_body(row, ["Closure of trading window", "Revised order"])
    assert not procedural_body(dict(row,MORE="Credit downgrade"), ["Closure of trading window"])


def test_peer_returns_require_dated_industry_and_comparable_closes():
    data = SimpleNamespace(industry_by_isin={"a":"Cloud","b":"Cloud","c":"Cloud"},
                           history_health={"sessions":[str(i) for i in range(21)]})
    sec = {k:SimpleNamespace(exchange="NSE",isin=k,identity_state="Verified",ticker=k,series="EQ") for k in "abcd"}
    rows = {k:dict(sector="IT",adjustment_status="Verified",values={"return_1_pct":i},comparisons=[])
            for i,k in enumerate(sec)}
    rows["c"]["adjustment_status"] = "Provisional"
    compare_peers(data,rows,sec)
    assert [c["peer_listing_id"] for c in rows["a"]["comparisons"]] == ["b"]
    assert rows["a"]["comparisons"][0]["returns"][0]["excess_pp"] == -1
    assert rows["a"]["peer_status"] == "Partial" and not rows["c"]["comparisons"]
    assert not rows["d"]["comparisons"]
