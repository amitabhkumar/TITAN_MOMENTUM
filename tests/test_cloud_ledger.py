"""Offline GCS generations, conditional reservations and restart safety."""
from base64 import b64encode
from datetime import datetime, timedelta
from hashlib import md5, sha256
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from titan.pipeline import cloud_ledger as cloud
from titan.pipeline.stage_ledger import open_ledger, reserve_daily, stage_key

URI = "gs://example-ledger/isolated/p0"
NOW = datetime.fromisoformat("2026-03-02T20:00:00+05:30")
ENV = dict(CLOUD_RUN_JOB="titan-run-evening", CLOUD_RUN_EXECUTION="titan-run-evening-one",
           CLOUD_RUN_TASK_INDEX="0", CLOUD_RUN_TASK_ATTEMPT="0", TITAN_P0_DURABLE_STAGE_LEDGER=URI)


class MemoryGCS:
    """Test double for only the storage boundary. No credentials or requests."""
    def __init__(self):
        self.objects = {}

    def get(self, key):
        return self.objects.get(key)

    def put(self, key, raw, generation):
        if self.objects.get(key, (0, None))[0] != generation:
            raise ValueError("checkpoint generation conflict")
        self.objects[key] = (generation + 1, raw)


@pytest.fixture
def store(monkeypatch):
    storage = MemoryGCS()
    monkeypatch.setattr(cloud, "GCS", lambda path: storage)
    reserve_daily("run-evening", NOW, environ=ENV)
    return storage


def ledger(now=NOW):
    return open_ledger(URI, clock=lambda: now)


def key(stage="scan", now=NOW, **changes):
    fields = dict(stage=stage, mode="EVENING_DISCOVERY", session=now.date().isoformat(), scope="BSE",
                  code_sha256="1"*64, schema="v1", inputs={"source": "2"*64},
                  start=now, cutoff=now+timedelta(hours=1))
    return stage_key(**dict(fields, **changes))


def finish(stage, ticket, now=NOW):
    return ledger(now).finish(stage, ticket, b"data", expected_sha256=sha256(b"data").hexdigest())


def save(stage, now=NOW):
    return finish(stage, ledger(now).claim(stage), now)


def test_reopen_and_reuse_exact_only(store, monkeypatch):
    stage = key()
    assert ledger().read(stage) is None
    receipt = save(stage)
    other = MemoryGCS()
    snapshot = json.dumps({k: (g, b.hex()) for k, (g, b) in store.objects.items()})
    other.objects = {k: (g, bytes.fromhex(h)) for k, (g, h) in json.loads(snapshot).items()}
    monkeypatch.setattr(cloud, "GCS", lambda path: other)
    assert ledger().read(stage) == (b"data", receipt)
    for variant in (dict(scope="NSE"), dict(code_sha256="2"*64), dict(schema="v2"),
                    dict(inputs={"source": "3"*64}), dict(cutoff=NOW+timedelta(minutes=33)),
                    dict(mode="MORNING_SCAN")):
        assert ledger().read(key(**variant)) is None
    with pytest.raises(ValueError, match="already attempted"):
        ledger().claim(stage)
    assert other.objects == store.objects


def test_new_parent_invalidates_entire_chain_even_if_bytes_unchanged(store):
    first = key()
    second = key("triage", parents={"scan": save(first)})
    third = key("digest", parents={"triage": save(second)})
    save(third)
    assert ledger().read(third)[0] == b"data"
    save(key(inputs={"source": "4"*64}))
    for stale in (first, second, third):
        with pytest.raises(ValueError, match="superseded"):
            ledger().read(stale)


def test_interruption_and_denial_stop_work(store):
    for stage, outcome in (("scan", "STARTED"), ("worker", "DENIED"), ("read", "FAILED")):
        ticket = ledger().claim(key(stage))
        if outcome != "STARTED":
            ledger().fail(key(stage), ticket, denied=outcome == "DENIED")
        for candidate in (key(stage), key(stage, schema="v2")):
            with pytest.raises(ValueError, match=outcome):
                ledger().read(candidate)
            with pytest.raises(ValueError, match=outcome):
                ledger().claim(candidate)


def test_corruption_and_mismatched_hash_are_rejected(store):
    stage = key()
    ticket = ledger().claim(stage)
    with pytest.raises(ValueError, match="unverified output"):
        ledger().finish(stage, ticket, b"bad", expected_sha256="a"*64)
    with pytest.raises(ValueError, match="STARTED"):
        ledger().read(stage)
    other = key("other")
    save(other)
    name = "sessions/2026-03-02.json"
    gen, raw = store.objects[name]
    envelope = json.loads(raw)
    envelope["state"]["attempts"][-1]["body"] = b64encode(b"bad").decode()
    store.put(name, json.dumps(envelope).encode(), gen)
    with pytest.raises(ValueError, match="changed session"):
        ledger().read(other)
    cloud._save(store, "2026-03-02", gen+1, envelope["state"])
    with pytest.raises(ValueError, match="changed stage output"):
        ledger().read(other)


def test_clock_and_inflight_supersession(store):
    child = key("digest", parents={"scan": save(key())})
    ticket = ledger().claim(child)
    ledger().claim(key(schema="v2"))
    with pytest.raises(ValueError, match="superseded"):
        finish(child, ticket)
    late = key("late")
    token = ledger().claim(late)
    with pytest.raises(ValueError):
        finish(late, token, NOW+timedelta(hours=2))
    with pytest.raises(ValueError):
        ledger(NOW+timedelta(hours=2)).claim(key("new"))
    with pytest.raises(ValueError):
        ledger(NOW-timedelta(seconds=1)).claim(key("early"))


def test_stale_writer_cannot_erase_winner_or_retry(store, monkeypatch):
    real = store.put
    first = key()
    def race(name, raw, generation):
        monkeypatch.setattr(store, "put", real)
        ledger().claim(first)
        real(name, raw, generation)
    monkeypatch.setattr(store, "put", race)
    with pytest.raises(ValueError, match="generation conflict"):
        ledger().claim(first)
    with pytest.raises(ValueError, match="STARTED"):
        ledger().read(first)
    assert store.objects["sessions/2026-03-02.json"][0] == 2


def test_failed_seal_locator_cannot_validate_a_parent(store, monkeypatch):
    stage = key()
    ticket = ledger().claim(stage)
    real = store.put

    def lose_session_update(name, raw, generation):
        if name.startswith("sessions/"):
            raise TimeoutError
        return real(name, raw, generation)

    with monkeypatch.context() as mp:
        mp.setattr(store, "put", lose_session_update)
        with pytest.raises(TimeoutError):
            finish(stage, ticket)
    with pytest.raises(ValueError, match="STARTED"):
        ledger().read(stage)
    pointers = [k for k in store.objects if k.startswith("receipts/")]
    assert len(pointers) == 1
    orphan = pointers[0].split("/")[1].split(".")[0]
    tomorrow = NOW + timedelta(days=1)
    reserve_daily("run-evening", tomorrow, environ=dict(ENV, CLOUD_RUN_EXECUTION="titan-run-evening-two"))
    with pytest.raises(ValueError, match="unavailable parent"):
        ledger(tomorrow).claim(key("child", now=tomorrow, parents={"scan": orphan}))


def test_rollover_execution_does_not_reserve_a_new_day(store):
    tomorrow = NOW + timedelta(days=1)
    with pytest.raises(ValueError, match="generation conflict"):
        reserve_daily("run-evening", tomorrow, environ=ENV)
    reserve_daily("run-evening", tomorrow, environ=dict(ENV, CLOUD_RUN_EXECUTION="titan-run-evening-two"))
    assert ledger(tomorrow).read(key(now=tomorrow)) is None


def test_lost_session_cannot_be_reinitialized(store):
    save(key())
    del store.objects["sessions/2026-03-02.json"]
    with pytest.raises(ValueError, match="missing session"):
        ledger().read(key())
    with pytest.raises(ValueError, match="generation conflict"):
        reserve_daily("run-evening", NOW, environ=dict(ENV, CLOUD_RUN_EXECUTION="titan-run-evening-two"))


def test_cross_day_receipt_requires_original_verified_stage(store):
    ref = save(key())
    tomorrow = NOW + timedelta(days=1)
    reserve_daily("run-evening", tomorrow, environ=dict(ENV, CLOUD_RUN_EXECUTION="titan-run-evening-two"))
    child = key("child", now=tomorrow, parents={"scan": ref})
    save(child, tomorrow)
    assert ledger(tomorrow).read(child)[0] == b"data"
    del store.objects["sessions/2026-03-02.json"]
    with pytest.raises(ValueError, match="missing session"):
        ledger(tomorrow).read(child)


def test_reject_unreserved_or_wrong_execution(store, monkeypatch):
    with pytest.raises(ValueError, match="unreserved"):
        ledger().claim(key(mode="MORNING_SCAN"))
    monkeypatch.setenv("CLOUD_RUN_EXECUTION", "titan-run-evening-two")
    with pytest.raises(ValueError, match="unreserved"):
        ledger().claim(key())
    with pytest.raises(ValueError, match="Cloud Storage"):
        open_ledger("/tmp/local.sqlite")


def test_locations_require_private_prefix():
    assert cloud.location(URI) == ("example-ledger", "isolated/p0")
    for path in ("/mnt/ledger", "gs://example-ledger", URI + "/../state", URI + "?query=something"):
        with pytest.raises(ValueError):
            cloud.location(path)


def response(status, raw=b""):
    return SimpleNamespace(status_code=status, content=raw)


def metadata(raw, gen):
    return json.dumps(dict(size=str(len(raw)), generation=str(gen),
                           md5Hash=b64encode(md5(raw, usedforsecurity=False).digest()).decode())).encode()


def test_transport_guards_reads_and_writes_by_generation(monkeypatch):
    http = Mock()
    monkeypatch.setattr(cloud, "_session", lambda: http)
    client = cloud.GCS(URI)
    raw = b'{"data":true}'
    meta = metadata(raw, 3)
    http.request.side_effect = [response(404), response(200, meta), response(200, raw),
                                response(200, meta), response(200, raw), response(412)]
    assert client.get("stage") is None
    client.put("stage", raw, 0)
    assert client.get("stage") == (3, raw)
    with pytest.raises(ValueError, match="generation conflict"):
        client.put("stage", b"changed", 3)
    calls = http.request.call_args_list
    assert [c.args[0] for c in calls] == ["GET", "POST", "GET", "GET", "GET", "POST"]
    assert [c.kwargs["params"].get("ifGenerationMatch") for c in calls] == [None, 0, 3, None, 3, 3]
    assert all(not c.kwargs["allow_redirects"] for c in calls)
    assert calls[1].kwargs["params"]["name"] == "isolated/p0/stage"


def test_transport_rejects_false_readback_denial_and_timeout_without_retry(monkeypatch):
    http = Mock()
    monkeypatch.setattr(cloud, "_session", lambda: http)
    client = cloud.GCS(URI)
    http.request.side_effect = [response(200, metadata(b"right", 3)), response(200, b"wrong"),
                                response(403), TimeoutError()]
    with pytest.raises(ValueError, match="invalid ledger bytes"):
        client.put("stage", b"right", 0)
    with pytest.raises(PermissionError):
        client.get("stage")
    with pytest.raises(TimeoutError):
        client.put("stage", b"right", 0)
    assert http.request.call_count == 4
