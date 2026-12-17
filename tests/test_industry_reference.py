"""Exchange provenance, cutoff, ambiguity, snapshot refresh, benchmark and peer isolation."""
from datetime import datetime, timedelta
from hashlib import sha256
import json
from types import SimpleNamespace as NS

import pytest

from titan.common import industry_reference as ref
from titan.common.industry import encode, resolve, MASTER
from titan.ingest import industry_watch as watch
from titan.ingest.industry_cache import previous
from titan.pipeline.issuer_context import benchmark, ADDITIONAL_SECTORS
from titan.pipeline.history_health import comparisons
from titan.pipeline.research_metrics import compare_peers


DAY = "2026-12-16"
NOW = datetime.fromisoformat(DAY+"T16:00:00+05:30")
A, B, C = "INE117A01022", "INE257A01026", "INE006Z01016"
CODE = "IN070205001"


def pin(r):
    r.update(count=len(r["rows"]), rows_sha256=sha256(encode(r["rows"])).hexdigest())
    return r


@pytest.fixture
def evidence(monkeypatch):
    path = ["IN07", "Industrials", "IN0702", "Capital Goods", "IN070205", "Equipment", CODE, "Parts"]
    taxonomy = {CODE: path}
    for target in (ref, watch):
        monkeypatch.setattr(target, "HIERARCHY", sha256(encode(taxonomy)).hexdigest())
    sheet = [["ABB\nABB Ltd", "Index", "Parts"]]
    digest = sha256((json.dumps(sheet, indent=1)+"\n").encode()).hexdigest()
    rows = {A: dict(state="Reference", basic_code=CODE, observed=NOW.isoformat(), symbol="ABB",
                    locator="market50#1", url=ref.SCREEN, source_sha256=digest),
            B: dict(state="Provisional", basic_code=CODE, observed=NOW.isoformat(), scrip="500103",
                    locator="8", url=ref.WATCH+"?page="+CODE, source_sha256="3"*64),
            C: dict(state="Conflict")}
    return pin(dict(rows=rows, sheets={"market50": sheet}, reports={"market50": digest},
                    version=1, taxonomy=taxonomy, available=NOW.isoformat()))


def test_reference_is_not_a_provisional_promotion(evidence):
    profiles = {B: dict(sector="Capital Goods"), C: dict(sector="Power")}
    blocked = []
    ref.merge(evidence, profiles, blocked, NOW)
    assert profiles[A]["industry"] == "Equipment" and profiles[A]["basic_code"] == CODE
    assert profiles[B] == {"sector": "Capital Goods"}
    assert blocked == [C] and C not in profiles


def test_stale_and_future(evidence):
    with pytest.raises(ValueError, match="Future"):
        ref.checked(evidence, NOW-timedelta(seconds=1))
    assert resolve(dict(reference=evidence, profiles={}), NOW+timedelta(days=91)) == ({}, [C])


@pytest.mark.parametrize("field,wrong", [("basic_code", "BAD"), ("locator", "market50#2"),
    ("source_sha256", "f"*64), ("url", ref.SCREEN+".invalid"), ("symbol", "DUMMY"),
    ("observed", "2026-12-16"), ("observed", (NOW+timedelta(days=1)).isoformat())])
def test_reject_corrupt_records_even_when_rehashed(evidence, field, wrong):
    evidence["rows"][A][field] = wrong
    with pytest.raises(ValueError):
        ref.checked(pin(evidence), NOW)


def test_duplicate_locator(evidence):
    evidence["rows"][B] = evidence["rows"][A]
    with pytest.raises(ValueError, match="Duplicate"):
        ref.checked(pin(evidence), NOW)


def test_cannot_relabel_bse_as_screener(evidence):
    evidence["rows"][B]["state"] = "Reference"
    with pytest.raises(ValueError):
        ref.checked(pin(evidence), NOW)


def test_provisional_disagreement_is_flagged(evidence):
    records, conflicts = {B:dict(sector="Power")}, []
    ref.merge(evidence, records, conflicts, NOW)
    assert B in conflicts and B not in records


def test_cold_seed_timing_and_integrity(tmp_path, evidence):
    obj = dict(version=1, session=DAY, last_attempt={}, gaps=[], profiles={}, reference=evidence)
    proof = dict(status="Partial", file=MASTER, completed=NOW.isoformat(), sha256=sha256(encode(obj)).hexdigest())
    folder = tmp_path/"staging"/"ingest-morning"/DAY
    seed = tmp_path/"issuer_reference"/"TITAN_Issuer_Reference.json"
    seed.parent.mkdir()
    seed.write_bytes(encode(dict(receipt=proof, snapshot=obj)))
    assert "reference" not in previous(folder,NOW-timedelta(minutes=1))[0]
    current, gaps = previous(folder,NOW)
    assert not gaps and current["reference"] == evidence
    obj["reference"]["sheets"]["market50"][0][2] = "Changed"
    proof["sha256"] = sha256(encode(obj)).hexdigest()
    seed.write_bytes(encode(dict(receipt=proof,snapshot=obj)))
    assert previous(folder,NOW)[1] == [["seed", "ValueError"]]


def security(group="P", isin=A):
    return dict(SCRIP_CD="500002", ISIN_NUMBER=isin, GROUP=group, Status="Active", Segment="Equity",
                scrip_id="ABB", Issuer_Name="ABB Ltd")


@pytest.mark.parametrize("group", ["TS","P","Y"])
def test_keep_identity_separate_from_ordinary_group(group):
    codes = watch.index_securities({DAY:[security(group)]})
    row = watch.lookup(codes,"500002",DAY)
    assert row["isin"] == A and not row["ordinary_group"] and row["gap"]


def test_reuse_and_future_listing():
    codes = watch.index_securities({"2026-12-15":[security()], DAY:[security("A", B)]})
    assert "isin" not in watch.lookup(codes,"500002","2026-12-14")
    assert watch.lookup(codes,"500002","2026-12-15")["isin"] == A
    assert "isin" not in watch.lookup(codes,"500002",DAY)


def test_watch_reconciliation(evidence):
    codes = watch.index_securities({DAY:[security("A")]})
    rows = [["500002", "ABB", "16 Dec 2026"]]
    batch = dict(rows=rows, rows_sha256=sha256(encode(rows)).hexdigest(), meta=dict(list_url=ref.WATCH+"?page="+CODE,
        label="Parts", heading="Parts", observed_by_ist=NOW.isoformat(),report_as_of_ist=NOW.isoformat(),expected_rows=1))
    found, = watch.reconcile([batch],codes,evidence["taxonomy"],NOW)
    assert found["state"] == "Provisional" and found["isin"] == A
    with pytest.raises(ValueError):
        watch.reconcile([batch,batch],codes,evidence["taxonomy"],NOW)
    rows[0][1] = "CHANGED"
    with pytest.raises(ValueError):
        watch.reconcile([batch],codes,evidence["taxonomy"],NOW)


def test_no_index_inference_without_close():
    for sector, name in ADDITIONAL_SECTORS.items():
        assert benchmark(dict(sector=sector), {}) is None
        assert benchmark(dict(sector=sector), {name.upper(): 100}) == name
    assert benchmark(dict(sector="Construction Materials"), {"NIFTY CEMENT": 99}) is None


@pytest.mark.parametrize("bad", [float("inf"), float("nan"), 0, -1])
def test_bad_index_cannot_create_excess(bad):
    sessions = list(range(21))
    data = NS(history_health={"sessions":sessions}, index_history={n:{"NIFTY 50":bad if n==0 else 10} for n in sessions})
    row = dict(sector=None, adjustment_status="Verified", values=dict(return_1_pct=1), comparisons=[])
    comparisons(data, [row])
    assert row["comparisons"] == []


def test_share_classes_not_independent_peers():
    ids = [A, A[:7]+"02020", B, B[:7]+"02020"]
    data = NS(industry_by_isin={i:"Parts" for i in ids}, history_health=dict(sessions=list(range(21))))
    sec = {i:NS(isin=i, identity_state="Verified", ticker=i, series="EQ") for i in ids}
    rows = {i:dict(sector="Capital Goods", adjustment_status="Verified", comparisons=[],
                   values=dict(return_1_pct=3)) for i in ids}
    compare_peers(data, rows, sec)
    assert all(len(r["comparisons"]) == 1 and r["comparisons"][0]["peer_listing_id"][:7] != i[:7]
               for i,r in rows.items())


def test_comma_variant_resolves_to_same_peer_without_modifying_source(evidence):
    path = evidence["taxonomy"][CODE]
    path[5], path[7] = "Tools, Equipment", "Parts, Accessories"
    original = dict(macro="Industrials", sector="Capital Goods", industry="Tools Equipment",
                    basic_industry="Parts Accessories", observed=NOW.isoformat())
    records = {B:original, A:dict(original, industry=path[5], basic_industry=path[7])}
    ref._align_peer_labels(evidence["taxonomy"], records, set())
    assert records[A] == records[B]
    assert records[B]["basic_code"] == CODE
    assert original["basic_industry"] == "Parts Accessories" and "basic_code" not in original
    data = NS(classifications=records, industry_by_isin={i:r["basic_industry"] for i,r in records.items()},
              history_health=dict(sessions=list(range(21))))
    sec = {i:NS(isin=i, identity_state="Verified", ticker=i, series="EQ") for i in records}
    rows = {i:dict(sector="Capital Goods", adjustment_status="Verified", comparisons=[],
                   values=dict(return_1_pct=v)) for i,v in [(A,5), (B,3)]}
    compare_peers(data, rows, sec)
    assert rows[A]["comparisons"][0]["returns"][0]["excess_pp"] == 2


def test_peer_spelling_does_not_promote_partial_or_cross_industries(evidence):
    partial = dict(macro="Industrials", sector="Capital Goods", industry="Equipment")
    other = dict(partial, industry="Unrelated", basic_industry="Parts")
    records = {A:partial, B:other}
    ref._align_peer_labels(evidence["taxonomy"], records, set())
    assert records == {A:partial, B:other}
    assert "basic_industry" not in records[A] and "basic_code" not in records[B]


def test_peer_spelling_keeps_conflicting_codes_blocked(evidence):
    records = {B:dict(macro="Industrials", sector="Capital Goods", industry="Equipment",
                      basic_industry="Parts", basic_code="IN070205002")}
    blocked = []
    ref.merge(evidence, records, blocked, NOW)
    assert B in blocked and B not in records


def test_ambiguous_peer_taxonomy_fails_closed(evidence):
    tax = evidence["taxonomy"]
    tax["IN070205002"] = tax[CODE][:-2]+["IN070205002","Parts,"]
    with pytest.raises(ValueError, match="Ambiguous industry path"):
        ref._align_peer_labels(tax, {}, set())
