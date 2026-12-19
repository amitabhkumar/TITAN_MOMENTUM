"""22 self-contained tests plus two replays using the private, unpacked fixture bundle.

Set TITAN_IDENTITY_FIXTURES to the bundle root for the acceptance run.
"""
import csv
import hashlib
import io
import json
import os
import re
from dataclasses import replace
from datetime import date
from decimal import Decimal, localcontext
from pathlib import Path

import pytest

from titan.common.identity import (
    NseDeal, bse_disclosure, candidate_id, decision_id, listing_id, nse_deals,
    technical_signal,
)

DAY = "2026-12-14"
NOTICE = {"SCRIP_CD": 500285, "NEWSID": "a1", "HEADLINE": "Order received"}
DEAL = NseDeal(DAY, "bulk_deals", "ABC", "Client", "BUY", "6,94,348", "250.84")
LISTING = listing_id("NSE", "INE0QB701013", "ST")


def test_v1_source_vector_and_separate_namespaces():
    item = bse_disclosure(NOTICE)
    assert item.source_identity == "87cc06e81575419bd2499425fb9e6a7378af7c0e8fd87cf5fa0c1b2ba9a28cb5"
    keys = {item.source_identity, item.lineage_id, item.event_id, item.version_id}
    assert len(keys) == 4 and all(re.fullmatch("[a-f0-9]{64}", key) for key in keys)


def test_pagination_run_time_and_enrichment_are_not_revisions():
    changed = dict(NOTICE, RN=47, TotalPageCnt=12, run_id="new", retrieved_at="later",
                   isin="enriched", ticker="NEW")
    assert bse_disclosure(dict(reversed(changed.items()))) == bse_disclosure(NOTICE)


def test_unresolved_disclosure_preserves_code_without_inventing_security():
    row = dict(NOTICE, SCRIP_CD="000285")
    item = bse_disclosure(row)
    assert item.scrip_code == "000285"
    assert {"isin", "segment", "series", "decision_id"}.isdisjoint(vars(item))
    assert set(row) == set(NOTICE)
    assert listing_id("BSE", "000285", None) != listing_id("BSE", "000285", "A")


def test_bse_requires_both_original_identifiers():
    for field in ("SCRIP_CD", "NEWSID"):
        for value in ("", None, False):
            with pytest.raises(ValueError):
                bse_disclosure({**NOTICE, field: value})
    assert bse_disclosure(NOTICE).event_id != bse_disclosure(dict(NOTICE, SCRIP_CD=500286)).event_id


def test_same_news_id_revision_is_idempotent():
    original = bse_disclosure(NOTICE)
    correction = dict(NOTICE, HEADLINE="Order cancelled")
    amended = bse_disclosure(correction, parent=original)
    assert amended.event_id == original.event_id
    assert amended.version_id != original.version_id
    assert amended.supersedes_version_id == original.version_id
    assert bse_disclosure(correction, parent=amended) == amended


def test_new_news_id_needs_an_explicit_link():
    original = bse_disclosure(NOTICE)
    row = dict(NOTICE, NEWSID="a2")
    assert bse_disclosure(row).lineage_id != original.lineage_id
    amended = bse_disclosure(row, parent=original)
    assert amended.source_identity != original.source_identity
    assert amended.lineage_id == original.lineage_id and amended.event_id == original.event_id
    assert amended.supersedes_version_id == original.version_id


def test_distinct_premises_share_lineage_only():
    first = bse_disclosure(NOTICE, part="order")
    second = bse_disclosure(NOTICE, part="funding", parent=first, distinct=True)
    assert first.lineage_id == second.lineage_id and first.event_id != second.event_id
    assert second.supersedes_version_id is None
    with pytest.raises(ValueError):
        bse_disclosure(dict(NOTICE, SCRIP_CD=500286), parent=first)


def test_different_attachment_bytes_change_version():
    first, second = [bse_disclosure(NOTICE, body_sha256=c * 64) for c in "ab"]
    assert first.event_id == second.event_id and first.version_id != second.version_id
    with pytest.raises(ValueError):
        bse_disclosure(NOTICE, body_sha256="unverified")


def test_venue_series_and_null_series_are_distinct():
    assert len({listing_id("BSE", "500285", "A"), listing_id("NSE", "500285", "A"),
                listing_id("BSE", 500285, "B"), listing_id("BSE", 500285, None)}) == 4
    assert listing_id("bse", "500285", "a") == listing_id("BSE", 500285, "A")
    with pytest.raises(ValueError):
        listing_id("NSE", "NSE:ABC", "EQ")


def test_all_deal_fields_participate_in_identity():
    changes = dict(trade_date="2026-12-15", deal_type="block", symbol="DEF",
                   client_name="Other", side="SELL", quantity=8, trade_price="250.85",
                   source_record="official-key")
    rows = [DEAL] + [replace(DEAL, **{k: v}) for k, v in changes.items()]
    assert len({nse_deals([row])[0].event_id for row in rows}) == len(rows)


def test_exact_nse_price_and_indian_grouping():
    equivalent = replace(DEAL, quantity=694348, trade_price=Decimal("250.8400"),
                         trade_date=date(2026, 12, 14), deal_type="BULK")
    with localcontext() as ctx:
        ctx.prec = 3
        assert nse_deals([DEAL]) == nse_deals([equivalent])
        precise = replace(DEAL, trade_price="250.84000000000000001")
        assert nse_deals([DEAL]) != nse_deals([precise])


def test_invalid_quantities_or_prices_fail_closed():
    for value in (0, -1, True, 1.5, "NaN", "Infinity", "1,2,3", Decimal("NaN")):
        for field in ("quantity", "trade_price"):
            with pytest.raises((ValueError, TypeError)):
                nse_deals([replace(DEAL, **{field: value})])
    with pytest.raises(ValueError):
        nse_deals([replace(DEAL, quantity="2.1")])


def test_reorder_and_insert_unrelated_deal():
    rows = [DEAL, replace(DEAL, side="SELL"), replace(DEAL, security_name="Other")]
    before = nse_deals(rows)
    assert nse_deals(reversed(rows)) == before[::-1]
    assert nse_deals([replace(DEAL, symbol="Z"), *rows])[1:] == before


def test_indistinguishable_deals_keep_stable_multiplicity():
    other = replace(DEAL, remarks="corrected")
    first = nse_deals([DEAL, other, DEAL])
    assert len({item.event_id for item in first}) == 3
    assert set(first) == set(nse_deals([other, DEAL, DEAL]))
    assert first[0] == nse_deals([DEAL])[0]


def test_official_deal_record_distinguishes_executions_and_replays():
    a, b = [replace(DEAL, source_record=key) for key in ("01", "1")]
    first, second, repeated = nse_deals([a, b, a])
    assert first == repeated and first.event_id != second.event_id
    assert not hasattr(first, "direction")


def test_bad_deal_keys_are_not_guessed():
    for key, value in dict(side="?", deal_type="unknown", trade_date="2026-02-30",
                           symbol=" ", client_name="", source_record="").items():
        with pytest.raises(ValueError):
            nse_deals([replace(DEAL, **{key: value})])


def test_technical_observation_is_scoped_to_listing_session_and_family():
    args = (["volume"], {"volume": 1})
    items = [technical_signal(LISTING, DAY, *args),
             technical_signal(LISTING, "2026-12-15", *args),
             technical_signal(listing_id("NSE", "INE0QB701013", "EQ"), DAY, *args),
             technical_signal(LISTING, DAY, *args, family="delivery")]
    assert len({item.event_id for item in items}) == len(items)


def test_triggers_are_versioned_evidence():
    a = technical_signal(LISTING, DAY, ["volume", "breakout"], {"close": "9"})
    assert a == technical_signal(LISTING, DAY, ["breakout", "volume", "volume"], {"close": "9"})
    for b in (technical_signal(LISTING, DAY, ["volume"], {"close": "9"}),
              technical_signal(LISTING, DAY, ["volume", "breakout"], {"close": "10"})):
        assert a.event_id == b.event_id and a.version_id != b.version_id


def test_canonical_unicode_and_mapping_order_preserve_types():
    def signal(values):
        return technical_signal(LISTING, DAY, ["volume"], values)
    assert signal({"a": ["é"], "b": 2}) == signal({"b": 2, "a": ["e\u0301"]})
    assert signal({"a": 1}) != signal({"a": "1"})
    with pytest.raises(ValueError):
        signal({"é": 1, "e\u0301": 2})
    with pytest.raises(TypeError):
        signal({"a": 0.1})


def test_bad_signal_keys_fail_closed():
    with pytest.raises(ValueError):
        technical_signal(LISTING, "2026-12-14T16:00", ["volume"], {})
    with pytest.raises(ValueError):
        technical_signal(LISTING, DAY, [], {})


def test_candidate_links_are_set_based_and_case_specific():
    events = [bse_disclosure(NOTICE).event_id, nse_deals([DEAL])[0].event_id]
    key = candidate_id(LISTING, events, "order")
    assert key == candidate_id(LISTING, events[::-1] + events, "order")
    assert key != candidate_id(LISTING, events, "funding")
    with pytest.raises(ValueError):
        candidate_id(LISTING, [], "order")


def test_only_reviewed_cases_get_ledger_scoped_decisions():
    event = bse_disclosure(NOTICE)
    candidate = candidate_id(LISTING, [event.event_id], "order")
    keys = {decision_id(ledger, candidate, thesis) for ledger in ("eve", "am")
            for thesis in ("order", "margin")}
    assert len(keys) == 4 and not hasattr(event, "decision_id")
    with pytest.raises(ValueError):
        decision_id("eve", candidate, "")


@pytest.fixture(scope="module")
def frozen():
    root = os.environ.get("TITAN_IDENTITY_FIXTURES")
    if not root:
        pytest.skip("Private replay requires TITAN_IDENTITY_FIXTURES")
    root = Path(root)
    manifest = (root / "TITAN_Phase_3_fixture_SHA256SUMS.txt").read_text().splitlines()
    assert len(manifest) == 14
    for line in manifest:
        digest, name = line.split("  ", 1)
        assert hashlib.sha256((root / name).read_bytes()).hexdigest() == digest
    return root


def _inputs(root, window):
    evidence = root / "evidence"
    steps = json.loads((evidence / f"ingest_summary_{window}.json").read_bytes())["steps"]
    return evidence, steps


def test_frozen_bse_486_shared_events_and_versions(frozen):
    def capture(window, size):
        evidence, steps = _inputs(frozen, window)
        raw = (evidence / f"bse_announcements_{window}.json").read_bytes()
        files = steps["bse_data"]["manifest"]["datasets"][0]["exports"][0]["files"]
        assert hashlib.sha256(raw).hexdigest() == next(f["sha256"] for f in files if f["file"] == "announcements.json")
        rows = json.loads(raw)
        items = {(r["SCRIP_CD"], r["NEWSID"]): bse_disclosure(r) for r in rows}
        assert len({x.event_id for x in items.values()}) == len(items) == len(rows) == size
        assert items == {(r["SCRIP_CD"], r["NEWSID"]): bse_disclosure(r) for r in reversed(json.loads(raw))}
        return items

    evening = capture("14_evening", 1401)
    morning = capture("15_morning", 509)
    shared = evening.keys() & morning.keys()
    assert len(shared) == 486 and all(evening[key] == morning[key] for key in shared)
    news = {news_id for _, news_id in shared}
    for window in ("14-evening", "15-morning"):
        report, = (frozen / "fixtures" / window).glob("*RUN*-[0-9]*[0-9].json")
        data = json.loads(report.read_bytes())
        pending, routine = [{r["source_record_id"] for r in data[k]} & news
                            for k in ("pending_items", "routine_items")]
        assert (len(pending), len(routine)) == (477, 9)
        assert pending.isdisjoint(routine) and pending | routine == news


def test_frozen_nse_192_shared_events_and_versions(frozen):
    def capture(window, reverse):
        evidence, steps = _inputs(frozen, window)
        items = {}
        for record in steps["nse_deals"]["manifest"]["datasets"]:
            kind = record["dataset"]
            raw = (evidence / f"{kind}_14122026.csv").read_bytes()
            assert hashlib.sha256(raw).hexdigest() == record["sha256"]
            rows = list(csv.reader(io.StringIO(raw.decode("utf-8-sig"))))[1:]
            assert len(rows) == record["rows"] == {"bulk_deals": 187, "block_deals": 5}[kind]
            assert record["requested_date"] == DAY and all(r[0] == "14-DEC-2026" for r in rows)
            if reverse:
                rows.reverse()
            deals = [NseDeal(DAY, kind, r[1], r[3], r[4], r[5], r[6], security_name=r[2], remarks=r[7])
                     for r in rows]
            items.update(zip(deals, nse_deals(deals), strict=True))
        assert len({x.event_id for x in items.values()}) == len(items) == 192
        return items

    assert capture("14_evening", False) == capture("15_morning", True)
