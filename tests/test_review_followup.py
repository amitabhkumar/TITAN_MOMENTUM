"""Synthetic records only. No external clients or exchange requests."""
import json
from copy import deepcopy
from datetime import datetime, timedelta
from hashlib import sha256
from types import SimpleNamespace as Obj

import unittest

from titan.pipeline.review_followup import PREFIX, follow_up, load_questions

DAY = "2024-04-03"
AT = datetime.fromisoformat(DAY + "T10:15:00+05:30")
CODE = "INE000001999"


def example():
    return {"schema": 1, "scope": "OPEN_QUESTIONS_ONLY", "recorded_at": AT.isoformat(),
            "parent_sha256": "a" * 64, "count": 1, "questions": [
                {"id": "q", "ticker": "SYNTH", "isin": CODE, "source": "original",
                 "kind": "Settlement", "question": "Result?", "required": "Confirmation"}]}


class PrivateFiles:
    def __init__(self, data):
        self.body = json.dumps(data).encode()
        self.files = [{"id": "test", "modifiedTime": AT.isoformat(),
                       "name": PREFIX + sha256(self.body).hexdigest() + ".json"}]

    def ensure_folder(self, name):
        assert name == "processed"
        return name

    def list_files(self, folder):
        return self.files

    def download_bytes(self, file_id):
        assert file_id == "test"
        return self.body


def inputs():
    bar = Obj(session_date=DAY, close=12, volume=1200)
    row = Obj(symbol="SYNTH", series="SZ", bar=bar, session_date=DAY, prev_close=10,
              delivery_pct=0, validation=Obj(is_valid=True))
    bse = deepcopy(row)
    bse.scrip_code, bse.isin, bse.series = "111111", CODE, "MS"
    stage = Obj(nse_equity_rows=[row], bse_equity_rows=[bse], etf_symbols=set(),
                deal_listing_isins={(DAY, "SYNTH", "SZ"): {CODE}}, momentum_by_listing={})
    case = {"id": "a", "current": "a", "group": "Access only", "related": [], "identity_hold": False}
    data = {"review_register": {"status": "INDEXED", "records": [case], "review_count": 1},
            "run_metadata": {"price_session": {"expected": DAY}},
            "triage_summary": {"parent_research": {
                "status": "INTEGRATED", "assessments": {"a": {"disposition": "Assessed"}},
                "current_worklist": {"review_required": {"a": ["check access"]}}}},
            "incoming_evidence": {"bse_announcements": {"rows": []}},
            "evidence_tasks": {"status": "INDEXED", "ownership": {}}}
    return stage, data


def process(stage, data):
    cutoff = AT + timedelta(hours=1)
    return follow_up(data, stage, load_questions(PrivateFiles(example()), cutoff), cutoff)


class FollowUpTest(unittest.TestCase):
    def check_invalid_input(self, issue):
        d = example()
        if issue == "duplicate":
            d["questions"] *= 2
            d["count"] = 2
        if issue == "scope":
            d["scope"] = "DECISIONS"
        if issue == "quantity":
            d["count"] += 1
        if issue == "naive":
            d["recorded_at"] = DAY
        files = PrivateFiles(d)
        if issue == "conflict":
            files.files *= 2
        if issue == "digest":
            files.body += b" "
        cutoff = AT - timedelta(seconds=1) if issue == "late" else AT
        assert load_questions(files, cutoff)["status"] == "HELD"


    def test_reject_digest(self):
        self.check_invalid_input("digest")


    def test_reject_duplicate(self):
        self.check_invalid_input("duplicate")


    def test_reject_quantity(self):
        self.check_invalid_input("quantity")


    def test_reject_conflict(self):
        self.check_invalid_input("conflict")


    def test_reject_late(self):
        self.check_invalid_input("late")


    def test_reject_naive(self):
        self.check_invalid_input("naive")


    def test_reject_scope(self):
        self.check_invalid_input("scope")


    def test_leads_are_only_new_exact_unique_and_observed(self):
        stage, data = inputs()
        row = {"news_id": "lead", "isin": CODE, "symbol_match": "ISIN", "scrip_code": "111111",
               "exchange": "BSE", "news_dt": DAY + "T11:10:00"}
        data["incoming_evidence"]["bse_announcements"]["rows"] = [
            row, dict(row, news_id="original"), dict(row, news_id="duplicate"), dict(row, news_id="duplicate"),
            dict(row, news_id="later", news_dt=DAY + "T11:15:01"), dict(row, news_id="old", news_dt=AT.isoformat()),
            dict(row, news_id="loose", symbol_match="company_name"), dict(row, news_id="missing", isin="")]
        original = deepcopy(data)
        out = process(stage, data)
        history = out["review"]["history"]
        assert history["pending"] == 1 and history["new_notice_ids_by_question"] == {"q": ["lead"]}
        assert data == original and not out["access_clearance"] and not out["decisions_issued"]
        json.dumps(out, allow_nan=False)


    def test_cross_listing_no_double_count_or_grant(self):
        out = process(*inputs())
        assert out["review"]["current"]["by_check"] == {"access_only": ["a"]}
        routes = out["market"]["routes"]
        assert len(routes) == 9 and routes["7"]["status"] == "NO_VERIFIED_FEED"
        assert routes["1"]["unique_traded_isins"] == 1
        for venue in ("NSE", "BSE"):
            assert routes["1"]["by_venue"][venue]["breadth"] == {"up": 1}
        assert routes["3"]["delivery"] == {"NSE": 1, "BSE": 0}


    def test_independent_holds_and_prior_dispositions(self):
        stage, data = inputs()
        data["triage_summary"]["parent_research"]["status"] = "HELD"
        stage.deal_listing_isins.clear()
        stage.momentum_holds = {("BSE", "111111", "MS")}
        out = process(stage, data)
        assert out["review"]["current"]["by_check"] == {"technical_review": ["a"]}
        venues = out["market"]["routes"]["1"]["by_venue"]
        assert "unresolved_identity" in venues["NSE"]["exceptions"]
        assert "quarantine" in venues["BSE"]["exceptions"]
        data["review_register"]["status"] = "HELD"
        del data["run_metadata"]
        out = process(stage, data)
        assert out["market"]["status"] == out["review"]["current"]["status"] == "HELD"
        assert out["review"]["history"]["pending"] == 1


    def test_absent_price_and_duplicate(self):
        stage, data = inputs()
        stage.nse_equity_rows *= 2
        stage.bse_equity_rows[0].prev_close = None
        venues = process(stage, data)["market"]["routes"]["1"]["by_venue"]
        assert len(venues["NSE"]["exceptions"]["duplicate"]) == 2
        assert "reference_required" in venues["BSE"]["exceptions"]


    def test_same_name_is_not_settlement_evidence(self):
        stage, data = inputs()
        first = {"client": "Example", "ref": DAY + "/bulk_deals/1", "side": "BUY", "quantity": 10}
        second = dict(first, side="SELL", ref=DAY + "/bulk_deals/2")
        data["evidence_tasks"]["ownership"]["q"] = {"state": "HOLDINGS_REQUIRED", "legs": [first, second]}
        info = process(stage, data)["review"]["ownership"]
        assert info["records"]["q"]["clients"][0]["reported_difference"] == 0
        assert not info["position_verified"]
        second["ref"] = DAY + "/block_deals/1"
        info = process(stage, data)["review"]["ownership"]
        assert info["records"]["q"]["clients"][0]["reported_difference"] is None

    def test_cross_venue_and_mixed_date_holds(self):
        stage, data = inputs()
        buy = {"client": "Example", "ref": DAY + "/bulk_deals/1", "side": "BUY", "quantity": 20}
        sell = dict(buy, side="SELL", ref=DAY + "/BSE/bulk/1")
        data["evidence_tasks"]["ownership"]["q"] = {"state": "HOLDINGS_REQUIRED", "legs": [buy, sell]}
        own = process(stage, data)["review"]["ownership"]["records"]["q"]
        assert own["clients"][0]["overlap_review"] and own["clients"][0]["reported_difference"] is None
        sell["ref"] = "2024-04-02/BSE/bulk/1"
        own = process(stage, data)["review"]["ownership"]["records"]["q"]
        assert own["state"] == "SESSION_HOLD"

    def test_adjustment_and_bar_must_match(self):
        stage, data = inputs()
        key = ("NSE", "SYNTH", "SZ", CODE, DAY)
        ev = Obj(exchange="NSE", ticker="SYNTH", series="SZ", isin=CODE, signal_session=DAY,
                 close=12, volume=1200, previous_close=10, adjustment_verified=False,
                 rvol20=2.0, delivery_pct=10, ma50=11)
        stage.momentum_by_listing[key] = ev
        assert process(stage, data)["market"]["routes"]["2"]["adjusted_rvol20"]["NSE"] == 0
        ev.adjustment_verified = True
        assert process(stage, data)["market"]["routes"]["2"]["adjusted_rvol20"]["NSE"] == 1
        ev.volume += 1
        routes = process(stage, data)["market"]["routes"]
        assert "history_conflict" in routes["1"]["by_venue"]["NSE"]["exceptions"]
        assert routes["4"]["ma50"]["NSE"] == 0
