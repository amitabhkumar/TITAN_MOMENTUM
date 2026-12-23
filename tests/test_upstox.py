from datetime import datetime, timedelta
import gzip
import json
from types import SimpleNamespace as NS

import pytest

from titan.pipeline import upstox as u

T = datetime(2025, 3, 4, 12, 0, tzinfo=u.IST)
MS = int(T.timestamp() * 1000)
ISIN = "INE000A01012"
KEY = "NSE_EQ|" + ISIN
ACTIVE = dict(isin=ISIN, segment="NSE_EQ", instrument_key=KEY, trading_symbol="EXAMPLE",
              instrument_type="EQ", exchange_token="101")
Q = dict(timestamp=T.isoformat(), last_trade_time=str(MS), last_price=10,
         upper_circuit_limit=11, lower_circuit_limit=9, instrument_token=KEY, volume=100)


class Response:
    def __init__(self, obj, code=200):
        self.obj, self.status_code = obj, code

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def iter_content(self, _):
        if isinstance(self.obj, list):
            yield gzip.compress(json.dumps(self.obj).encode())
        else:
            yield json.dumps(dict(status="success", data=self.obj)).encode()


@pytest.fixture
def run(tmp_path, monkeypatch):
    mount = tmp_path / "secret"
    mount.write_text("synthetic")
    monkeypatch.setattr(u, "MOUNT", mount)
    monkeypatch.setattr(u, "now", lambda: T)
    report = NS(pending_items=[NS(pending_id="a", security=NS(exchange="NSE", ticker="EXAMPLE",
                                                              isin=ISIN, series="EQ"))])
    reg = dict(status="INDEXED", records=[dict(id="b", current="a")])
    ref = dict(master_snapshot=dict(isin=ISIN, symbol="EXAMPLE", series="EQ", instrument_id="101",
                                    price_range=dict(lower_inr="9", upper_inr="11.00")))
    index = dict(status="INDEXED", technical={"b": {"snapshot_sha": u.digest(ref)}},
                 signal="2025-03-03", target="2025-03-04", register_sha=u.digest(reg))
    replies = [Response([dict(ACTIVE, instrument_type="BE", exchange_token="100")]),
               Response([ACTIVE]), Response(dict(exchange="NSE", status="NORMAL_OPEN", last_updated=MS)),
               Response({"example": Q})]
    calls = []

    def get(self, url, **kwargs):
        calls.append((url, kwargs, self.trust_env))
        r = replies.pop(0)
        if isinstance(r, Exception):
            raise r
        return r

    monkeypatch.setattr(u.requests.Session, "get", get)

    def execute(evening=False):
        r = u.evidence(report, reg, index, tmp_path, evening,
                       NS(market_references={("EXAMPLE", "EQ"): ref}))
        assert r["retain_all_pending"] and not (r["access_clearance"] or r["forecast_credit"]
                                                or r["decisions_issued"])
        assert "synthetic" not in json.dumps(r)
        return r

    return NS(call=execute, calls=calls, replies=replies, reg=reg, report=report,
              index=index, path=tmp_path, mount=mount)


def test_bounded_get_and_checkpoint(run):
    r = run.call()
    assert r["status"] == "OBSERVED" and r["counts"] == {"TARGET_PRINT": 1}
    assert r["by_id"]["b"]["range_comparison"] == "MATCH"
    assert run.call() == dict(r, reused=True)
    assert len(run.calls) == 4
    for url, options, trust in run.calls:
        assert not trust and not options["allow_redirects"] and options["timeout"]
        assert ("Authorization" in options["headers"]) == url.startswith("https://api.upstox.com/v2/")
    assert run.calls[-1][1]["params"] == {"instrument_key": KEY}
    assert "synthetic" not in (run.path / "upstox_morning.json").read_text()


@pytest.mark.parametrize("problem", ["missing", "held", "modified", "past", "bad_checkpoint"])
def test_no_io(run, problem):
    if problem == "missing":
        run.mount.unlink()
    elif problem == "held":
        run.index["status"] = "HELD"
    elif problem == "modified":
        run.reg["records"][0]["id"] = "x"
    elif problem == "past":
        run.index["target"] = "2025-03-01"
    else:
        (run.path / "upstox_morning.json").write_text("{}")
    assert run.call()["status"] in ("NOT_CONFIGURED", "HELD")
    assert not run.calls


@pytest.mark.parametrize("error", [Response({}, 401), Response({}, 403), Response({}, 429),
                                   Response({}, 302), TimeoutError("synthetic"), Response("synthetic")])
def test_stop_once(run, error):
    run.replies[2] = error
    assert run.call()["status"] == "HELD"
    assert run.call()["reused"] and len(run.calls) == 3


@pytest.mark.parametrize("field,value,state", [("instrument_type", "ZZ", "LISTING_MISMATCH"),
                                               ("exchange_token", "999", "TOKEN_MISMATCH"),
                                               ("trading_symbol", "OTHER", "LISTING_MISMATCH")])
def test_wrong_listing(run, field, value, state):
    run.replies[1] = Response([{**ACTIVE, field: value}])
    assert run.call()["counts"] == {state: 1} and len(run.calls) == 3


def test_suspended(run):
    run.replies[0] = Response([ACTIVE])
    assert run.call()["counts"] == {"SUSPENSION_CONFLICT": 1}
    assert len(run.calls) == 3


def test_ambiguous_directory(run):
    run.replies[1] = Response([ACTIVE, ACTIVE])
    assert run.call()["counts"] == {"DIRECTORY_HOLD": 1}


@pytest.mark.parametrize("quotes", [{}, {"a": Q, "b": Q}])
def test_ambiguous_quote(run, quotes):
    run.replies[-1] = Response(quotes)
    assert run.call()["counts"] == {"MISSING_OR_DUPLICATE": 1}


def test_unexpected_key(run):
    run.replies[-1] = Response({"a": dict(Q, instrument_token="OTHER")})
    assert run.call()["reason"] == "UNEXPECTED_INSTRUMENT"


@pytest.mark.parametrize("patch,state", [({"last_price": 0}, "INVALID_QUOTE"),
                                         ({"last_price": True}, "INVALID_QUOTE"),
                                         ({"volume": 0}, "NO_CURRENT_PRINT"),
                                         ({"last_price": 12}, "OUTSIDE_RANGE"),
                                         ({"timestamp": "bad"}, "INVALID_QUOTE"),
                                         ({"last_trade_time": MS+2000}, "INVALID_QUOTE"),
                                         ({"last_trade_time": MS-86400000}, "NO_CURRENT_PRINT"),
                                         ({"last_price": 11}, "TARGET_PRINT")])
def test_quotes(run, patch, state):
    run.replies[-1] = Response({"x": {**Q, **patch}})
    assert run.call()["counts"] == {state: 1}


def test_stale_quote():
    assert u.observation(Q, T+timedelta(days=1), "2025-03-04", "2025-03-05")["state"] == "STALE"


def test_evening_signal_comparison(run):
    run.index.update(signal="2025-03-04", target="2025-03-05")
    run.replies[-1] = Response({"x": dict(Q, lower_circuit_limit=8.9)})
    r = run.call(True)
    assert r["counts"] == {"SIGNAL_PRINT": 1} and r["by_id"]["b"]["range_comparison"] == "DIFFERENCE"


def test_rejected_requests(run):
    reader = u.Reader([])
    for name, keys in [("invalid", []), ("quotes", [KEY, KEY]), ("quotes", ["bad"]), ("NSE", [KEY])]:
        with pytest.raises(u.Stop):
            reader.fetch(name, keys)
    assert not run.calls
