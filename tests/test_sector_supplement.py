from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

from titan.common.industry import encode
from titan.ingest.sector_closes import FILE, seal, include

NOW = datetime.fromisoformat("2026-12-17T09:00:00+05:30")
SESSIONS = ["2026-12-14", "2026-12-11", "2026-12-10", "2026-12-09"]
NAME = "NIFTY POWER"


def packet():
    return dict(name=NAME, observed=NOW.isoformat(), closes=list(zip(SESSIONS, ["8007.04", "7974.97",
                "7950.00", "7976.11"])), **{"from": SESSIONS[-1], "to": SESSIONS[0]})


def replay(tmp_path, pack, cutoff=NOW, old=7950.0):
    path = tmp_path / FILE
    path.write_bytes(encode(pack))
    receipts = {d: {"indices": {"gap": "Missing"} if d == SESSIONS[1] else {"sha256": "0"*64}}
                for d in SESSIONS}
    health = dict(sessions=SESSIONS, receipts=receipts, core_files_verified=False)
    data = SimpleNamespace(index_history={SESSIONS[2]:{NAME:old},SESSIONS[0]:{"NIFTY 50":100.0}},
                           history_health=health)
    include(data, path, cutoff)
    assert health["core_files_verified"] is False
    assert SESSIONS[1] not in data.index_history and NAME not in data.index_history.get(SESSIONS[3], {})
    assert data.index_history[SESSIONS[0]]["NIFTY 50"] == 100.0
    return data


def test_fills_only_missing_cell_with_receipt(tmp_path):
    data = replay(tmp_path, seal([packet()], NOW))
    receipt = data.history_health["receipts"][SESSIONS[0]]["sector_closes"][NAME]
    assert receipt["close"] == data.index_history[SESSIONS[0]][NAME] == 8007.04
    assert receipt["sha256"] == seal([packet()], NOW)["sha256"]
    assert "Nifty Power" in data.history_health["sector_close_gaps"][SESSIONS[1]]
    assert "Nifty Power" not in data.history_health["sector_close_gaps"][SESSIONS[0]]


@pytest.mark.parametrize("case", ["early", "tamper", "zero", "duplicate", "bad_date", "late",
                                 "total_return", "no_overlap", "cross_window", "revision"])
def test_disagreement_and_unsupported_cells_never_fill(tmp_path, case):
    w = packet()
    if case == "zero":
        w["closes"][0] = SESSIONS[0], "0.00"
    if case == "duplicate":
        w["closes"].append(w["closes"][0])
    if case == "bad_date":
        w["from"] = SESSIONS[1]
    if case == "late":
        w["observed"] = (NOW+timedelta(minutes=1)).isoformat()
    if case == "total_return":
        w["name"] += " TRI"
    if case == "no_overlap":
        w["closes"] = w["closes"][:1]
    windows = [w]
    if case == "cross_window":
        windows.append({**w, "from":SESSIONS[0], "closes":[(SESSIONS[0],"8007.03")]})
    pack = seal(windows, NOW)
    if case == "tamper":
        pack["packet"]["windows"][0]["closes"][0] = SESSIONS[0], "1.00"
    old = 7949.99 if case == "revision" else 7950.0
    d = replay(tmp_path, pack, NOW-timedelta(seconds=1) if case=="early" else NOW, old)
    assert d.index_history[SESSIONS[2]][NAME] == old
    assert NAME not in d.index_history[SESSIONS[0]]
    report = d.history_health["sector_supplement"]
    assert report.get("gap") or NAME in report["withheld"]
