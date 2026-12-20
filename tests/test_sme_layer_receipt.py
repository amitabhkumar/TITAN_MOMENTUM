from types import SimpleNamespace
from unittest.mock import patch

import pytest

from titan.pipeline import route8_state as state
from titan.pipeline.digest_exporter import _review_history


def test_weekly_excludes_unsupported_performance():
    row = {"session_date": "2026-12-18", "top20_gainers_headline": "0/20", "missed_movers_count": 40}
    out, = _review_history([row], set())
    assert out["missed_movers_count"] is None and out["top20_gainers_headline"] == "N/A"
    assert out["archived_displays"]["missed_movers_count"] == 40 and row["missed_movers_count"] == 40
    assert _review_history([out], set()) == [out]
    assert _review_history([row], {row["session_date"]})[0]["top20_gainers_headline"] == "0/20"


@pytest.mark.parametrize("problem", ["missing", "wrong_parent", "overlap", "late", "altered", "valid"])
def test_dated_append_only_layer(tmp_path, problem):
    path = ["A", "One", "AB", "Two", "ABC", "Three", "ABCD", "Four"]
    ref = dict(rows={"old": dict(accepted_for_research=True, basic_code="ABCD")}, paths={"ABCD": path},
               snapshot="2026-12-18", scope="research", evidence_recorded_IST="2026-12-18T23:00:00+05:30")
    stage = tmp_path / "staging" / "ingest-eod" / "2026-12-18"
    folder = tmp_path / "processed"
    folder.mkdir()

    def save(name, doc):
        raw = state.encode(doc)
        (folder / name).write_bytes(raw)
        return state.digest(raw)

    base = save(state.REFERENCE, ref)
    def add(key, day):
        t = f"2026-12-{day}T08:00:00+05:30"
        return dict(rows={key: dict(path=path, observed=t)}, prepared=t, reference=base)
    parent = save(state.ADDITIONS, add("prior", 19))
    child = add("old" if problem == "overlap" else "new", 21 if problem == "late" else 20)
    receipt = save(state.SME, dict(child, parent="other" if problem == "wrong_parent" else parent))
    if problem == "missing":
        (folder / state.ADDITIONS).unlink()
    if problem == "altered":
        (folder / state.SME).write_bytes(b"{}")
    data = SimpleNamespace(staging_dir=stage)
    with patch.multiple(state, REFERENCE_SHA=base, ADDITIONS_SHA=parent, SME_SHA=receipt):
        state.load_reference(data, state.stamp("2026-12-20T09:00:00+05:30"))
    assert data.route8_ref["old"] == path
    assert ("prior" in data.route8_ref) == (problem != "missing")
    assert ("new" in data.route8_ref) == (problem == "valid")
    assert bool(data.route8_errors) == (problem != "valid")
