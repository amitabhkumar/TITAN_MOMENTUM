from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from titan.features.market_metrics import DailyOhlcvBar, compute_signal_day_metrics
from titan.pipeline import momentum
from titan.schemas.sop_v3_models import SecurityIdentifier


CUTOFF = datetime(2026, 12, 8, 17, tzinfo=timezone.utc)


def _bar(offset, close, volume=100):
    return DailyOhlcvBar(
        session_date=(date(2026, 9, 1) + timedelta(days=offset)).isoformat(),
        open=close, low=close - 1, high=close + 1, close=close, volume=volume,
    )


def _listing(close, volume=100, *, prior_count=50, verified=True):
    security = SecurityIdentifier(issuer_name="Sample", exchange="NSE", ticker="SAMPLE",
                                 isin="INE000A01001", series="EQ")
    prior = [_bar(i, 10) for i in range(prior_count)]
    return SimpleNamespace(signal=_bar(prior_count, close, volume), prior=prior, prev_close=10,
                           security=security, adjustment_verified=verified)


def _scan(monkeypatch, listing):
    history = SimpleNamespace(listings=[listing], signal_session=listing.signal.session_date,
                              sources=["example-eod-source.csv"], gaps=[])
    monkeypatch.setattr(momentum, "read_momentum_history", lambda staged, *, cutoff: history)
    return momentum.scan_momentum(None, cutoff=CUTOFF, observed_at=CUTOFF + timedelta(hours=1))


@pytest.mark.parametrize(("close", "flags"), [
    (12, {"breakout_20d", "breakout_50d", "ma50_cross_up"}),
    (8, {"breakdown_20d", "breakdown_50d", "ma50_cross_down"}),
])
def test_structural_signals_group_into_one_pending_event_despite_low_volume(monkeypatch, close, flags):
    listing = _listing(close, volume=80)
    scan, pending = _scan(monkeypatch, listing)
    assert scan.listings[0].rvol20 == 0.8
    assert scan.observed_at > scan.cutoff
    assert len(scan.observations) == len(pending) == 1
    observation = scan.observations[0]
    assert set(observation.triggers) == flags
    assert pending[0].event_id == observation.signal_id
    assert pending[0].lineage_id == observation.lineage_id
    assert pending[0].provenance.version_id == observation.version_id
    assert len({observation.signal_id, observation.lineage_id, observation.source_identity,
                observation.version_id}) == 4
    assert not hasattr(pending[0], "decision_id")
    assert pending[0].direction == "Pending"
    assert pending[0].public_time.startswith("N/A")
    assert scan.sources == ["example-eod-source.csv"]
    assert _scan(monkeypatch, listing)[1][0].event_id == pending[0].event_id


def test_volume_lead_is_price_independent_and_all_rvol_values_are_exposed(monkeypatch):
    listing = _listing(10, 101)
    scan, pending = _scan(monkeypatch, listing)
    assert scan.listings[0].rvol20 == 1.01
    assert scan.observations[0].triggers == ["volume_20d_high"]
    assert len(pending) == 1

    listing.signal = _bar(50, 10, 100)
    scan, pending = _scan(monkeypatch, listing)
    assert scan.listings[0].rvol20 == 1
    assert not pending
    assert scan.metric_counts["range50"] == 1
    assert scan.listings[0].ma50_cross == "none"


def test_close_at_prior_high_is_an_ma_cross_but_not_a_range_breakout(monkeypatch):
    scan, _ = _scan(monkeypatch, _listing(11))
    assert scan.listings[0].prior_high_50d == 11
    assert scan.observations[0].triggers == ["ma50_cross_up"]


def test_short_and_unverified_histories_do_not_claim_verified_leads(monkeypatch):
    short, pending = _scan(monkeypatch, _listing(12, 200, prior_count=19))
    assert short.listings[0].rvol20 is None and short.listings[0].ma50 is None
    assert short.metric_counts["volume20_high"] == 0 and not pending
    at_49, _ = _scan(monkeypatch, _listing(12, prior_count=49))
    assert at_49.metric_counts["ma50"] == 1 and at_49.metric_counts["ma50_cross"] == 0

    raw, pending = _scan(monkeypatch, _listing(12, 200, verified=False))
    row = raw.listings[0]
    assert row.breakout_50d is row.rvol20 is row.ma20 is row.ma50 is row.previous_close is None
    assert not row.returns and row.issues[0].status == "Quarantined"
    assert raw.provisional_metric_counts["rvol20"] == 1 and raw.metric_counts["rvol20"] == 0
    assert not raw.observations and not pending


def test_adjusted_breakdown_and_ma_use_comparable_prices_and_volume():
    listing = _listing(10, 100)
    # Same economic history split 2:1. Unadjusted closes incorrectly imply a breakdown.
    prior = [_bar(i, 20, volume=50).model_copy(update={"corporate_action_adj_factor": 0.5}) for i in range(50)]
    metrics = compute_signal_day_metrics(listing.signal, prior)
    assert metrics.rvol20 == 1 and metrics.ma50_incl_signal == 10
    assert metrics.prior_low_50d == 9.5 and metrics.prior_high_50d == 10.5
    assert metrics.breakdown_50d is False and metrics.ma50_cross == "none"


def test_unknown_adjustment_overrides_computed_values_in_export(monkeypatch):
    from titan.pipeline.research_metrics import metric_snapshot
    scan, _ = _scan(monkeypatch, _listing(12, 200))
    row = scan.listings[0].model_copy(update={"adjustment_status": "Unknown"})
    result = metric_snapshot(row, CUTOFF.isoformat(), None, None, "source")
    assert result["issues"][0]["status"] == "Quarantined"
    for key in ("return_1_pct", "ma20_inr", "ma50_inr", "breakout50", "rvol20"):
        assert result["values"][key] is None
