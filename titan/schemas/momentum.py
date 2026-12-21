"""Market-wide, point-in-time observations, separate from assessed decisions."""
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field


class MomentumEvidence(BaseModel):
    issuer_name: str
    exchange: Literal["NSE", "BSE"]
    ticker: str
    series: str
    isin: str
    signal_session: str
    prior_sessions: int
    history_start: str | None
    history_end: str | None
    adjustment_verified: bool
    close: float
    previous_close: float | None
    volume: int
    rvol20: float | None
    rvol20_status: str
    prior_max_volume_20d: int | None
    volume_20d_high: bool | None
    delivery_pct: float | None
    delivery_vs_20d_mean_ratio: float | None
    prior_high_20d: float | None
    prior_low_20d: float | None
    prior_high_50d: float | None
    prior_low_50d: float | None
    breakout_20d: bool | None
    breakdown_20d: bool | None
    breakout_50d: bool | None
    breakdown_50d: bool | None
    ma50: float | None
    previous_ma50: float | None
    ma50_cross: Literal["up", "down", "none"] | None


class MomentumObservation(BaseModel):
    signal_id: str
    triggers: list[str]
    evidence: MomentumEvidence


class MomentumScan(BaseModel):
    signal_session: str | None
    cutoff: datetime
    observed_at: datetime
    listing_count: int
    adjustment_verified_count: int
    max_history: int
    metric_counts: dict[str, int]
    provisional_metric_counts: dict[str, int]
    gaps: list[str]
    sources: list[str]
    observations: list[MomentumObservation]
    # The scan uses the full rows in memory. Freeze dated signals and a compact RVOL lookup.
    listings: list[MomentumEvidence] = Field(default_factory=list, exclude=True)
    verified_rvol20_by_listing: dict[str, float] = Field(default_factory=dict)
    validation: dict = Field(default_factory=dict)
