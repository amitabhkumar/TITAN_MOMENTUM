from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pytest

from tests.pdf_storage import DriveLinkPdfStorage

import titan.cli as cli_mod
from titan.pipeline.staged_loader import StagedSessionData
from titan.pipeline.weekly import PreCutoffBaselineCandidate, build_same_cutoff_rvol20_baseline


class _FrozenEveningDateTime(dt.datetime):
    @classmethod
    def now(cls, tz=None):
        fixed = dt.datetime(2026, 12, 7, 20, 59, 0, tzinfo=cli_mod.IST)
        return fixed if tz is None else fixed.astimezone(tz)


@pytest.mark.parametrize(("rvol20", "existing"), [(3.8, False), (None, False), (None, True)])
def test_evening_pipeline_writes_next_session_baseline_only_with_measured_rvol(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rvol20: float | None, existing: bool,
) -> None:
    monkeypatch.setattr(cli_mod, "datetime", _FrozenEveningDateTime)

    def _fake_load_staged(*, staging_root: Path, ingest_job: str, session_date: str, **_cutoffs) -> StagedSessionData:
        sd = StagedSessionData(session_date=session_date, staging_dir=staging_root / ingest_job / session_date)
        if ingest_job == "ingest-eod":
            sd.loaded_sources.append("sec_bhavdata_full_07122026.csv")
        return sd

    monkeypatch.setattr(cli_mod, "load_staged_session_data", _fake_load_staged)
    monkeypatch.setattr(
        StagedSessionData,
        "build_baseline_candidates",
        lambda self: [
            PreCutoffBaselineCandidate(
                issuer_name="Win Co",
                exchange="NSE",
                ticker="WINCO",
                series="EQ",
                isin="INE701A01010",
                prior_return_pct=2.4,
                rvol20=rvol20,
            )
        ],
    )

    baseline_path = tmp_path / "staging/pipeline-evening/2026-12-07/same_cutoff_baseline.json"
    if existing:
        baseline_path.parent.mkdir(parents=True)
        baseline_path.write_text('{"baseline_id": "previously-frozen"}')
    rc = cli_mod._run_formal_pipeline_job(
        "pipeline-evening",
        "2026-12-07",
        watermark_ledger=cli_mod.WatermarkLedger(tmp_path / "ledger" / "watermarks.jsonl"),
        frozen_storage=cli_mod.LocalFilesystemStorage(tmp_path / "frozen"),
        pdf_storage=DriveLinkPdfStorage(tmp_path / "pdf"),
        outcome_ledger=cli_mod.OutcomeLedger(tmp_path / "ledger" / "outcomes.jsonl"),
        failure_ledger=cli_mod.FailureLedger(tmp_path / "ledger" / "failures.jsonl"),
        weekly_ledger=cli_mod.WeeklyReviewLedger(tmp_path / "ledger" / "weekly_reviews.jsonl"),
        staging_dir=tmp_path / "staging",
    )
    assert rc == 0

    if rvol20 is None:
        if existing:
            assert json.loads(baseline_path.read_text()) == {"baseline_id": "previously-frozen"}
        else:
            assert not baseline_path.exists()
        return
    payload = json.loads(baseline_path.read_text(encoding="utf-8"))
    assert payload["baseline_id"] == "BASE-RVOL20-2026-12-08"
    assert payload["session_date"] == "2026-12-08"


def test_baseline_guard_rejects_post_outcome_backfill() -> None:
    with pytest.raises(ValueError, match="SOP-19: Baseline must be created strictly before market open"):
        build_same_cutoff_rvol20_baseline(
            session_date="2026-12-07",
            cutoff_time_ist="2026-12-07T22:00:00+05:30",
            created_at_ist="2026-12-07T20:59:00+05:30",
            candidates=[
                PreCutoffBaselineCandidate(
                    issuer_name="Win Co",
                    exchange="NSE",
                    ticker="WINCO",
                    series="EQ",
                    isin="INE701A01010",
                    prior_return_pct=2.4,
                    rvol20=3.8,
                )
            ],
        )
