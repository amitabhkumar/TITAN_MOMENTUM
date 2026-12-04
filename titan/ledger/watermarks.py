from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable, Iterable, TypeVar
from zoneinfo import ZoneInfo

from titan.schemas.sop_v3_models import RouteStatus, SourceWatermark

IST = ZoneInfo("Asia/Kolkata")
DEFAULT_LEDGER_PATH = Path("data_local/ledger/watermarks.jsonl")

T = TypeVar("T")


class WatermarkLedger:
    """SOP-03: Append-only per-source watermark ledger with fail-closed timestamp retention."""

    def __init__(self, ledger_path: Path = DEFAULT_LEDGER_PATH) -> None:
        self.ledger_path = ledger_path
        self.ledger_path.parent.mkdir(parents=True, exist_ok=True)

    def load_latest_by_source(self) -> dict[str, SourceWatermark]:
        """Replay append-only ledger to retrieve the latest watermark state per source."""
        latest: dict[str, SourceWatermark] = {}
        if not self.ledger_path.exists():
            return latest

        with self.ledger_path.open("r", encoding="utf-8") as f:
            for line_num, raw_line in enumerate(f, start=1):
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    record = SourceWatermark.model_validate_json(line)
                    latest[record.source_name] = record
                except Exception as exc:
                    raise ValueError(
                        f"SOP-03: Corrupt watermark ledger record at {self.ledger_path}:{line_num}: {exc}"
                    ) from exc
        return latest

    def get_resume_window_start(
        self,
        source_name: str,
        *,
        overlap_minutes: int = 30,
        default_lookback_hours: int = 24,
        reference_now_ist: datetime | None = None,
    ) -> datetime:
        """Compute overlapping lookback start timestamp from last_successful_coverage."""
        now_ist = reference_now_ist or datetime.now(IST)
        latest = self.load_latest_by_source().get(source_name)

        if latest is None or latest.last_successful_coverage in ("", "NONE"):
            return now_ist - timedelta(hours=default_lookback_hours)

        last_ok_dt = datetime.fromisoformat(latest.last_successful_coverage)
        if last_ok_dt.tzinfo is None:
            last_ok_dt = last_ok_dt.replace(tzinfo=IST)
        return last_ok_dt - timedelta(minutes=max(0, overlap_minutes))

    def record_attempt(
        self,
        source_name: str,
        *,
        status: RouteStatus,
        new_covered_through_ist: str | None = None,
        overlap_minutes: int = 30,
        deduplicated_items: int = 0,
        attempted_at_ist: str | None = None,
    ) -> SourceWatermark:
        """
        SOP-03: Append watermark attempt.
        - Done -> advances last_successful_coverage to new_covered_through_ist (never backwards).
        - Partial / Unavailable -> strictly retains prior last_successful_coverage.
        """
        now_iso = attempted_at_ist or datetime.now(IST).isoformat()
        prior = self.load_latest_by_source().get(source_name)
        prior_coverage = prior.last_successful_coverage if prior else "NONE"

        if status == RouteStatus.DONE:
            if not new_covered_through_ist:
                raise ValueError(
                    f"SOP-03: Source '{source_name}' marked Done requires new_covered_through_ist."
                )
            if prior_coverage != "NONE":
                prev_dt = datetime.fromisoformat(prior_coverage)
                new_dt = datetime.fromisoformat(new_covered_through_ist)
                effective_coverage = (
                    new_covered_through_ist if new_dt >= prev_dt else prior_coverage
                )
            else:
                effective_coverage = new_covered_through_ist
        else:
            # Fail-closed SOP-03 rule: never advance watermark on Partial or Unavailable
            effective_coverage = prior_coverage

        entry = SourceWatermark(
            source_name=source_name,
            last_successful_coverage=effective_coverage,
            attempted_at=now_iso,
            status=status,
            overlap_minutes=overlap_minutes,
            deduplicated_items=deduplicated_items,
        )

        with self.ledger_path.open("a", encoding="utf-8") as f:
            f.write(entry.model_dump_json() + "\n")

        return entry


def deduplicate_records(
    records: Iterable[T],
    key_fn: Callable[[T], str],
) -> tuple[list[T], int]:
    """Deduplicate overlapping lookback items while preserving order. Returns (unique_list, dup_count)."""
    seen: set[str] = set()
    unique: list[T] = []
    duplicates = 0

    for item in records:
        key = key_fn(item)
        if key in seen:
            duplicates += 1
            continue
        seen.add(key)
        unique.append(item)

    return unique, duplicates
