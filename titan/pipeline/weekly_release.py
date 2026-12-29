"""Weekly evidence controls. A frozen report alone is never proof of public issuance."""
from collections import Counter
from datetime import date, datetime, timedelta
import json
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


def coverage(saturday, records, unknown=()):
    """Audit the seven preceding calendar days, including weekend discovery.

    Count scheduled review slots separately from files. Multiple attempts are
    visible and never silently resolved by picking the best or the latest one.
    """
    from titan.common.calendar_gate import MODE_CUTOFF_TIMES
    from titan.schemas.sop_v3_models import JsonFreezeState, RunMode
    end = date.fromisoformat(saturday)
    unknown = set(unknown)
    slots = []
    for lag in range(7, 0, -1):
        day = end - timedelta(days=lag)
        modes = [RunMode.EVENING_DISCOVERY]
        if day.weekday() < 5:
            modes.extend([RunMode.MORNING_SCAN, RunMode.POST_MARKET_REVIEW])
        elif day.weekday() == 5:
            modes.append(RunMode.WEEKLY_REVIEW)
        for mode in modes:
            prefix = f"TITAN_V3.0_{day}_{mode.value}_"
            matches = [r for r in records if r.artifact_basename.startswith(prefix)]
            state = "NO_VERIFIED_RECORD" if not matches else "AMBIGUOUS"
            cutoff = datetime.fromisoformat(f"{day}T{MODE_CUTOFF_TIMES[mode]}")
            if len(matches) == 1:
                r = matches[0]
                state = "UNVERIFIED"
                if (r.artifact_basename not in unknown and r.json_state == JsonFreezeState.VERIFIED
                        and r.durably_frozen and r.json_file_id and r.json_sha256):
                    try:
                        t = datetime.fromisoformat(r.verified_at_ist)
                        if t.utcoffset() is not None and t.astimezone(IST).date() >= day:
                            state = "FROZEN_BY_CUTOFF" if t <= cutoff else "FROZEN_LATE"
                    except (ValueError, TypeError):
                        pass
            slots.append(dict(day=str(day), mode=mode.value, cutoff=cutoff.isoformat(),
                              state=state, attempts=[r.artifact_basename for r in matches]))
    return dict(slots=slots, counts=dict(Counter(x["state"] for x in slots)),
                scope="Freeze timing only. Research completion and response delivery require separate receipts.",
                forecast_credit=False, trade_clearance=False)


def release(sync, job, day, started, scheduled, ok):
    """Retain a failed attempted review without advancing the last good input."""
    from titan.pipeline.publication_sync import NAMES, commit
    from titan.pipeline.withheld_review import preserve
    sync.sync_up()
    staged = getattr(sync, "_daily_snapshot", None)
    sync._daily_snapshot = None
    if not ok:
        preserve(sync, staged, job, day, started, scheduled, "WEEKLY_UPSTREAM")
        return
    if not scheduled and day != started.astimezone(IST).date().isoformat():
        # Historical replays are archive-only, even when the paired stages pass.
        return 0
    if staged is None:
        raise ValueError("Missing validated weekly snapshot")
    parent, raw = staged
    try:
        doc = json.loads(raw[NAMES[1]])
        run = doc["run_metadata"]
        review = doc["weekly_review"]
        if not (run["mode"] == "WEEKLY_REVIEW" and run["session_date"] == day
                and review["review_date_saturday"] == day and review["review_run_id"] == run["run_id"]
                and len(review["six_weekly_questions"]) == 6
                and (not scheduled or (
                    started.astimezone(IST).date().isoformat() == day and started.astimezone(IST).weekday() == 5
                    and started <= datetime.fromisoformat(review["generated_at_ist"])
                    <= datetime.fromisoformat(run["completion_time_ist"])
                    <= datetime.fromisoformat(doc["generated_at_ist"]) <= datetime.now(IST)))):
            raise ValueError("Foreign, stale or incomplete weekly review")
        return commit(sync.client, parent, raw, sync._publication_versions)
    except Exception:
        preserve(sync, staged, job, day, started, scheduled, "WEEKLY_PUBLICATION_UNCONFIRMED")
        raise
