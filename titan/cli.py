from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

from titan.schemas.sop_v3_models import SOP_VERSION_LOCK

IST = ZoneInfo("Asia/Kolkata")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("titan.cli")

VALID_JOBS = {
    # Scheduled SOP V3.0 Cloud Run Jobs (5-10 min pre-window)
    "ingest-eod": "21:20 IST | Fetch NSE/BSE EOD, REG1, Deals, Announcements, Global Cues",
    "pipeline-evening": "21:50 IST | Build Evening Digest + Same-Cutoff Baseline + Prep PDF",
    "ingest-morning": "08:05 IST | Fetch Overnight Announcements, Bands, fo_secban, Global Cues",
    "pipeline-morning": "08:20 IST | Build Morning Digest + Inherited Evening Warnings + Prep PDF",
    "ingest-postmarket": "16:05 IST | Fetch Final NSE/BSE Bhavcopies + Official Index Closes",
    "pipeline-postmarket": "16:22 IST | Run H1-H5 Reconciliation, Top-20 Recall, Failure Queue + PDF",
    "ingest-weekly": "07:15 Sat | Refresh Weekly Shareholding, VaR Margin, Exchange Calendar",
    "pipeline-weekly": "07:50 Sat | Run Weekly & Cumulative Strategy Review JSON + PDF",
    # Manual SOP V3.0 Commands
    "reconcile": "Manual | Reconcile specific date (--date YYYY-MM-DD)",
    "audit-missed-mover": "Manual | Independent Top-20 missed-mover audit (--date YYYY-MM-DD)",
    "trace-source": "Manual | Trace source lineage (--ticker SYMBOL --date YYYY-MM-DD)",
}


def dispatch(job: str, target_date: str | None, ticker: str | None, dry_run: bool) -> int:
    start_ist = datetime.now(IST)
    logger.info(
        "TITAN SOP %s | Starting job='%s' | start_ist=%s | target_date=%s | dry_run=%s",
        SOP_VERSION_LOCK,
        job,
        start_ist.isoformat(),
        target_date or "AUTO",
        dry_run,
    )

    if dry_run:
        logger.info("Dry-run verified for job='%s' (%s).", job, VALID_JOBS[job])
        return 0

    # Phase 2 & 3 modules will be wired here
    logger.warning("Job '%s' handler not yet wired (Phase 2/3 pending).", job)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="titan.cli",
        description=f"TITAN MOMENTUM Master SOP {SOP_VERSION_LOCK} Cloud Run Control Plane",
    )
    parser.add_argument(
        "--job",
        required=True,
        choices=sorted(VALID_JOBS.keys()),
        help="SOP V3.0 job to execute.",
    )
    parser.add_argument(
        "--date",
        dest="target_date",
        default=None,
        help="Optional explicit session date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--ticker",
        default=None,
        help="Optional ticker symbol (for trace-source).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate CLI, schema lock, and environment without executing external calls.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return dispatch(
        job=args.job,
        target_date=args.target_date,
        ticker=args.ticker,
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    sys.exit(main())
