"""Check the isolated inventory against actual producer paths, using no live services."""
from datetime import datetime
from unittest.mock import Mock, patch

from titan.ingest import bse_bhavcopy
from titan.pipeline.isolated_folders import evening_paths
from titan.storage.gdrive import GoogleDriveStateSync


def test_bhavcopy_calendar_receipt_is_preprovisioned_even_on_denial(tmp_path):
    clock = datetime.fromisoformat("2026-04-07T20:45:00+05:30")
    day = clock.date().isoformat()
    staging = tmp_path / "staging"
    output = staging / "ingest-eod" / day / "bse_bhavcopy"

    # Exercise real calendar dispatch, directory creation and manifest writing.
    with patch("playwright.sync_api.sync_playwright") as playwright:
        browser = playwright.return_value.__enter__.return_value.chromium.launch.return_value
        page = browser.new_context.return_value.new_page.return_value
        page.goto.return_value.status = 403
        page.locator.return_value.inner_text.return_value = "Access denied"
        bse_bhavcopy.run_bse_bhavcopy_ingest(now_ist=clock, output_dir=output)
        page.goto.assert_called_once()
    receipt = output / "calendar" / "manifest.json"
    assert receipt.is_file()

    # Let the actual Drive staging planner resolve the relative destinations.
    client = Mock()
    sync = GoogleDriveStateSync(client, staging_dir=staging, ledger_dir=tmp_path / "ledger")
    with patch("titan.storage.gdrive.publish_eod_session"), patch.object(sync, "_push_staging") as push:
        sync.sync_up(retention_days=0)
    assert receipt in [path for _, path in push.call_args.args[0]]
    requested = {tuple(call.args[0]) for call in client.ensure_path.call_args_list}
    assert receipt.parent.relative_to(tmp_path).parts in requested
    planned = {path[:n] for path in evening_paths(day) for n in range(1, len(path) + 1)}
    assert requested <= planned


def test_only_session_staging_paths_change_across_evening_runs():
    today, tomorrow = "2026-04-07", "2026-04-08"
    first, second = (set(evening_paths(day)) for day in (today, tomorrow))
    shared = first & second
    assert shared and all(path[0] != "staging" for path in shared)
    assert all(path[0] == "staging" and path[2] == today for path in first - shared)
    assert {path[:2] + (tomorrow,) + path[3:] for path in first - shared} == second - shared
    assert all(not part.startswith("/") and part not in ("", ".", "..") for path in first for part in path)
