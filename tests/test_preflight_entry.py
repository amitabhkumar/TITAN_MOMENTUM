"""The isolated execution must stop before any ordinary write or acknowledgement."""
from unittest.mock import patch

import pytest

from titan import cli
from titan.pipeline.execution_identity import ISOLATED_JOB


@pytest.mark.parametrize("settings", [
    {"CLOUD_RUN_JOB": ISOLATED_JOB}, {"TITAN_P0_ISOLATED": "1"},
    {"TITAN_P0_ISOLATED_SCOPE_SHA256": "a"*64},
    {"TITAN_P0_ISOLATED_DRIVE_PERMISSION_ID": "fixture"},
    {"CLOUD_RUN_JOB": "titan-run-evening"}, {"CLOUD_RUN_EXECUTION": "unknown-job-test"},
])
def test_cloud_acknowledgement_never_reads_transcript_or_builds_drive(settings):
    args = ["--job", "acknowledge-pdf", "--artifact-basename", "TITAN_V3.0_2026-03-02_EVENING_DISCOVERY_RUN123",
            "--frozen-sha256", "1"*64, "--response-id", "example", "--transcript", "example.json"]
    with patch.dict("os.environ", settings, clear=True), \
         patch("titan.render.chat_export.read_posted_response", side_effect=AssertionError) as transcript, \
         patch.object(cli.GDriveConfig, "from_env", side_effect=AssertionError) as drive:
        assert cli.main(args) == 1
        transcript.assert_not_called()
        drive.assert_not_called()


@pytest.mark.parametrize("command,cloud", [
    ("run-evening", "titan-cloned"), ("run-postmarket", "titan-run-evening"),
    ("ingest-eod", "titan-run-evening"), ("run-morning", "titan-run-evening-isolated"),
    ("run-evening", ""), ("run-evening", "titan-run-weekly")
])
def test_unrecognized_cloud_context_stays_closed_with_private_review_disabled(command, cloud):
    env = dict(CLOUD_RUN_JOB=cloud, CLOUD_RUN_EXECUTION="test-run", TITAN_P0_PRIVATE_REVIEW="0")
    with patch.dict("os.environ", env, clear=True), \
         patch.object(cli.GDriveConfig, "from_env", side_effect=AssertionError) as config:
        assert cli.main(["--job", command]) == 1
        config.assert_not_called()


@pytest.mark.parametrize("command", sorted(cli.SEQUENTIAL_JOBS))
def test_canonical_cloud_names_preserve_dry_run(command):
    with patch.dict("os.environ", dict(CLOUD_RUN_JOB="titan-" + command), clear=True):
        assert cli.main(["--job", command, "--dry-run"]) == 0
