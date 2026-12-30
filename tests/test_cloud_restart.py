"""Two fresh interpreters share only serialized synthetic object bytes."""
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

import pytest

from test_cloud_ledger import ENV, MemoryGCS, NOW, URI
from test_preliminary import case
from titan import cli
from titan.pipeline import cloud_ledger, preliminary
from titan.pipeline.stage_ledger import reserve_daily


def _process(action, path):
    store = MemoryGCS()
    drive, body, now = case.__wrapped__()

    def deliver():
        return preliminary.checkpointed_commit(drive, body, clock=lambda: now,
                                                ledger_path=URI, with_index=True)

    with patch.object(cloud_ledger, "GCS", return_value=store):
        if action == "seal":
            reserve_daily("run-evening", NOW)
            ref = deliver()
            assert ref["status"] == "PRELIMINARY" and len(drive.files) == 3
            path.write_text(json.dumps({
                "ref": ref,
                "files": {k: v.hex() for k, v in drive.files.items()},
                "objects": {k: (g, raw.hex()) for k, (g, raw) in store.objects.items()},
            }))
            return

        snapshot = json.loads(path.read_text())
        drive.files = {k: bytes.fromhex(h) for k, h in snapshot["files"].items()}
        store.objects = {k: (g, bytes.fromhex(h)) for k, (g, h) in snapshot["objects"].items()}
        files, objects = drive.files.copy(), store.objects.copy()
        now += timedelta(minutes=1)
        with patch.object(store, "put", side_effect=AssertionError) as put, \
                patch.object(drive, "create_bytes", side_effect=AssertionError) as create, \
                patch.object(drive, "ensure_folder", side_effect=AssertionError) as folder:
            # A new execution must stop at its daily reservation, before any ingestion.
            with patch.object(cli, "datetime", wraps=datetime) as stamp, \
                    patch.object(cli.GDriveConfig, "from_env"), \
                    patch.object(cli, "build_drive_service", side_effect=AssertionError) as service, \
                    patch.object(cli, "_run_ingest_job", side_effect=AssertionError) as ingest, \
                    patch.object(store, "get", wraps=store.get) as get:
                stamp.now.return_value = now
                assert cli.dispatch("run-evening", None, None, False) == 1
                get.assert_called_once_with("sessions/2026-03-02.json")
                service.assert_not_called()
                ingest.assert_not_called()

            # An independent verifier can still read the saved delivery exactly.
            assert deliver() == snapshot["ref"]
            assert files == drive.files and objects == store.objects
            receipt = snapshot["ref"]["receipt_id"]
            del drive.files[receipt]
            with pytest.raises(ValueError):
                deliver()
            assert drive.files == {k: v for k, v in files.items() if k != receipt}
            assert store.objects == objects
            for write in (put, create, folder):
                write.assert_not_called()


def test_cloud_checkpoint_reopens_read_only_in_distinct_processes(tmp_path):
    root = Path(__file__).resolve().parents[1]
    path = tmp_path / "synthetic.json"
    runtime = {k: os.environ[k] for k in ("PATH", "LD_LIBRARY_PATH", "LANG") if k in os.environ}
    env = dict(runtime, **ENV, PYTHONPATH=str(root), TITAN_P0_PRIVATE_REVIEW="1",
               TITAN_P0_CONTROL_FOLDER_ID="fake-selection", TITAN_P0_WITHDRAWALS_ID="fake-withdrawals")
    for action, execution in (("seal", "one"), ("verify", "two")):
        env["CLOUD_RUN_EXECUTION"] = "titan-run-evening-" + execution
        subprocess.run([sys.executable, "-B", __file__, action, str(path)],
                       cwd=root, env=env, check=True, timeout=30)


if __name__ == "__main__":
    _process(sys.argv[1], Path(sys.argv[2]))
