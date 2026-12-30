"""Synthetic startup and saved Cloud Run v1 exports. No cloud or Drive requests."""
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from unittest import TestCase

from titan.pipeline.execution_identity import startup_record, reconcile


class ExecutionIdentityTests(TestCase):
    def setUp(self):
        self.image = "sha256:" + "a"*64
        self.env = dict(CLOUD_RUN_JOB="titan-run-evening", CLOUD_RUN_EXECUTION="titan-run-evening-xy123",
                        CLOUD_RUN_TASK_INDEX="0", CLOUD_RUN_TASK_ATTEMPT="1",
                        TITAN_DECLARED_IMAGE_DIGEST=self.image, GOOGLE_CLOUD_PROJECT="private-project",
                        OTHER_SECRET="private-token")
        _, self.body = startup_record("run-evening", environ=self.env)
        self.when = datetime.fromisoformat(json.loads(self.body)["recorded_at"])
        self.run = {
            "metadata": {"name": self.env["CLOUD_RUN_EXECUTION"]},
            "status": {"startTime": (self.when - timedelta(seconds=2)).isoformat(),
                       "completionTime": (self.when + timedelta(minutes=1)).isoformat(), "failedCount": 1},
            "spec": {"template": {"spec": {"containers": [{"image": "private-project/test@" + self.image}]}}},
        }

    def compare(self, body=None, **changes):
        raw = json.dumps({"cloud": {"run": self.run}}).encode()
        body = self.body if body is None else body
        pins = dict(record_sha256=sha256(body).hexdigest(), export_sha256=sha256(raw).hexdigest())
        return reconcile(body, raw, **dict(pins, **changes))

    def test_daily_only_and_allowlist(self):
        self.assertIsNone(startup_record("run-weekly", environ=self.env))
        self.assertIsNone(startup_record("run-evening", environ={}))
        for suffix in ("morning", "evening", "postmarket"):
            job = "run-" + suffix
            env = dict(self.env, CLOUD_RUN_JOB="titan-"+job, CLOUD_RUN_EXECUTION="titan-"+job+"-ab123")
            before = datetime.now(timezone.utc)
            name, body = startup_record(job, environ=env)
            row = json.loads(body)
            self.assertTrue(before <= datetime.fromisoformat(row["recorded_at"]) <= datetime.now(timezone.utc))
            self.assertEqual(name, f"STARTUP-titan-{job}-ab123-0-1.json")
            self.assertNotIn(b"private-", body)
            self.assertFalse(row["execution_image_verified"])

    def test_missing_or_wrong_metadata(self):
        for key, value in (("CLOUD_RUN_TASK_INDEX","-1"), ("CLOUD_RUN_TASK_ATTEMPT",""),
                           ("CLOUD_RUN_JOB","titan-run-morning"), ("CLOUD_RUN_EXECUTION","../x"),
                           ("TITAN_DECLARED_IMAGE_DIGEST","latest")):
            with self.assertRaises(ValueError):
                startup_record("run-evening", environ=dict(self.env, **{key:value}))

    def test_export_required_even_with_a_declaration(self):
        with self.assertRaises(ValueError):
            reconcile(self.body, self.body, record_sha256=sha256(self.body).hexdigest(),
                      export_sha256=sha256(self.body).hexdigest())
        for field in ("record_sha256", "export_sha256"):
            with self.assertRaises(ValueError):
                self.compare(**{field: "0"*64})
        self.assertTrue(self.compare()["execution_image_verified"])
        self.assertFalse(json.loads(self.body)["execution_image_verified"])

    def test_export_can_supply_missing_digest_but_not_override_a_conflict(self):
        del self.env["TITAN_DECLARED_IMAGE_DIGEST"]
        _, body = startup_record("run-evening", environ=self.env)
        self.assertIsNone(json.loads(body)["declared_image_digest"])
        self.assertEqual(self.compare(body)["image_digest"], self.image)
        self.run["spec"]["template"]["spec"]["containers"][0]["image"] = "other@sha256:"+"b"*64
        with self.assertRaises(ValueError):
            self.compare()

    def test_foreign_or_out_of_window_export(self):
        self.run["metadata"]["name"] = "titan-run-evening-zzzzz"
        with self.assertRaises(ValueError):
            self.compare()
        self.run["metadata"]["name"] = self.env["CLOUD_RUN_EXECUTION"]
        self.run["status"]["completionTime"] = (self.when - timedelta(seconds=1)).isoformat()
        with self.assertRaises(ValueError):
            self.compare()

    def test_deployment_export_and_ambiguous_container_rejected(self):
        self.run["kind"] = "Job"
        with self.assertRaises(ValueError):
            self.compare()
        self.run["kind"] = "Execution"
        self.run["spec"]["template"]["spec"]["containers"] *= 2
        with self.assertRaises(ValueError):
            self.compare()
