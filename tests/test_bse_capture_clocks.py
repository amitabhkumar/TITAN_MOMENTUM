"""Offline checks of the ordering of BSE response and retrieval events."""
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

from titan.ingest import bse_data as bse


class CaptureClockTests(TestCase):
    def collect(self, body):
        ctx = Mock()
        page = ctx.new_page.return_value
        page.locator.return_value.inner_text.return_value = "Report"
        page.evaluate.return_value = dict(title="Report", inputs=[], tables=[])
        handlers = {}
        page.on.side_effect = lambda key, handler: handlers.update({key: handler})
        response = Mock(url=bse.ROOT + "/sample", status=200,
                        headers={"content-type": "application/json"})
        response.request.method = "GET"
        clock = ["2025-01-02T16:02:10+05:30"]
        self.events = []

        def read():
            self.events.append("body")
            clock[0] = "2025-01-02T16:02:12+05:30"
            if isinstance(body, Exception):
                raise body
            return body

        def visit(*args, **kwargs):
            clock[0] = "2025-01-02T16:02:11+05:30"
            handlers["response"](response)
            clock[0] = "2025-01-02T16:02:13+05:30"
            return Mock(status=200)

        response.body.side_effect = read
        page.goto.side_effect = visit
        with TemporaryDirectory() as tmp, patch.object(bse, "now", side_effect=lambda: clock[0]), \
                patch.object(bse, "adapt"):
            result = bse.collect_one(ctx, "market_quotes", "2025-01-02", Path(tmp))
        self.assertEqual(self.events, ["body"])
        self.assertEqual(result["response_clock"], "RESPONSE_AND_BODY_V1")
        rec, = result["responses"]
        self.assertEqual(rec["response_observed_at"], "2025-01-02T16:02:11+05:30")
        return rec

    def test_body_completion_follows_observation(self):
        body = b'{"Table":[{"sample":42}]}'
        rec = self.collect(body)
        self.assertEqual(rec["retrieved_at"], "2025-01-02T16:02:12+05:30")
        self.assertEqual(rec["sha256"], sha256(body).hexdigest())

    def test_read_failure_has_no_completion_or_file(self):
        rec = self.collect(TimeoutError("body unavailable"))
        self.assertIn("body unavailable", rec["capture_error"])
        self.assertNotIn("retrieved_at", rec)
        self.assertNotIn("file", rec)
