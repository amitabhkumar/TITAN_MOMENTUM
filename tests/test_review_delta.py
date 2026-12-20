from unittest import TestCase

from titan.pipeline.review_delta import apply_reviews

def at(day):
    return "2026-12-%02dT08:30:00+05:30" % day

class Delta(TestCase):
    def setUp(self):
        self.event = dict(event="e", listing="l", session="2026-12-18", state="pending", isin="isin",
            public=at(18), source_id="s", issuer="A", forecast_eligible=False, kind="Release",
            evidence='["a"]', late=False)
        self.document = dict(event="e", ref="P1", sha256="a"*64, page_count=1, received=at(20),
                             attachment="test.pdf", archive="test.zip")
        self.change = dict(self.event, **{k:v for k,v in self.document.items() if k!="event"})
        self.change.update(state="assessed", reviewed_IST=at(20), verified_fact="order",
            classification="Supply", read_scope="page 1", catalyst_id="test", late_evidence=True,
            direction="uncertain", mechanism="delivery", response="unknown", countercase="cost",
            unresolved="timing", materiality="unverified", surprise="unknown",
            anchors=[dict(page=1,quote="order")])

    def run_delta(self,*changes):
        return apply_reviews([self.event],[self.document],changes,cutoff=at(19),as_of=at(21),
                             page_text=lambda ref,n: "supply order")

    def test_preserves_parent_and_rebuilds_case(self):
        updated, receipts, cases = self.run_delta(self.change)
        self.assertEqual(self.event["state"], "pending")
        self.assertEqual(updated["e"]["state"], "assessed")
        self.assertIn(receipts["e"],updated["e"]["evidence"])
        self.assertEqual(len(cases),1)
        self.assertFalse(cases[0]["pending"])
        self.assertFalse(cases[0]["forecast_eligible"])

    def test_bad_input_prevents_batch(self):
        for change in (dict(reviewed_IST=at(18)),dict(reviewed_IST=at(22)),dict(countercase=""),
                       dict(isin="other"),dict(sha256="b"*64),dict(forecast_eligible=True),
                       dict(anchors=[dict(page=1,quote="unseen")]),dict(anchors=[]),
                       dict(state="routine"),dict(source_id="other"),dict(late_evidence=False)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.run_delta(dict(self.change,**change))
        with self.assertRaises(ValueError):
            self.run_delta(self.change,self.change)
        self.assertEqual(self.event["state"], "pending")

    def test_no_repeated_review(self):
        self.event["state"]="assessed"
        with self.assertRaises(ValueError):
            self.run_delta(self.change)

    def test_empty_delta_returns_no_changes(self):
        self.assertEqual(self.run_delta(),({},{},[]))
