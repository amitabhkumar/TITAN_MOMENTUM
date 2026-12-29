"""Synthetic tests for as-of notice corrections. No browser or external requests."""
from datetime import datetime
from unittest import TestCase
from unittest.mock import Mock, patch

from titan.pipeline import corrected_notices as n


def clock(minute):
    return f"2025-02-20T17:{minute:02d}:00+05:30"


def source(i):
    return dict(version=n.EXTENSION if i else n.VERSION, collector_sha256="c"*64,
                receipt_id=f"receipt{i}", receipt_sha256=str(i)*64, folder_id=f"folder{i}",
                observed=n.stamp(clock(10+i*10)), file_id=f"id{i}", sha256=str(4+i)*64,
                execution=f"synthetic{i}", recorded=clock(9+i*10))


def rows(keys):
    return {k: dict(news_id=k, observed_at=clock(3), page_sha256="a"*64,
                    material_sha256="d"*64, subject="fictional") for k in keys}


class LinkedEvidence(TestCase):
    def run_chain(self, batches, statuses, start=11):
        def raw(_, folders, pin):
            i = int(pin["file_id"][-1])
            return dict(start=clock(1 if not i else start+10*(i-1)), status=statuses[i]), bytes([i]), {}

        def observations(_, data, times):
            i = data[0]
            return batches[i], [len(batches[i])], n.stamp(clock(4+10*i)), []

        head = dict(source(len(batches)-1), preceding=[source(i) for i in range(len(batches)-1)])
        with patch.object(n, "original", side_effect=raw), patch.object(n, "unpack", side_effect=lambda b, _: b), \
                patch.object(n, "observations", side_effect=observations):
            return n.reconcile_sources(None, [], head)

    def test_exact_addition_and_original_time(self):
        fresh = rows("ab")
        fresh["a"]["observed_at"] = clock(15)
        result = self.run_chain([rows("a"), fresh], ["INCOMPLETE", n.GOOD])
        self.assertEqual(result[1]["a"]["first_observed_in_chain"], clock(3))
        self.assertEqual(result[1]["a"]["observed_at"], clock(15))
        self.assertEqual([x["added"] for x in result[-1]], [1, 1])

    def test_missing_or_changed_prior_item_holds(self):
        for altered in (rows("bc"), dict(rows("ab"), a=dict(rows("a")["a"], subject="edit")),
                        dict(rows("ab"), a=dict(rows("a")["a"], material_sha256="f"*64))):
            with self.assertRaises(n.Hold):
                self.run_chain([rows("a"), altered], ["INCOMPLETE", n.GOOD])

    def test_reused_capture_or_regression(self):
        with self.assertRaises(n.Hold):
            self.run_chain([rows("a"), rows("ab")], ["INCOMPLETE", n.GOOD], start=9)
        for a, b in ((n.GOOD, "INCOMPLETE"), ("INCOMPLETE", "INCOMPLETE")):
            with self.assertRaises(n.Hold):
                self.run_chain([rows("a"), rows("a")], [a, b])

    def test_complete_report_may_confirm_identical_inventory(self):
        result = self.run_chain([rows("a"), rows("a")], ["INCOMPLETE", n.GOOD])
        self.assertEqual(result[-1][-1]["retained"], 1)
        self.assertEqual(result[-1][-1]["added"], 0)

    def test_pointer_identity_and_date(self):
        def pin(i, parent, **overrides):
            d = source(i)
            p = {k:d[k] for k in n.ORIGINAL}
            p.update(n.FLAGS, version=d["version"], day=clock(0)[:10],
                     recorded=d["recorded"], supersedes=parent)
            p.update(overrides)
            raw = n.json.dumps(p, sort_keys=True).encode()
            return dict(id=d["file_id"], name=n.PREFIX+n.digest(raw)+".json",
                        body=raw, createdTime=d["observed"].isoformat())

        def check(items, minute=30):
            client = Mock()
            client.list_files.return_value = items
            with patch.object(n, "read", side_effect=lambda a,b,c,d,e:(c["body"], n.stamp(c["createdTime"]))):
                return n.revision(client, "processed", clock(0)[:10], datetime.fromisoformat(clock(minute)))

        first = pin(0, None)
        key = n.digest(first["body"])
        second = pin(1, key)
        self.assertEqual(check([second, first])["preceding"][0]["sha256"], key)
        self.assertEqual(check([first, second], 15)["sha256"], key)
        for bad in ([second], [pin(1, None)], [first, pin(1, key, version=n.VERSION)],
                    [first, pin(1, key, receipt_id=source(0)["receipt_id"])],
                    [first, second, pin(2, key)]):
            with self.assertRaises(ValueError):
                check(bad)
