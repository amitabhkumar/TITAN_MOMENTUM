"""Archive locality cannot change watch class, priority, network order or the saved plan."""
from copy import deepcopy
from types import SimpleNamespace
from unittest import TestCase

from titan.ingest.filing_archive import _group_stored, _watch_class, prioritized, request_key


def sample(labels):
    rows, index, urls = [], {}, {}
    for i, label in enumerate(labels):
        url = f"https://example.invalid/{i}.pdf"
        row = dict(news=str(i), code="111111", url=url, attachment=f"{i}.pdf", subject="Meeting", tier=1)
        rows.append(row)
        if label:
            key = request_key(row)
            link = dict(details=dict(prior=True), row=dict(url=url))
            index[key] = (link, {"id": label}, {"id": label}, "sample")
            urls[url] = key
    return rows, SimpleNamespace(by_key=index, supplement=SimpleNamespace(bad=set(), legacy=set(), urls=urls))


class StoredPackOrder(TestCase):
    def test_live_slots_fixed_and_plan_unchanged(self):
        rows, originals = sample(["A", None, "B", None, "C", "A", None, "B", "A"])
        before = deepcopy(rows)
        output = _group_stored(rows, None, originals, {})
        self.assertEqual(rows, before)
        self.assertEqual([x["news"] for x in output], ["0", "1", "5", "3", "8", "2", "6", "7", "4"])
        self.assertEqual([output[n] for n in (1, 3, 6)], [rows[n] for n in (1, 3, 6)])
        self.assertCountEqual(map(id, output), map(id, rows))

    def test_no_crossing_priorities(self):
        rows, originals = sample("ABCABCABCABC")
        watch = {"111111"}
        for n in (0, 1, 2, 3):
            rows[n]["subject"] = "Settlement"
        for n in (5, 7, 9, 11):
            rows[n]["tier"] = 2
        before = prioritized(rows, watch)
        self.assertEqual([_watch_class(x, watch) for x in before], [0]*4 + [1]*8)
        output = _group_stored(before, watch, originals, {})
        self.assertEqual([(_watch_class(x, watch), x["tier"]) for x in before],
                         [(_watch_class(x, watch), x["tier"]) for x in output])
        self.assertEqual([x["news"] for x in output[:4]], ["0", "3", "1", "2"])

    def test_held_legacy_and_shared_sources_stay_in_place(self):
        rows, originals = sample("ABACABACAB")
        originals.supplement.bad.add(request_key(rows[1]))
        originals.supplement.legacy.add(request_key(rows[2]))
        originals.by_key[request_key(rows[3])] = None
        originals.by_key[request_key(rows[4])][0]["details"]["prior"] = False
        rows[6]["url"] = rows[5]["url"]
        output = _group_stored(rows, {}, originals, {rows[7]["url"]: "saved"})
        for n in range(1, 8):
            self.assertIs(output[n], rows[n])
        self.assertEqual(_group_stored(rows, {}, None, {}), rows)
