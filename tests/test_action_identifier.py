"""A name alone cannot transfer an adjustment or join two price histories."""
import unittest
from collections import defaultdict
from datetime import date
from types import SimpleNamespace

from titan.pipeline.momentum_history import _reconcile_actions


class TestEventIdentity(unittest.TestCase):
    def bind(self, old="INE669C01028", new="INE669C01036", factor=.5,
             purpose="Bonus 1:1", active=False, collide=False, other=False):
        day = date(2026, 11, 30)
        actions = defaultdict(list)
        actions[old].append((day, factor))
        if collide:
            actions[new].append((day, factor))
        daily = {("NSE", "TECHM", "EQ", new)}
        if other:
            daily.add(("NSE", "TECHM", "EQ", "INE123A01018"))
        result = SimpleNamespace(gaps=[], sources=[])
        _reconcile_actions(actions, {"TECHM": [(old, day, factor, purpose)]},
                           daily, {new, old} if active else {new}, result)
        self.assertEqual(actions[old][0], (day, factor))
        return [x[1] for x in actions[new]]

    def test_bonus_from_predecessor(self):
        self.assertEqual(self.bind(), [.5])
        self.assertEqual(self.bind(purpose="Bonus 3:2", factor=.4), [.4])

    def test_current_isin_once(self):
        self.assertEqual(self.bind(old="INE669C01036"), [.5])

    def test_ambiguous_or_live_predecessor(self):
        self.assertEqual(self.bind(active=True), [None])
        self.assertEqual(self.bind(other=True), [None])

    def test_colliding_event_blocks_transition(self):
        self.assertIn(None, self.bind(collide=True))

    def test_never_transfer_by_symbol_alone(self):
        self.assertEqual(self.bind(old="INE123A01018"), [None])
        self.assertEqual(self.bind(old="INE669C02018"), [None])

    def test_no_estimated_or_mixed_events(self):
        for purpose in ("Bonus NCRPS 1:1", "Bonus 1:1 and rights", "Bonus 3:2",
                        "Special Dividend", "Rights 1:1", "Face Value Split"):
            self.assertEqual(self.bind(purpose=purpose), [None])
