import unittest
from lakehouse.contract import reference, valid
from lakehouse.generate import generate

class ContractTests(unittest.TestCase):
    def test_changes_and_replay(self):
        first, second = generate(100)
        live, gold, rejected = reference(first+second)
        self.assertEqual(len(live), 99)
        self.assertEqual(rejected, 1)
        self.assertEqual(sum(v[1] for v in gold.values()), 99)
        state = {e["order_id"]: e for e in live}
        self.assertEqual(state["O0000000"]["amount_cents"], 5000)
        self.assertEqual(state["O0000002"]["amount_cents"], 8000)
        self.assertNotIn("O0000001", state)
        self.assertEqual(reference(first+second+first)[1], gold)
    def test_validation(self):
        a = generate(4)[0][0]
        for change in [{"amount_cents":-1},{"order_date":"2025-02-31"},{"op":"UNKNOWN"},
                       {"region":None},{"version":0},{"order_id":""}]:
            self.assertFalse(valid(dict(a, **change)))
    def test_order_independence(self):
        a,b = generate(30)
        self.assertEqual(reference(a+b)[1], reference(list(reversed(a+b)))[1])
