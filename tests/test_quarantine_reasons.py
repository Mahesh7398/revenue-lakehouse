import unittest

from lakehouse.generate import generate
from lakehouse.pipeline import SCHEMA, session, transform


class QuarantineTests(unittest.TestCase):

    def test_rejection_reasons(self):
        spark = session()

        try:
            original = generate(20)[0][0]

            events = [
                dict(original),
                dict(original, event_id="bad-amount", amount_cents=-50),
                dict(original, event_id="bad-region", region="INVALID"),
                dict(original, event_id="bad-date", order_date="2025-02-31"),
                dict(original, event_id="bad-id", order_id="")
            ]

            raw = spark.createDataFrame(events, SCHEMA)
            state, rejected, gold = transform(raw)

            reasons = {
                row.event_id: row.rejection_reason
                for row in rejected.collect()
            }

            self.assertEqual(reasons, {
                "bad-amount": "INVALID_AMOUNT",
                "bad-region": "INVALID_REGION",
                "bad-date": "INVALID_DATE",
                "bad-id": "MISSING_ORDER_ID"
            })

            self.assertEqual(state.count(), 1)

        finally:
            spark.stop()
