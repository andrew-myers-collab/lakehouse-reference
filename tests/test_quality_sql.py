import sys
import unittest
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse import generate_orders as g  # noqa: E402
from lakehouse import quality as q  # noqa: E402
from lakehouse import transforms as t  # noqa: E402

BATCH1_TS = "2026-01-15T00:00:00Z"
BATCH2_TS = "2026-01-20T00:00:00Z"


def silver(**over):
    rec = {
        "order_id": "ORD-000001", "customer_id": "CUST-ACME-DIST", "sku": "DEMO-1001",
        "order_ts": "2026-01-02T10:00:00Z", "quantity": "3", "unit_price": "6.25",
        "status": "SHIPPED", "_ingested_at": "2026-01-03T00:00:00Z",
    }
    rec.update(over)
    return t.clean_order(rec)


def python_failures(rows, action):
    names = set(q.sql_rules(action))
    return [[n for n in q.failed_expectations(r) if n in names] for r in rows]


def clean(rows):
    return [t.clean_order(r) for r in rows if t.reject_reason(r) is None]


def batches():
    """Silver rows before expectations, built as demo.py builds them."""
    raw = g.generate(500, seed=7)
    late = g.generate_late_batch(raw, seed=11)
    b1 = [t.to_bronze(r, "orders.jsonl", BATCH1_TS) for r in raw]
    b2 = [t.to_bronze(r, "orders_batch2.jsonl", BATCH2_TS) for r in late]
    return clean(b1), clean(b2)


class SqlAgreementTests(unittest.TestCase):
    def check_all(self, rows):
        self.assertTrue(rows)
        for action in q.ACTIONS:
            self.assertEqual(q.sql_failures(rows, action), python_failures(rows, action), action)

    def test_batch1_agrees(self):
        self.check_all(batches()[0])

    def test_batch2_agrees_and_has_failures(self):
        rows = batches()[1]
        self.check_all(rows)
        self.assertTrue(any(q.sql_failures(rows, "drop")), "batch 2 has quarantine rows")
        self.assertTrue(any(q.sql_failures(rows, "warn")))

    def test_planted_wrong_sql_fails(self):
        rows = batches()[1]
        wrong = {"quantity_typical": "quantity <= 10"}
        got = q.sql_failures(rows, "warn", rules=wrong)
        self.assertNotEqual(got, python_failures(rows, "warn"))

    def test_unlisted_function_fails(self):
        with self.assertRaisesRegex(ValueError, "upper"):
            q.sql_failures([silver()], "warn", rules={"x": "upper(status) = 'SHIPPED'"})
        # A listed function works and is renamed for sqlite.
        rule = {"x": "to_timestamp(order_ts) <= to_timestamp(ingested_at)"}
        self.assertEqual(q.sql_failures([silver()], "drop", rules=rule), [[]])
        late = silver(order_ts="2026-02-01T00:00:00Z")
        self.assertEqual(q.sql_failures([late], "drop", rules=rule), [["x"]])

    def test_boundary_values(self):
        rows = [silver(quantity=str(n)) for n in (100, 101, 1000, 1001)]
        rows.append(silver(order_ts="2026-01-03T00:00:00Z"))         # equals ingest time
        rows.append(silver(order_ts="2026-01-03T00:00:00.000001Z"))  # one microsecond after
        rows.append(silver(unit_price="0.00"))
        neg = silver()
        neg["amount"] = Decimal("-0.01")
        rows.append(neg)
        off = silver()
        off["amount"] += Decimal("0.01")
        rows.append(off)
        rows.append(dict(silver(), ingested_at=None))
        self.check_all(rows)
        warn = q.sql_failures(rows, "warn")
        self.assertEqual(warn[:4], [[], ["quantity_typical"], ["quantity_typical"],
                                    ["quantity_typical"]])
        drop = q.sql_failures(rows, "drop")
        self.assertEqual(drop[3], ["quantity_within_limit"])
        self.assertEqual(drop[5], ["order_not_after_ingest"])
        fail = q.sql_failures(rows, "fail")
        self.assertEqual(fail[7], ["amount_not_negative", "amount_matches_price"])
        self.assertEqual(fail[8], ["amount_matches_price"])
        self.assertEqual(q.sql_failures([], "fail"), [])


if __name__ == "__main__":
    unittest.main()
