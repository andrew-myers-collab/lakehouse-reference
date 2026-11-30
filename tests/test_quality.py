import sys
import unittest
from datetime import datetime
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse import quality as q  # noqa: E402
from lakehouse import transforms as t  # noqa: E402


def silver(**over):
    rec = {
        "order_id": "ORD-000001", "customer_id": "CUST-ACME-DIST", "sku": "DEMO-1001",
        "order_ts": "2026-01-02T10:00:00Z", "quantity": "3", "unit_price": "6.25",
        "status": "SHIPPED", "_ingested_at": "2026-01-03T00:00:00Z",
    }
    rec.update(over)
    return t.clean_order(rec)


class QualityTests(unittest.TestCase):
    def test_definitions_are_well_formed(self):
        names = [e.name for e in q.EXPECTATIONS]
        self.assertEqual(len(names), len(set(names)))
        for e in q.EXPECTATIONS:
            self.assertIn(e.action, q.ACTIONS)
            self.assertTrue(e.sql)

    def test_sql_rules_by_action(self):
        self.assertEqual(q.sql_rules("drop"), {
            "order_not_after_ingest": "order_ts <= ingested_at",
            "quantity_within_limit": "quantity <= 1000",
        })
        self.assertEqual(set(q.sql_rules("warn")), {"quantity_typical"})

    def test_clean_rows_pass(self):
        kept, quarantine, report = q.apply_expectations([silver(), silver(order_id="ORD-000002")])
        self.assertEqual((len(kept), len(quarantine)), (2, 0))
        self.assertTrue(all(e["failed"] == 0 for e in report["expectations"]))

    def test_drop_goes_to_quarantine_with_names(self):
        future = silver(order_ts="2026-01-09T00:00:00Z")
        huge = silver(order_id="ORD-000003", quantity="5000")
        kept, quarantine, report = q.apply_expectations([silver(), future, huge])
        self.assertEqual(len(kept), 1)
        self.assertEqual([x["failed"] for x in quarantine],
                         [["order_not_after_ingest"], ["quantity_within_limit", "quantity_typical"]])
        self.assertEqual(report["input_rows"], report["kept_rows"] + report["quarantined_rows"])

    def test_warn_keeps_row(self):
        kept, quarantine, report = q.apply_expectations([silver(quantity="250")])
        self.assertEqual((len(kept), len(quarantine)), (1, 0))
        warn = next(e for e in report["expectations"] if e["name"] == "quantity_typical")
        self.assertEqual((warn["failed"], warn["pass_rate"]), (1, 0.0))

    def test_fail_raises_with_report(self):
        bad = dict(silver(), amount=Decimal("1.00"))
        with self.assertRaises(q.ExpectationFailed) as ctx:
            q.apply_expectations([silver(), bad])
        self.assertEqual(ctx.exception.report["fail_level_rows"], 1)
        kept, quarantine, _ = q.apply_expectations([bad], raise_on_fail=False)
        self.assertEqual((len(kept), quarantine[0]["failed"]), (0, ["amount_matches_price"]))

    def test_naive_spark_timestamps(self):
        # Spark hands naive UTC datetimes to a Python UDF.
        row = dict(silver(), order_ts=datetime(2026, 1, 2, 10), ingested_at=datetime(2026, 1, 3))
        self.assertEqual(q.failed_expectations(row), [])
        row["order_ts"] = datetime(2026, 1, 4)
        self.assertEqual(q.failed_expectations(row), ["order_not_after_ingest"])

    def test_empty_input_and_format(self):
        _, _, report = q.apply_expectations([])
        self.assertEqual(report["expectations"][0]["pass_rate"], 1.0)
        lines = q.format_report(report)
        self.assertEqual(len(lines), len(q.EXPECTATIONS) + 2)


if __name__ == "__main__":
    unittest.main()
