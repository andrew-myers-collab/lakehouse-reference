import sys
import unittest
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse import transforms as t  # noqa: E402


def raw(**over):
    row = {
        "order_id": "ORD-000001", "customer_id": "CUST-ACME-DIST", "sku": "DEMO-1001",
        "order_ts": "2026-01-02T10:00:00Z", "quantity": "3", "unit_price": "6.25",
        "status": "SHIPPED", "_ingested_at": "2026-01-03T00:00:00Z",
    }
    row.update(over)
    return row


class BronzeTests(unittest.TestCase):
    def test_adds_metadata_and_keeps_input(self):
        src = {"order_id": ""}
        out = t.to_bronze(src, "f.jsonl", "2026-01-01T00:00:00Z")
        self.assertEqual(out["_source_file"], "f.jsonl")
        self.assertEqual(out["order_id"], "")
        self.assertNotIn("_source_file", src)


class CleanOrderTests(unittest.TestCase):
    def test_types_and_amount(self):
        row = t.clean_order(raw())
        self.assertEqual(row["quantity"], 3)
        self.assertEqual(row["unit_price"], Decimal("6.25"))
        self.assertEqual(row["amount"], Decimal("18.75"))
        self.assertEqual(row["order_date"], date(2026, 1, 2))
        self.assertEqual(row["order_ts"].tzinfo, timezone.utc)
        self.assertEqual(set(row), set(t.SILVER_FIELDS))

    def test_normalizes_case_and_space(self):
        row = t.clean_order(raw(status="  shipped ", customer_id=" cust-acme-dist"))
        self.assertEqual(row["status"], "SHIPPED")
        self.assertEqual(row["customer_id"], "CUST-ACME-DIST")

    def test_converts_offset_to_utc(self):
        row = t.clean_order(raw(order_ts="2026-01-02T23:30:00-05:00"))
        self.assertEqual(row["order_ts"], datetime(2026, 1, 3, 4, 30, tzinfo=timezone.utc))
        self.assertEqual(row["order_date"], date(2026, 1, 3))

    def test_rounds_price_half_up(self):
        self.assertEqual(t.clean_order(raw(unit_price="1.005"))["unit_price"], Decimal("1.01"))

    def test_reject_reasons(self):
        cases = {
            "missing order_id": raw(order_id="  "),
            "missing customer_id": raw(customer_id=None),
            "missing sku": raw(sku=""),
            "bad order_ts": raw(order_ts="2026-13-45T99:00:00"),
            "bad quantity": raw(quantity="two"),
            "quantity not positive": raw(quantity="-1"),
            "bad unit_price": raw(unit_price="N/A"),
            "unknown status": raw(status="LOST_IN_SPACE"),
        }
        for reason, rec in cases.items():
            with self.subTest(reason=reason):
                self.assertEqual(t.reject_reason(rec), reason)
                self.assertIsNone(t.clean_order(rec))

    def test_rejects_negative_and_nan_price(self):
        self.assertEqual(t.reject_reason(raw(unit_price="-1")), "bad unit_price")
        self.assertEqual(t.reject_reason(raw(unit_price="NaN")), "bad unit_price")

    def test_zero_price_is_valid(self):
        self.assertEqual(t.clean_order(raw(unit_price="0"))["amount"], Decimal("0.00"))


class SilverTests(unittest.TestCase):
    def test_latest_ingest_wins(self):
        rows = [
            raw(status="PLACED", _ingested_at="2026-01-03T00:00:00Z"),
            raw(status="DELIVERED", _ingested_at="2026-01-05T00:00:00Z"),
            raw(status="SHIPPED", _ingested_at="2026-01-04T00:00:00Z"),
        ]
        silver, rejects = t.to_silver(rows)
        self.assertEqual(len(silver), 1)
        self.assertEqual(silver[0]["status"], "DELIVERED")
        self.assertEqual(rejects, [])

    def test_tie_keeps_last_row(self):
        silver, _ = t.to_silver([raw(status="PLACED"), raw(status="DELIVERED")])
        self.assertEqual(silver[0]["status"], "DELIVERED")

    def test_rejects_are_kept_with_reason(self):
        silver, rejects = t.to_silver([raw(), raw(order_id="ORD-2", quantity="0")])
        self.assertEqual(len(silver), 1)
        self.assertEqual(rejects[0]["reason"], "quantity not positive")


class GoldTests(unittest.TestCase):
    def setUp(self):
        rows = [
            raw(order_id="A", quantity="2", unit_price="10.00", order_ts="2026-01-01T09:00:00Z"),
            raw(order_id="B", quantity="1", unit_price="5.50", order_ts="2026-01-01T18:00:00Z",
                customer_id="CUST-DEMO-NORTH"),
            raw(order_id="C", quantity="4", unit_price="1.00", order_ts="2026-01-02T09:00:00Z"),
            raw(order_id="D", quantity="9", unit_price="99.00", status="CANCELLED"),
            raw(order_id="E", quantity="9", unit_price="99.00", status="RETURNED"),
        ]
        self.silver, _ = t.to_silver(rows)

    def test_daily_revenue_excludes_cancelled_and_returned(self):
        gold = t.daily_revenue(self.silver)
        self.assertEqual(gold, [
            {"order_date": date(2026, 1, 1), "orders": 2, "units": 3, "revenue": Decimal("25.50")},
            {"order_date": date(2026, 1, 2), "orders": 1, "units": 4, "revenue": Decimal("4.00")},
        ])

    def test_customer_summary_sorted_by_revenue(self):
        gold = t.customer_summary(self.silver)
        self.assertEqual([g["customer_id"] for g in gold], ["CUST-ACME-DIST", "CUST-DEMO-NORTH"])
        self.assertEqual(gold[0]["revenue"], Decimal("24.00"))
        self.assertEqual(gold[0]["orders"], 2)
        self.assertEqual(gold[0]["last_order_ts"], datetime(2026, 1, 2, 9, tzinfo=timezone.utc))

    def test_gold_totals_reconcile_with_silver(self):
        revenue_rows = [r for r in self.silver if r["status"] not in t.NON_REVENUE_STATUSES]
        expected = sum(r["amount"] for r in revenue_rows)
        self.assertEqual(sum(g["revenue"] for g in t.daily_revenue(self.silver)), expected)
        self.assertEqual(sum(g["revenue"] for g in t.customer_summary(self.silver)), expected)

    def test_empty_input(self):
        self.assertEqual(t.daily_revenue([]), [])
        self.assertEqual(t.customer_summary([]), [])


if __name__ == "__main__":
    unittest.main()
