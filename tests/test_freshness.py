import sys
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse import freshness as fr  # noqa: E402
from lakehouse import run_summary as rs  # noqa: E402

NOW = "2026-01-02T00:00:00Z"


def bronze(*stamps):
    return [{"_ingested_at": s} for s in stamps]


class FreshnessTests(unittest.TestCase):
    def test_fresh_and_stale(self):
        rows = bronze("2026-01-01T00:00:00Z", "2026-01-01T12:00:00Z")
        r = fr.check(rows, NOW, 12)
        self.assertEqual((r["newest"], r["lag_hours"], r["ok"]), ("2026-01-01T12:00:00Z", 12.0, True))
        self.assertFalse(fr.check(rows, NOW, 11.9)["ok"])

    def test_boundary_is_ok(self):
        self.assertTrue(fr.check(bronze("2026-01-01T00:00:00Z"), NOW, 24)["ok"])
        self.assertFalse(fr.check(bronze("2025-12-31T23:59:59Z"), NOW, 24)["ok"])

    def test_empty_and_unparseable_rows(self):
        for rows in ([], bronze(None, "not a time")):
            r = fr.check(rows, NOW, 24)
            self.assertEqual((r["newest"], r["lag_hours"], r["ok"]), (None, None, False))

    def test_now_types_and_future_rows(self):
        rows = bronze("2026-01-01T00:00:00Z")
        as_dt = fr.check(rows, datetime(2026, 1, 2, tzinfo=timezone.utc), 24)
        self.assertEqual(as_dt, fr.check(rows, NOW, 24))
        self.assertEqual(fr.check(bronze("2026-01-03T00:00:00Z"), NOW, 1)["lag_hours"], 0.0)
        with self.assertRaises(ValueError):
            fr.check(rows, "bad", 24)

    def test_run_summary_adds_checks_only_with_now(self):
        silver = [{"order_id": "A", "status": "SHIPPED", "amount": Decimal("1.00"),
                   "ingested_at": "2026-01-01T00:00:00Z"}]
        stats = {"incoming": 1, "inserted": 1, "updated": 0, "unchanged": 0,
                 "repeat_key_rows": 0, "stale_skipped": 0, "late_rows": 0}
        daily = [{"orders": 1, "revenue": Decimal("1.00")}]
        base = dict(batch="t", bronze=bronze("2026-01-01T00:00:00Z"),
                    contract={"checked": 1, "invalid": 0}, new_rows=[1], rejects=[],
                    quality={"input_rows": 1, "quarantined_rows": 0}, merge_stats=stats,
                    target_before=[], target_after=silver, daily=daily, customers=daily)
        plain = rs.reconcile(rs.layer_counts(**base))
        self.assertEqual(len(plain), 10)
        self.assertNotIn("freshness", rs.layer_counts(**base))
        checks = rs.reconcile(rs.layer_counts(**base, now=NOW, max_lag_hours=24))
        self.assertEqual([c["check"] for c in checks[10:]], ["freshness bronze", "freshness silver"])
        self.assertTrue(all(c["ok"] for c in checks))
        late = rs.reconcile(rs.layer_counts(**base, now="2026-01-05T00:00:00Z", max_lag_hours=24))
        self.assertEqual([c["ok"] for c in late[10:]], [False, False])
        self.assertFalse(rs.build([rs.layer_counts(**base, now="2026-01-05T00:00:00Z")])["ok"])


if __name__ == "__main__":
    unittest.main()
