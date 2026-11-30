import copy
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse import generate_orders as g  # noqa: E402
from lakehouse import incremental as inc  # noqa: E402
from lakehouse import transforms as t  # noqa: E402


def row(order_id="ORD-000001", status="SHIPPED", ts="2026-01-10T10:00:00Z",
        ingested="2026-01-11T00:00:00Z"):
    return t.clean_order({
        "order_id": order_id, "customer_id": "CUST-ACME-DIST", "sku": "DEMO-1001",
        "order_ts": ts, "quantity": "1", "unit_price": "2.00", "status": status,
        "_ingested_at": ingested,
    })


class SelectNewTests(unittest.TestCase):
    def test_watermark_filters_and_advances(self):
        bronze = [{"_ingested_at": "2026-01-01T00:00:00Z"}, {"_ingested_at": "2026-01-02T00:00:00Z"}]
        new, wm = inc.select_new(bronze, None)
        self.assertEqual((len(new), wm), (2, "2026-01-02T00:00:00Z"))
        new, wm2 = inc.select_new(bronze, wm)
        self.assertEqual((new, wm2), ([], wm))
        new, _ = inc.select_new(bronze, "2026-01-01T00:00:00Z")
        self.assertEqual(new, [bronze[1]])

    def test_missing_ingest_time_raises(self):
        with self.assertRaises(ValueError):
            inc.select_new([{"_ingested_at": None}], None)


class MergeTests(unittest.TestCase):
    def test_insert_update_unchanged(self):
        target, s = inc.merge([], [row("A"), row("B")])
        self.assertEqual((s["inserted"], s["updated"]), (2, 0))
        target, s = inc.merge(target, [row("A", "DELIVERED", ingested="2026-01-12T00:00:00Z"), row("B")])
        self.assertEqual((s["inserted"], s["updated"], s["unchanged"]), (0, 1, 1))
        self.assertEqual(target[0]["status"], "DELIVERED")

    def test_replay_is_idempotent(self):
        batch = [row("A"), row("B"), row("A", "DELIVERED", ingested="2026-01-12T00:00:00Z")]
        once, _ = inc.merge([], batch)
        twice, s = inc.merge(once, batch)
        self.assertEqual(once, twice)
        self.assertEqual((s["inserted"], s["updated"]), (0, 0))

    def test_older_sequence_is_stale(self):
        target, _ = inc.merge([], [row("A", "DELIVERED", ingested="2026-01-12T00:00:00Z")])
        after, s = inc.merge(target, [row("A", "PLACED", ingested="2026-01-11T00:00:00Z")])
        self.assertEqual(after, target)
        self.assertEqual(s["stale_skipped"], 1)

    def test_tie_keeps_last_row(self):
        out, _ = inc.merge([], [row("A", "PLACED"), row("A", "DELIVERED")])
        self.assertEqual(out[0]["status"], "DELIVERED")

    def test_input_target_not_changed(self):
        target, _ = inc.merge([], [row("A")])
        snapshot = copy.deepcopy(target)
        inc.merge(target, [row("A", "DELIVERED", ingested="2026-01-12T00:00:00Z")])
        self.assertEqual(target, snapshot)

    def test_first_load_matches_to_silver(self):
        raw = g.generate(400, seed=9)
        bronze = [t.to_bronze(r, "f", "2026-01-15T00:00:00Z") for r in raw]
        silver, _ = t.to_silver(bronze)
        clean = [t.clean_order(b) for b in bronze if t.reject_reason(b) is None]
        merged, s = inc.merge([], clean)
        self.assertEqual(merged, silver)
        self.assertEqual(s["late_rows"], 0, "first load has no event watermark")


class LateArrivalTests(unittest.TestCase):
    def test_is_late(self):
        wm = datetime(2026, 1, 10, tzinfo=timezone.utc)
        self.assertTrue(inc.is_late(wm - timedelta(days=4), wm))
        self.assertFalse(inc.is_late(wm - timedelta(days=3), wm))
        self.assertFalse(inc.is_late(wm, None))

    def test_late_rows_merge_and_reopen_days(self):
        target, _ = inc.merge([], [row("A", ts="2026-01-10T10:00:00Z")])
        late = row("L", ts="2026-01-02T10:00:00Z", ingested="2026-01-12T00:00:00Z")
        fresh = row("F", ts="2026-01-09T10:00:00Z", ingested="2026-01-12T00:00:00Z")
        out, s = inc.merge(target, [late, fresh])
        self.assertEqual([r["order_id"] for r in out], ["A", "F", "L"])
        self.assertEqual(s["event_watermark"], "2026-01-10T10:00:00Z")
        self.assertEqual((s["late_rows"], s["reopened_dates"]), (1, ["2026-01-02"]))
        _, s = inc.merge(out, [late])
        self.assertEqual(s["late_rows"], 0, "a replayed late row changes nothing")


class LateBatchGeneratorTests(unittest.TestCase):
    def test_late_batch_has_each_case(self):
        base = g.generate(200, seed=7)
        batch = g.generate_late_batch(base, seed=11)
        self.assertEqual(batch, g.generate_late_batch(base, seed=11))
        base_ids = {r["order_id"] for r in base}
        self.assertEqual(sum(r["order_id"] in base_ids for r in batch), 20)
        self.assertTrue(any("promo_code" in r for r in batch))
        self.assertTrue(any(r["quantity"] == 5000 for r in batch))
        self.assertTrue(any(t.reject_reason(r) for r in batch))


if __name__ == "__main__":
    unittest.main()
