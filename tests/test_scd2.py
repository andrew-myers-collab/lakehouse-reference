import sys
import unittest
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse import generate_orders as g  # noqa: E402
from lakehouse import scd2  # noqa: E402


def cust(key, region="NORTH", tier="GOLD", name=None, day="2026-01-01"):
    return {"customer_id": key, "name": name or key.title(), "region": region, "tier": tier,
            "snapshot_date": day}


class Scd2Tests(unittest.TestCase):
    def setUp(self):
        self.dim, self.s1 = scd2.apply_snapshot([], [cust("C-A"), cust("C-B")], "2026-01-01")

    def test_first_snapshot_inserts(self):
        self.assertEqual(self.s1["inserted"], 2)
        self.assertEqual([r["customer_sk"] for r in self.dim], [1, 2])
        self.assertTrue(all(r["is_current"] and r["valid_to"] is None for r in self.dim))

    def test_change_closes_and_opens(self):
        dim, s = scd2.apply_snapshot(self.dim, [cust("C-A", region="WEST"), cust("C-B")], "2026-01-05")
        self.assertEqual((s["changed"], s["unchanged"], s["inserted"]), (1, 1, 0))
        a = [r for r in dim if r["customer_id"] == "C-A"]
        self.assertEqual([(r["region"], r["valid_from"], r["valid_to"], r["is_current"]) for r in a], [
            ("NORTH", "2026-01-01", "2026-01-05", False),
            ("WEST", "2026-01-05", None, True),
        ])
        self.assertEqual(a[1]["customer_sk"], 3)
        self.assertEqual(len(self.dim), 2, "input list is not changed")

    def test_replay_is_noop(self):
        snap = [cust("C-A", region="WEST"), cust("C-B")]
        dim, _ = scd2.apply_snapshot(self.dim, snap, "2026-01-05")
        again, s = scd2.apply_snapshot(dim, snap, "2026-01-05")
        self.assertEqual(again, dim)
        self.assertEqual((s["changed"], s["inserted"]), (0, 0))
        later, s = scd2.apply_snapshot(dim, snap, "2026-01-09")
        self.assertEqual((later, s["unchanged"]), (dim, 2))

    def test_out_of_order_snapshot_raises(self):
        dim, _ = scd2.apply_snapshot(self.dim, [cust("C-A", region="WEST")], "2026-01-05")
        with self.assertRaises(ValueError):
            scd2.apply_snapshot(dim, [cust("C-A", region="EAST")], "2026-01-03")
        with self.assertRaises(ValueError):
            scd2.apply_snapshot(dim, [cust("C-A", region="EAST")], "2026-01-05")

    def test_conflicting_rows_raise(self):
        with self.assertRaises(ValueError):
            scd2.apply_snapshot([], [cust("C-A"), cust("C-A", tier="BRONZE")], "2026-01-01")

    def test_missing_keys(self):
        dim, s = scd2.apply_snapshot(self.dim, [cust("C-A")], "2026-01-05")
        self.assertEqual((dim, s["missing"], s["closed"]), (self.dim, 1, 0))
        dim, s = scd2.apply_snapshot(self.dim, [cust("C-A")], "2026-01-05", close_missing=True)
        b = next(r for r in dim if r["customer_id"] == "C-B")
        self.assertEqual((b["valid_to"], b["is_current"], s["closed"]), ("2026-01-05", False, 1))

    def test_as_of(self):
        dim, _ = scd2.apply_snapshot(self.dim, [cust("C-A", region="WEST")], "2026-01-05")
        self.assertEqual(scd2.as_of(dim, "C-A", "2026-01-04")["region"], "NORTH")
        self.assertEqual(scd2.as_of(dim, "C-A", date(2026, 1, 5))["region"], "WEST")
        self.assertIsNone(scd2.as_of(dim, "C-A", "2025-12-31"))

    def test_build_history_from_generator_snapshots(self):
        s1, s2 = g.customer_snapshots()
        dim = scd2.build_history(s2 + s1)  # input order does not matter
        self.assertEqual(len(dim), 11)
        self.assertEqual(sum(r["is_current"] for r in dim), 9)
        # The pipeline numbers surrogate keys in (valid_from, customer_id) order.
        order = sorted(dim, key=lambda r: (r["valid_from"], r["customer_id"]))
        self.assertEqual([r["customer_sk"] for r in order], list(range(1, 12)))

    def test_per_customer_build_matches_whole_table(self):
        # The pipeline builds history one customer at a time, then renumbers keys.
        s1, s2 = g.customer_snapshots()
        whole = scd2.build_history(s1 + s2)
        parts = []
        for key in sorted({r["customer_id"] for r in s1 + s2}):
            parts += scd2.build_history([r for r in s1 + s2 if r["customer_id"] == key])

        def strip(rows):
            return sorted((tuple((k, v) for k, v in r.items() if k != "customer_sk") for r in rows))
        self.assertEqual(strip(parts), strip(whole))


if __name__ == "__main__":
    unittest.main()
