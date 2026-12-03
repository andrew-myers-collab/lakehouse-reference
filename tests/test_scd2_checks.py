import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse import generate_orders as g  # noqa: E402
from lakehouse import scd2  # noqa: E402


def cust(key, region="NORTH", day="2026-01-01"):
    return {"customer_id": key, "name": key.title(), "region": region, "tier": "GOLD",
            "snapshot_date": day}


def row(sk, key, start, end):
    return {"customer_sk": sk, "customer_id": key, "name": key, "region": "NORTH", "tier": "GOLD",
            "valid_from": start, "valid_to": end, "is_current": end is None}


class Scd2CheckTests(unittest.TestCase):
    def test_built_history_has_no_problems(self):
        s1, s2 = g.customer_snapshots()
        self.assertEqual(scd2.check(scd2.build_history(s1 + s2)), [])
        self.assertEqual(scd2.check(scd2.build_history(s1 + s2, close_missing=True)), [])

    def test_overlap_is_found(self):
        dim = [row(1, "A", "2026-01-01", "2026-01-10"), row(2, "A", "2026-01-05", None)]
        self.assertEqual([p[:2] for p in scd2.check(dim)], [("A", "overlap")])

    def test_gap_is_found(self):
        dim = [row(1, "A", "2026-01-01", "2026-01-05"), row(2, "A", "2026-01-08", None)]
        self.assertEqual([p[:2] for p in scd2.check(dim)], [("A", "gap")])

    def test_two_open_rows_are_found(self):
        dim = [row(1, "A", "2026-01-01", None), row(2, "A", "2026-01-05", None)]
        rules = {p[1] for p in scd2.check(dim)}
        self.assertIn("open", rules)
        self.assertIn("overlap", rules)

    def test_reopen_returns_a_closed_key(self):
        dim, _ = scd2.apply_snapshot([], [cust("A"), cust("B")], "2026-01-01")
        dim, s = scd2.apply_snapshot(dim, [cust("A")], "2026-01-05", close_missing=True)
        self.assertEqual(s["closed"], 1)
        # Without reopen: a new row and a gap that check() reports.
        plain, sp = scd2.apply_snapshot(dim, [cust("A"), cust("B")], "2026-01-09")
        self.assertEqual((sp["inserted"], [p[:2] for p in scd2.check(plain)]), (1, [("B", "gap")]))
        self.assertNotIn("reopened", sp)
        # With reopen: the closed row opens again, no new row, no gap.
        fixed, sr = scd2.apply_snapshot(dim, [cust("A"), cust("B")], "2026-01-09", reopen=True)
        self.assertEqual((sr["reopened"], sr["inserted"]), (1, 0))
        self.assertEqual(len(fixed), 2)
        b = next(r for r in fixed if r["customer_id"] == "B")
        self.assertEqual((b["valid_to"], b["is_current"]), (None, True))
        self.assertEqual(scd2.check(fixed), [])

    def test_reopen_with_changed_values_inserts_and_check_reports_the_gap(self):
        dim, _ = scd2.apply_snapshot([], [cust("A"), cust("B")], "2026-01-01")
        dim, _ = scd2.apply_snapshot(dim, [cust("A")], "2026-01-05", close_missing=True)
        out, s = scd2.apply_snapshot(dim, [cust("A"), cust("B", region="WEST")], "2026-01-09",
                                     reopen=True)
        self.assertEqual((s["reopened"], s["inserted"]), (0, 1))
        self.assertEqual([p[:2] for p in scd2.check(out)], [("B", "gap")])

    def test_build_history_equals_per_key_build_with_reopen(self):
        snaps = [cust("A", day="2026-01-01"), cust("B", day="2026-01-01"),
                 cust("A", day="2026-01-05"),
                 cust("A", day="2026-01-09"), cust("B", day="2026-01-09")]
        whole = scd2.build_history(snaps, close_missing=True, reopen=True)
        self.assertEqual(scd2.check(whole), [])
        parts = []
        for key in ("A", "B"):
            parts += scd2.build_history([r for r in snaps if r["customer_id"] == key],
                                        close_missing=True, reopen=True)

        def strip(rows):
            return sorted(tuple(sorted((k, str(v)) for k, v in r.items() if k != "customer_sk"))
                          for r in rows)
        self.assertEqual(strip(parts), strip(whole))


if __name__ == "__main__":
    unittest.main()
