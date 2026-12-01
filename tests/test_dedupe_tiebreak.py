import random
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse import generate_orders as g  # noqa: E402
from lakehouse import transforms as t  # noqa: E402


def r(order_id, ingested, source=None, qty=1):
    row = {"order_id": order_id, "ingested_at": ingested, "qty": qty}
    if source is not None:
        row["source_file"] = source
    return row


class TieBreakTests(unittest.TestCase):
    def test_tie_resolved_by_source_file(self):
        rows = [r("A", "2026-01-01", "b.jsonl", 2), r("A", "2026-01-01", "a.jsonl", 1)]
        self.assertEqual(t.dedupe_latest(rows)[0]["qty"], 2, "b.jsonl sorts after a.jsonl")
        self.assertEqual(t.dedupe_latest(rows[::-1])[0]["qty"], 2)

    def test_result_independent_of_input_order(self):
        rows = [r("A", "2026-01-01", f"f{i}.jsonl", i) for i in range(6)]
        rows += [r("B", "2026-01-02", "x", 9), r("B", "2026-01-01", "z", 8)]
        expect = t.dedupe_latest(rows)
        rng = random.Random(42)
        for _ in range(20):
            shuffled = rows[:]
            rng.shuffle(shuffled)
            self.assertEqual(t.dedupe_latest(shuffled), expect)
        self.assertEqual([x["qty"] for x in expect], [5, 9])

    def test_no_tie_unchanged(self):
        rows = [r("A", "2026-01-01", "z", 1), r("A", "2026-01-02", "a", 2)]
        self.assertEqual(t.dedupe_latest(rows)[0]["qty"], 2, "later ingest wins over file name")
        self.assertEqual(t.dedupe_latest(rows, tie_break=())[0]["qty"], 2)
        same = [r("A", "2026-01-01", "a", 1), r("A", "2026-01-01", "a", 2)]
        self.assertEqual(t.dedupe_latest(same)[0]["qty"], 2, "full tie: last input wins")

    def test_missing_tie_field_counts_as_empty(self):
        rows = [r("A", "2026-01-01", None, 1), r("A", "2026-01-01", "a.jsonl", 2)]
        self.assertEqual(t.dedupe_latest(rows)[0]["qty"], 2)
        self.assertEqual(t.dedupe_latest(rows[::-1])[0]["qty"], 2)
        rows[1]["source_file"] = None
        self.assertEqual(t.dedupe_latest(rows)[0]["qty"], 2, "empty equals empty: last wins")

    def test_generator_batch_with_planted_tie(self):
        raw = [x for x in g.generate(200, seed=7) if t.reject_reason(x) is None]
        base = raw[0]
        planted = dict(base, quantity=base["quantity"] + 1)
        ts = "2026-01-15T00:00:00Z"
        a = t.to_bronze(base, "orders_a.jsonl", ts)
        b = t.to_bronze(planted, "orders_b.jsonl", ts)
        for order in ([a, b], [b, a]):
            silver, _ = t.to_silver(raw[1:] + order)
            row = next(s for s in silver if s["order_id"] == base["order_id"].strip().upper())
            self.assertEqual(row["quantity"], int(planted["quantity"]))
            self.assertNotIn("source_file", row, "silver schema is unchanged")


if __name__ == "__main__":
    unittest.main()
