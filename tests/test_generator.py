import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse import generate_orders as g  # noqa: E402
from lakehouse import transforms as t  # noqa: E402


class GeneratorTests(unittest.TestCase):
    def test_same_seed_same_output(self):
        self.assertEqual(g.generate(50, seed=1), g.generate(50, seed=1))
        self.assertNotEqual(g.generate(50, seed=1), g.generate(50, seed=2))

    def test_has_clean_dirty_and_duplicate_rows(self):
        rows = g.generate(1000, seed=7)
        ids = [r["order_id"] for r in rows if r["order_id"]]
        reasons = {t.reject_reason(r) for r in rows}
        self.assertIn(None, reasons)
        self.assertGreater(len(reasons), 2, "expect several reject reasons")
        self.assertGreater(len(ids), len(set(ids)), "expect duplicate order_ids")

    def test_ids_are_obviously_fake(self):
        for r in g.generate(200, seed=3):
            self.assertTrue(r["sku"].startswith("DEMO-"))
            self.assertTrue(r["customer_id"].upper().startswith("CUST-"))

    def test_write_jsonl_round_trip(self):
        rows = g.generate(20, seed=5)
        with tempfile.TemporaryDirectory() as d:
            path = g.write_jsonl(rows, Path(d) / "x" / "orders.jsonl")
            back = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(back, rows)


if __name__ == "__main__":
    unittest.main()
