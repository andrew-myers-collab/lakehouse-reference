import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT))

import demo  # noqa: E402
from lakehouse import run_summary as rs  # noqa: E402


class RunSummaryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            cls.summary = demo.main(["--out", cls.tmp.name])
        cls.stdout = buf.getvalue()

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def test_demo_reconciles_every_run(self):
        self.assertTrue(self.summary["ok"])
        self.assertEqual([r["counts"]["batch"] for r in self.summary["runs"]],
                         ["batch1", "batch2", "replay batch2", "full replay"])
        self.assertIn("reconciliation: 40/40 checks ok", self.stdout)

    def test_demo_numbers(self):
        b1, b2, replay, full = (r["counts"] for r in self.summary["runs"])
        self.assertEqual((b1["bronze_rows"], b1["rejects"], b1["inserted"]), (514, 15, 485))
        self.assertEqual((b2["new_rows"], b2["quarantined"], b2["inserted"], b2["updated"]),
                         (45, 2, 22, 20))
        self.assertEqual((replay["new_rows"], replay["silver_after"]), (0, 507))
        self.assertEqual((full["inserted"], full["updated"], full["silver_after"]), (0, 0, 507))
        self.assertGreater(full["stale_skipped"], 0)

    def test_demo_keeps_part_one_output(self):
        self.assertIn("silver    485 orders", self.stdout)
        self.assertIn("  TOTAL           367   3855  104,486.25", self.stdout)

    def test_demo_writes_reports(self):
        out = Path(self.tmp.name)
        saved = json.loads((out / "run_summary.json").read_text(encoding="utf-8"))
        self.assertTrue(saved["ok"])
        self.assertIn("batch2", json.loads((out / "quality_report.json").read_text(encoding="utf-8")))
        self.assertEqual(len((out / "quarantine.jsonl").read_text(encoding="utf-8").splitlines()), 4)
        self.assertTrue((out / "lineage.mmd").read_text(encoding="utf-8").startswith("flowchart LR"))
        self.assertEqual(len(json.loads((out / "dim_customer.json").read_text(encoding="utf-8"))), 11)

    def test_broken_count_is_reported(self):
        counts = dict(self.summary["runs"][1]["counts"], silver_after=999)
        bad = rs.build([counts])
        self.assertFalse(bad["ok"])
        failed = [k["check"] for k in bad["runs"][0]["checks"] if not k["ok"]]
        self.assertEqual(failed, ["silver after = before + inserted"])
        self.assertTrue(any(line.startswith("  FAILED batch2") for line in rs.format_summary(bad)))

    def test_revenue_mismatch_is_reported(self):
        from decimal import Decimal
        counts = dict(self.summary["runs"][0]["counts"])
        counts["gold_daily_revenue"] += Decimal("0.01")
        failed = [k["check"] for k in rs.reconcile(counts) if not k["ok"]]
        self.assertEqual(failed, ["gold daily revenue = silver revenue"])

    def test_json_keeps_decimals_as_text(self):
        data = json.loads(rs.to_json(self.summary))
        self.assertIsInstance(data["runs"][0]["counts"]["silver_revenue"], str)


if __name__ == "__main__":
    unittest.main()
