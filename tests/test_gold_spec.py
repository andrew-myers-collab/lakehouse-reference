import ast
import sys
import unittest
from datetime import date
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from lakehouse import generate_orders as g  # noqa: E402
from lakehouse import transforms as t  # noqa: E402

PIPELINE = ROOT / "src" / "pipelines" / "orders_pipeline.py"
FUNCS = {"count": lambda vals: len(vals), "sum": sum, "max": max}


def run_spec(rows, spec):
    """Evaluate a gold spec in plain Python. Revenue statuses only."""
    groups = {}
    for row in rows:
        if row["status"] not in t.NON_REVENUE_STATUSES:
            groups.setdefault(tuple(row[k] for k in spec["group_by"]), []).append(row)
    out = []
    for key, members in groups.items():
        rec = dict(zip(spec["group_by"], key))
        for alias, fn, col in spec["aggregates"]:
            rec[alias] = FUNCS[fn](members if col is None else [m[col] for m in members])
        out.append(rec)
    return out


def silver_rows():
    bronze = [t.to_bronze(x, "orders.jsonl", "2026-01-15T00:00:00Z")
              for x in g.generate(500, seed=7)]
    return t.to_silver(bronze)[0]


def key_sorted(rows, key):
    return sorted(rows, key=lambda r: r[key])


class GoldSpecTests(unittest.TestCase):
    def test_spec_shape(self):
        spec = t.gold_spec()
        self.assertEqual(set(spec), {"daily_revenue", "customer_summary"})
        for s in spec.values():
            for alias, fn, col in s["aggregates"]:
                self.assertIn(fn, FUNCS)
                self.assertTrue(alias)
        spec["daily_revenue"]["group_by"] = ("x",)
        self.assertEqual(t.gold_spec()["daily_revenue"]["group_by"], ("order_date",),
                         "callers get a copy")

    def test_spec_drives_daily_revenue(self):
        silver = silver_rows()
        got = key_sorted(run_spec(silver, t.gold_spec()["daily_revenue"]), "order_date")
        self.assertEqual(got, t.daily_revenue(silver))
        self.assertIsInstance(got[0]["order_date"], date)
        self.assertEqual(sum(r["revenue"] for r in got), Decimal("104486.25"))

    def test_spec_drives_customer_summary(self):
        silver = silver_rows()
        got = key_sorted(run_spec(silver, t.gold_spec()["customer_summary"]), "customer_id")
        self.assertEqual(got, key_sorted(t.customer_summary(silver), "customer_id"))

    def test_pipeline_reads_the_spec(self):
        tree = ast.parse(PIPELINE.read_text(encoding="utf-8"))
        calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)]
        self.assertTrue(any(getattr(c.func, "id", None) == "gold_spec" for c in calls))
        names = {a.value for c in calls for a in c.args
                 if isinstance(a, ast.Constant) and isinstance(a.value, str)}
        self.assertLessEqual(set(t.gold_spec()), names, "gold functions ask for each spec by name")
        group_bys = [c for c in calls if getattr(c.func, "attr", None) == "groupBy"]
        self.assertTrue(any(isinstance(x, ast.Starred) for c in group_bys for x in c.args),
                        "one groupBy takes its keys from the spec")
        hard = {x.value for c in group_bys for x in c.args if isinstance(x, ast.Constant)}
        self.assertNotIn("order_date", hard, "no hard-coded daily_revenue key")
        spark_aggs = {c.func.attr for c in calls
                      if getattr(getattr(c.func, "value", None), "id", None) == "F"}
        self.assertFalse({"count", "sum"} & spark_aggs, "no hard-coded count or sum")


if __name__ == "__main__":
    unittest.main()
