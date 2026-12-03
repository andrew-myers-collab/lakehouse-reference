"""Import the Spark pipeline file against fake dlt and pyspark modules.

This checks the wiring (names, comments, expectations, the CDC flow). It does
not run Spark. Execution on Databricks is not tested.
"""
import builtins
import importlib.util
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from lakehouse import contract, incremental, lineage, quality  # noqa: E402

STUBS = ROOT / "tests" / "stubs"
PIPELINE = ROOT / "src" / "pipelines" / "orders_pipeline.py"
CONF = {
    "orders.src_path": str(ROOT / "src"),
    "orders.landing_path": "/demo/landing/orders",
    "orders.customers_path": "/demo/landing/customers",
    "orders.contract_path": str(ROOT / "contracts" / "orders.schema.json"),
}


class _Conf:
    def get(self, key):
        return CONF[key]


class _Spark:
    conf = _Conf()


def load_pipeline():
    """Import the pipeline with the stubs first on sys.path. Return (module, dlt stub)."""
    saved_path = list(sys.path)
    saved_mods = {k: sys.modules.pop(k) for k in list(sys.modules)
                  if k in ("dlt", "pyspark") or k.startswith("pyspark.")}
    sys.path.insert(0, str(STUBS))
    builtins.spark = _Spark()
    try:
        import dlt  # the stub
        dlt.reset()
        spec = importlib.util.spec_from_file_location("orders_pipeline_under_test", PIPELINE)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod, dlt
    finally:
        del builtins.spark
        sys.path[:] = saved_path
        for k in [k for k in sys.modules if k == "dlt" or k == "pyspark" or k.startswith("pyspark.")]:
            del sys.modules[k]
        sys.modules.update(saved_mods)


class PipelineWiringTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mod, cls.dlt = load_pipeline()
        cls.datasets = list(cls.dlt.DATASETS)
        cls.expectations = list(cls.dlt.EXPECTATIONS)
        cls.flows = list(cls.dlt.FLOWS)

    def test_every_lineage_table_is_declared_once(self):
        names = [name for _, name, _, _ in self.datasets]
        self.assertEqual(sorted(names), sorted(t.name for t in lineage.TRANSFORMS))
        self.assertEqual(len(names), len(set(names)))

    def test_names_and_comments_match_table_args(self):
        for kind, name, comment, _ in self.datasets:
            self.assertEqual({"name": name, "comment": comment}, lineage.table_args(name))
        kinds = {name: kind for kind, name, _, _ in self.datasets}
        self.assertEqual(kinds["orders_clean"], "view")
        self.assertEqual(kinds["silver.orders"], "streaming_table")
        self.assertEqual(sum(k == "table" for k in kinds.values()), len(kinds) - 2)

    def test_each_expectation_action_appears_on_orders_clean(self):
        found = {action: rules for fn, action, rules in self.expectations}
        self.assertEqual(set(found), {"warn", "drop", "fail"})
        self.assertEqual({fn for fn, _, _ in self.expectations}, {"orders_clean"})
        for action, rules in found.items():
            self.assertTrue(rules, action)
            self.assertEqual(rules, quality.sql_rules(action))

    def test_cdc_flow_reads_orders_clean_and_writes_silver_orders(self):
        self.assertEqual(len(self.flows), 1)
        flow = self.flows[0]
        declared = {name for _, name, _, _ in self.datasets}
        self.assertIn(flow["target"], declared)
        self.assertIn(flow["source"], declared)
        self.assertEqual((flow["target"], flow["source"]), ("silver.orders", "orders_clean"))
        self.assertEqual(flow["keys"], list(incremental.KEYS))
        self.assertEqual(flow["stored_as_scd_type"], 1)

    def test_module_settings_come_from_the_tested_modules(self):
        self.assertEqual(self.mod.DROP_NAMES, list(quality.sql_rules("drop")))
        self.assertEqual(self.mod.CONTRACT, contract.load(CONF["orders.contract_path"]))
        self.assertEqual(self.mod.LANDING_PATH, CONF["orders.landing_path"])


if __name__ == "__main__":
    unittest.main()
