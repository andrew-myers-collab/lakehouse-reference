import ast
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from lakehouse import lineage as ln  # noqa: E402

PIPELINE = ROOT / "src" / "pipelines" / "orders_pipeline.py"
# Module-level names in the pipeline that point at landing sources.
SOURCE_NAMES = {"LANDING_PATH": "landing.orders", "CUSTOMERS_PATH": "landing.customers"}


def _const(node):
    return node.value if isinstance(node, ast.Constant) else None


def _dataset_name(call):
    """Name from dlt.table(**table_args("x")) or create_streaming_table(**table_args("x"))."""
    for kw in call.keywords:
        if kw.arg is None and isinstance(kw.value, ast.Call):
            return _const(kw.value.args[0])
    return None


def _reads(func, helpers):
    found = set()
    for node in ast.walk(func):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) \
                and node.func.attr in ("read", "read_stream") \
                and getattr(node.func.value, "id", None) == "dlt":
            found.add(_const(node.args[0]))
        if isinstance(node, ast.Name) and node.id in SOURCE_NAMES:
            found.add(SOURCE_NAMES[node.id])
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) in helpers:
            found |= helpers[node.func.id]
    return found


def scan_pipeline(path=PIPELINE):
    """Return {dataset: set of inputs} as the pipeline file wires them."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    funcs = [n for n in tree.body if isinstance(n, ast.FunctionDef)]
    helpers = {}
    for f in funcs:
        if not f.decorator_list:
            helpers[f.name] = _reads(f, {})
    graph = {}
    for f in funcs:
        for dec in f.decorator_list:
            if isinstance(dec, ast.Call) and getattr(dec.func, "attr", None) in ("table", "view"):
                graph[_dataset_name(dec)] = _reads(f, helpers)
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "attr", None) == "create_streaming_table":
            graph.setdefault(_dataset_name(node), set())
        if isinstance(node, ast.Call) and getattr(node.func, "attr", None) == "create_auto_cdc_flow":
            kw = {k.arg: _const(k.value) for k in node.keywords}
            graph.setdefault(kw["target"], set()).add(kw["source"])
    return graph


class LineageTests(unittest.TestCase):
    def test_definitions_check(self):
        ln.check()

    def test_bad_definitions_raise(self):
        with self.assertRaisesRegex(ValueError, "undefined"):
            ln.check((ln.Transform("x.y", ("nope",), "r", "c"),), {})
        dup = ln.Transform("x.y", (), "r", "c")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            ln.check((dup, dup), {})

    def test_mermaid_has_every_node_and_edge(self):
        text = ln.to_mermaid()
        self.assertTrue(text.startswith("flowchart LR\n"))
        for name in list(ln.SOURCES) + [t.name for t in ln.TRANSFORMS]:
            self.assertIn(name.replace(".", "_"), text)
        edges = [line for line in text.splitlines() if "-->" in line]
        self.assertEqual(len(edges), sum(len(t.inputs) for t in ln.TRANSFORMS))
        self.assertIn('bronze_orders -- "transforms.reject_reason" --> bronze_orders_rejects', text)

    def test_small_graph_exact_output(self):
        out = ln.to_mermaid((ln.Transform("silver.a", ("src.x",), "rule", "c"),), {"src.x": "s"})
        self.assertEqual(out, (
            "flowchart LR\n"
            "    subgraph source\n"
            '        src_x[/"src.x"/]\n'
            "    end\n"
            "    subgraph silver\n"
            '        silver_a["silver.a"]\n'
            "    end\n"
            '    src_x -- "rule" --> silver_a\n'
        ))

    def test_table_args(self):
        self.assertEqual(ln.table_args("silver.orders")["name"], "silver.orders")

    def test_pipeline_matches_definitions(self):
        graph = scan_pipeline()
        expected = {t.name: set(t.inputs) for t in ln.TRANSFORMS}
        self.assertEqual(graph, expected)

    def test_docs_file_is_current(self):
        doc = (ROOT / "docs" / "lineage.md").read_text(encoding="utf-8")
        self.assertEqual(doc, ln.to_markdown(),
                         "run: py -3 -m lakehouse.lineage --out docs/lineage.md (from src/)")


if __name__ == "__main__":
    unittest.main()
