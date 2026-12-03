import copy
import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from lakehouse import contract, contract_diff, generate_orders  # noqa: E402

V1 = ROOT / "contracts" / "orders.schema.json"
V2 = ROOT / "contracts" / "orders.v2.schema.json"


def kinds(old, new):
    return {(k, p) for k, p, _ in contract_diff.diff(old, new)}


class ContractDiffTests(unittest.TestCase):
    def setUp(self):
        self.v1 = contract.load(V1)

    def test_v1_to_v2_is_compatible(self):
        v2 = contract.load(V2)
        self.assertEqual(kinds(self.v1, v2), {("compatible", "$.promo_code")})

    def test_removed_property_is_breaking(self):
        new = copy.deepcopy(self.v1)
        del new["properties"]["sku"]
        new["required"].remove("sku")
        self.assertIn(("breaking", "$.sku"), kinds(self.v1, new))

    def test_added_required_property_is_breaking(self):
        new = copy.deepcopy(self.v1)
        new["properties"]["channel"] = {"type": "string"}
        new["required"].append("channel")
        self.assertEqual(kinds(self.v1, new), {("breaking", "$.channel")})

    def test_enum_narrow_is_breaking_and_widen_is_compatible(self):
        narrow = copy.deepcopy(self.v1)
        narrow["properties"]["status"]["enum"].remove("RETURNED")
        self.assertIn(("breaking", "$.status"), kinds(self.v1, narrow))
        wide = copy.deepcopy(self.v1)
        wide["properties"]["status"]["enum"].append("ON_HOLD")
        self.assertEqual(kinds(self.v1, wide), {("compatible", "$.status")})

    def test_type_change_is_breaking(self):
        new = copy.deepcopy(self.v1)
        new["properties"]["quantity"]["type"] = "string"
        self.assertEqual(kinds(self.v1, new), {("breaking", "$.quantity")})

    def test_nested_property_and_ref_are_compared(self):
        old = {"type": "object",
               "$defs": {"a": {"type": "object", "properties": {"z": {"type": "string"}}}},
               "properties": {"addr": {"$ref": "#/$defs/a"}}}
        new = copy.deepcopy(old)
        new["$defs"]["a"]["properties"]["z"]["type"] = "integer"
        self.assertEqual(kinds(old, new), {("breaking", "$.addr.z")})

    def test_cli_exit_codes_and_v2_accepts_promo_rows(self):
        def run(*args):
            out, err = io.StringIO(), io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                return contract_diff.main(list(args)), out.getvalue()

        code, text = run(str(V1), str(V2))
        self.assertEqual(code, 0)
        self.assertIn("0 breaking", text)
        with tempfile.TemporaryDirectory() as d:
            bad = json.loads(V1.read_text(encoding="utf-8"))
            bad["properties"]["quantity"]["type"] = "string"
            path = Path(d) / "bad.json"
            path.write_text(json.dumps(bad), encoding="utf-8")
            code, text = run(str(V1), str(path))
            self.assertEqual(code, 1)
            self.assertIn("breaking", text)
            self.assertEqual(run(str(V1), str(Path(d) / "missing.json"))[0], 2)
        # The late batch holds one row with promo_code: v1 rejects it, v2 accepts it.
        rows = generate_orders.generate_late_batch(generate_orders.generate(500, 7), seed=11)
        promo = [r for r in rows if "promo_code" in r]
        self.assertEqual(len(promo), 1)
        self.assertTrue(contract.validate(promo[0], self.v1))
        self.assertEqual(contract.validate(promo[0], contract.load(V2)), [])


if __name__ == "__main__":
    unittest.main()
