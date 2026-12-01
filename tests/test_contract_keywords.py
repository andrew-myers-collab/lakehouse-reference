import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from lakehouse import contract as c  # noqa: E402


def load_schema(schema):
    """Write a schema to a temp file and load it, as a user would."""
    with tempfile.TemporaryDirectory() as d:
        path = Path(d) / "s.json"
        path.write_text(json.dumps(schema), encoding="utf-8")
        return c.load(path)


def errs(record, schema):
    return [(p, rule) for p, rule, _ in c.validate(record, schema)]


class ContractKeywordTests(unittest.TestCase):
    def test_defs_and_ref(self):
        s = load_schema({"$defs": {"id": {"type": "string", "pattern": "^X-[0-9]+$"}},
                         "type": "object",
                         "properties": {"a": {"$ref": "#/$defs/id"}}})
        self.assertEqual(errs({"a": "X-1"}, s), [])
        self.assertEqual(errs({"a": "Y-1"}, s), [("$.a", "pattern")])
        self.assertEqual(errs({"a": 5}, s), [("$.a", "type")])

    def test_unknown_or_non_local_ref_fails_at_load(self):
        for ref in ("#/$defs/nope", "other.json#/$defs/x", "#/properties/a"):
            with self.assertRaisesRegex(c.ContractError, "cannot resolve"):
                load_schema({"$defs": {"x": {"type": "string"}},
                             "properties": {"a": {"$ref": ref}}})

    def test_ref_cycle_fails_at_load(self):
        with self.assertRaisesRegex(c.ContractError, "cycle"):
            load_schema({"$defs": {"a": {"$ref": "#/$defs/b"}, "b": {"$ref": "#/$defs/a"}},
                         "properties": {"x": {"$ref": "#/$defs/a"}}})
        with self.assertRaisesRegex(c.ContractError, "cycle"):
            load_schema({"$defs": {"n": {"type": "object",
                                         "properties": {"kid": {"$ref": "#/$defs/n"}}}}})

    def test_depth_limit(self):
        deep = {"type": "string"}
        for _ in range(c.MAX_DEPTH + 1):
            deep = {"type": "object", "properties": {"k": deep}}
        with self.assertRaisesRegex(c.ContractError, "deeper"):
            load_schema(deep)
        ok = {"type": "string"}
        for _ in range(c.MAX_DEPTH):
            ok = {"type": "object", "properties": {"k": ok}}
        load_schema(ok)

    def test_items(self):
        s = load_schema({"type": "array", "items": {"type": "integer", "minimum": 0}})
        self.assertEqual(errs([1, 2], s), [])
        self.assertEqual(errs([1, -2, "x"], s), [("$[1]", "minimum"), ("$[2]", "type")])
        self.assertEqual(errs("nope", s), [("$", "type")])

    def test_min_and_max_items(self):
        s = load_schema({"type": "array", "minItems": 1, "maxItems": 2})
        self.assertEqual(errs([1], s), [])
        self.assertEqual(errs([], s), [("$", "minItems")])
        self.assertEqual(errs([1, 2, 3], s), [("$", "maxItems")])

    def test_nested_properties_and_required_with_path_format(self):
        item = {"type": "object", "required": ["n"], "properties": {"n": {"type": "integer"}}}
        s = load_schema({
            "type": "object", "required": ["a"],
            "properties": {"a": {"type": "object", "required": ["b"],
                                 "additionalProperties": False,
                                 "properties": {"b": {"type": "array", "items": item}}}}})
        self.assertEqual(errs({"a": {"b": [{"n": 1}, {"n": 2}]}}, s), [])
        self.assertEqual(errs({"a": {"b": [{"n": 1}, {"n": 2}, {"n": "x"}]}}, s),
                         [("$.a.b[2].n", "type")])
        self.assertEqual(errs({"a": {}}, s), [("$.a.b", "required")])
        self.assertEqual(errs({"a": {"b": [], "z": 1}}, s), [("$.a.z", "additionalProperties")])
        self.assertEqual(errs({}, s), [("$.a", "required")])

    def test_one_of_zero_one_and_two_matches(self):
        s = load_schema({"oneOf": [{"type": "string"}, {"type": "integer", "minimum": 10}]})
        self.assertEqual(errs("x", s), [])
        self.assertEqual(errs(12, s), [])
        self.assertEqual(errs(3, s), [("$", "oneOf")], "zero matches")
        two = load_schema({"oneOf": [{"type": "integer"}, {"type": "number"}]})
        self.assertEqual(errs(3, two), [("$", "oneOf")], "two matches")
        self.assertEqual(errs(3.5, two), [])

    def test_unknown_keywords_still_raise(self):
        for bad in ({"anyOf": []}, {"properties": {"a": {"allOf": []}}},
                    {"items": {"patternProperties": {}}}, {"$defs": {"d": {"not": {}}}},
                    {"oneOf": [{"dependentRequired": {}}]}):
            with self.assertRaisesRegex(c.ContractError, "unsupported keyword"):
                load_schema(bad)

    def test_orders_schema_gives_the_same_demo_counts(self):
        schema = c.load()
        records = []
        for name in ("orders.jsonl", "orders_batch2.jsonl"):
            text = (ROOT / "sample_data" / name).read_text(encoding="utf-8")
            records += [json.loads(x) for x in text.splitlines() if x.strip()]
        report = c.check_batch(records, schema, max_violation_rate=0.10)
        self.assertEqual((report["checked"], report["invalid"]), (559, 21))
        self.assertFalse(report["breached"])
        self.assertEqual(report["by_rule"]["$.promo_code additionalProperties"], 1)
        self.assertEqual(report["by_rule"]["$.status enum"], 7)


if __name__ == "__main__":
    unittest.main()
