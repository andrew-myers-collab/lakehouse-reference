import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse import contract as c  # noqa: E402
from lakehouse import generate_orders as g  # noqa: E402

GOOD = {
    "order_id": "ORD-000001", "customer_id": "CUST-ACME-DIST", "sku": "DEMO-1001",
    "order_ts": "2026-01-02T10:00:00Z", "quantity": 3, "unit_price": "6.25", "status": "SHIPPED",
}


def rules(record, schema):
    return {(path, rule) for path, rule, _ in c.validate(record, schema)}


class ContractTests(unittest.TestCase):
    def setUp(self):
        self.schema = c.load()

    def test_good_record_passes(self):
        self.assertEqual(c.validate(GOOD, self.schema), [])

    def test_each_violation_is_named(self):
        cases = {
            ("$.order_id", "pattern"): dict(GOOD, order_id="ORD-1"),
            ("$.quantity", "minimum"): dict(GOOD, quantity=0),
            ("$.quantity", "type"): dict(GOOD, quantity="3"),
            ("$.unit_price", "pattern"): dict(GOOD, unit_price="N/A"),
            ("$.status", "enum"): dict(GOOD, status="shipped"),
            ("$.order_ts", "format"): dict(GOOD, order_ts="2026-13-45T99:00:00"),
            ("$.promo_code", "additionalProperties"): dict(GOOD, promo_code="X"),
        }
        for expected, record in cases.items():
            with self.subTest(expected=expected):
                self.assertEqual(rules(record, self.schema), {expected})

    def test_missing_field(self):
        rec = dict(GOOD)
        del rec["sku"]
        self.assertEqual(rules(rec, self.schema), {("$.sku", "required")})

    def test_bool_is_not_an_integer(self):
        self.assertEqual(rules(dict(GOOD, quantity=True), self.schema), {("$.quantity", "type")})

    def test_date_time_needs_offset(self):
        self.assertIn(("$.order_ts", "format"),
                      rules(dict(GOOD, order_ts="2026-01-02T10:00:00"), self.schema))
        self.assertEqual(rules(dict(GOOD, order_ts="2026-01-02T10:00:00-05:00"), self.schema), set())

    def test_other_keywords(self):
        self.assertEqual(c.validate(None, {"type": ["string", "null"], "minLength": 2}), [])
        schema = {"type": ["string", "null"], "minLength": 2, "maxLength": 3, "const": "ab"}
        self.assertEqual({r for _, r, _ in c.validate("abcd", schema)}, {"maxLength", "const"})
        num = {"type": "number", "exclusiveMinimum": 0, "maximum": 5}
        self.assertEqual([r for _, r, _ in c.validate(0, num)], ["exclusiveMinimum"])
        self.assertEqual([r for _, r, _ in c.validate(5.5, num)], ["maximum"])

    def test_unsupported_keyword_fails_at_load(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "s.json"
            p.write_text(json.dumps({"type": "object", "properties": {"a": {"oneOf": []}}}))
            with self.assertRaisesRegex(c.ContractError, "oneOf"):
                c.load(p)

    def test_payload_drops_metadata(self):
        self.assertEqual(c.payload(dict(GOOD, _ingested_at="x", _source_file="y")), GOOD)

    def test_check_batch_counts_and_threshold(self):
        recs = [GOOD, GOOD, dict(GOOD, quantity=0), dict(GOOD, status="X", quantity=0)]
        report = c.check_batch(recs, self.schema, max_violation_rate=0.25)
        self.assertEqual((report["checked"], report["valid"], report["invalid"]), (4, 2, 2))
        self.assertEqual(report["violation_rate"], 0.5)
        self.assertTrue(report["breached"])
        self.assertEqual(report["by_rule"], {"$.quantity minimum": 2, "$.status enum": 1})
        self.assertFalse(c.check_batch(recs, self.schema, max_violation_rate=0.5)["breached"])
        self.assertFalse(c.check_batch([], self.schema)["breached"])

    def test_clean_generated_rows_meet_contract(self):
        rows = g.generate(300, seed=3, dirty_rate=0.0)
        self.assertEqual(c.check_batch(rows, self.schema)["invalid"], 0)


if __name__ == "__main__":
    unittest.main()
