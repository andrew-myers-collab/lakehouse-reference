import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse import schema_drift as sd  # noqa: E402


def run(old_rows, new_rows):
    """Write two JSONL files, run main, return (exit code, stdout, stderr)."""
    with tempfile.TemporaryDirectory() as tmp:
        paths = []
        for name, rows in (("old.jsonl", old_rows), ("new.jsonl", new_rows)):
            p = Path(tmp) / name
            p.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
            paths.append(str(p))
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = sd.main(paths)
    return code, out.getvalue(), err.getvalue()


class SchemaDriftTests(unittest.TestCase):
    def test_type_inference(self):
        rows = [{"a": 1, "b": "2026-01-01T10:00:00Z", "c": "25.00", "d": "x", "e": None, "f": 1.5,
                 "g": "000123", "h": True}]
        self.assertEqual(sd.infer_types(rows),
                         {"a": "int", "b": "timestamp", "c": "decimal", "d": "string",
                          "e": "null", "f": "decimal", "g": "string", "h": "string"})

    def test_mixed_values(self):
        rows = [{"n": 1, "m": 1, "k": 1, "z": None}, {"n": 2.5, "m": "x", "k": None, "z": None}]
        self.assertEqual(sd.infer_types(rows),
                         {"n": "decimal", "m": "string", "k": "int", "z": "null"})

    def test_added_field_is_not_breaking(self):
        code, out, _ = run([{"a": 1}], [{"a": 1, "b": "x"}])
        self.assertEqual((code, out.strip()), (0, "added    b"))

    def test_removed_field_exits_1(self):
        code, out, _ = run([{"a": 1, "b": "x"}], [{"a": 1}])
        self.assertEqual((code, out.strip()), (1, "removed  b"))

    def test_type_change_exits_1(self):
        code, out, _ = run([{"a": 1, "b": "x"}], [{"a": "1.5", "b": "x"}])
        self.assertEqual((code, out.strip()), (1, "changed  a: int -> decimal"))

    def test_no_drift_null_and_bad_input(self):
        # A null-only field never counts as a type change.
        code, out, _ = run([{"a": None, "b": 1}], [{"a": 5, "b": 2}])
        self.assertEqual((code, out.strip()), (0, "no schema drift"))
        # An unreadable file gives exit code 2 and no traceback.
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertEqual(sd.main(["no_such_a.jsonl", "no_such_b.jsonl"]), 2)
        self.assertIn("error:", err.getvalue())


if __name__ == "__main__":
    unittest.main()
