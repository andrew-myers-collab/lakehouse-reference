"""Schema drift report between two JSON Lines files.

Usage (from src):
    py -3 -m lakehouse.schema_drift OLD.jsonl NEW.jsonl

The type of each field comes from its values: int, decimal, string,
timestamp or null. A string that holds an ISO 8601 timestamp is a
timestamp. A string such as "25.00" is a decimal. A string of digits only
stays a string, because IDs often look like that. Null values are ignored,
so a field with only nulls has the type null and never counts as a change.
int mixed with decimal is decimal. Any other mix is string.

Exit code: 0 for no drift or only added fields, 1 for a removed or
type-changed field, 2 for a file that cannot be read.
"""

import json
import re
import sys
from decimal import Decimal, InvalidOperation

from .transforms import _parse_ts

_DECIMAL = re.compile(r"^[+-]?\d+\.\d+$")
_ISO_TS = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}")


def value_type(value):
    """Return the type name of one JSON value."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "string"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "decimal"
    if isinstance(value, str):
        text = value.strip()
        if _ISO_TS.match(text) and _parse_ts(text) is not None:
            return "timestamp"
        if _DECIMAL.match(text):
            try:
                Decimal(text)
                return "decimal"
            except InvalidOperation:
                pass
    return "string"


def _merge(a, b):
    if a == b or b == "null":
        return a
    if a == "null":
        return b
    if {a, b} == {"int", "decimal"}:
        return "decimal"
    return "string"


def infer_types(rows):
    """Return {field: type} for a list of dict rows."""
    types = {}
    for row in rows:
        for field, value in row.items():
            types[field] = _merge(types.get(field, "null"), value_type(value))
    return types


def compare(old_types, new_types):
    """Return a dict with sorted lists: added, removed and changed."""
    added = sorted(f for f in new_types if f not in old_types)
    removed = sorted(f for f in old_types if f not in new_types)
    changed = sorted(
        (f, old_types[f], new_types[f]) for f in old_types
        if f in new_types and old_types[f] != new_types[f]
        and "null" not in (old_types[f], new_types[f]))
    return {"added": added, "removed": removed, "changed": changed}


def has_breaking(drift):
    """True when a field was removed or changed type."""
    return bool(drift["removed"] or drift["changed"])


def read_jsonl(path):
    """Return the dict rows of a JSON Lines file. Blank lines are skipped."""
    rows = []
    with open(path, encoding="utf-8") as fh:
        for n, line in enumerate(fh, 1):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"{path} line {n}: {exc}") from exc
            if not isinstance(row, dict):
                raise ValueError(f"{path} line {n}: not a JSON object")
            rows.append(row)
    return rows


def format_report(drift):
    """Return text lines for a drift dict."""
    lines = [f"added    {f}" for f in drift["added"]]
    lines += [f"removed  {f}" for f in drift["removed"]]
    lines += [f"changed  {f}: {a} -> {b}" for f, a, b in drift["changed"]]
    if not lines:
        lines = ["no schema drift"]
    return lines


def main(argv=None):
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 2:
        print("usage: python -m lakehouse.schema_drift OLD.jsonl NEW.jsonl", file=sys.stderr)
        return 2
    try:
        old, new = (infer_types(read_jsonl(p)) for p in args)
    except (OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    drift = compare(old, new)
    for line in format_report(drift):
        print(line)
    return 1 if has_breaking(drift) else 0


if __name__ == "__main__":
    sys.exit(main())
