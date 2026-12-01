"""Data contract validation against a JSON Schema file.

This is a small validator for a subset of JSON Schema (draft 2020-12).
It uses only the standard library. A schema that uses a keyword outside
the subset fails at load time, so a contract can never pass by accident.

Supported keywords: type, required, properties, additionalProperties
(true or false), enum, const, pattern, minLength, maxLength, minimum,
maximum, exclusiveMinimum, exclusiveMaximum, format ("date-time", "date"),
items, minItems, maxItems, oneOf, $defs and $ref. A $ref must look like
"#/$defs/name". A cycle of $ref values, an unknown $ref, or a schema
nested deeper than MAX_DEPTH fails at load time. Error paths look like
$.a.b[2].
"""

import json
import re
from collections import Counter
from datetime import date, datetime
from pathlib import Path

SUPPORTED = {
    "$schema", "$id", "title", "description", "type", "required", "properties",
    "additionalProperties", "enum", "const", "pattern", "minLength", "maxLength",
    "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "format",
    "$defs", "$ref", "items", "minItems", "maxItems", "oneOf",
}
MAX_DEPTH = 16
FORMATS = {"date-time", "date"}
DEFAULT_PATH = Path(__file__).resolve().parents[2] / "contracts" / "orders.schema.json"


class ContractError(ValueError):
    """The schema file itself is not usable."""


def _resolve(ref, root, where):
    prefix = "#/$defs/"
    name = ref[len(prefix):] if isinstance(ref, str) and ref.startswith(prefix) else None
    defs = root.get("$defs", {})
    if not name or "/" in name or name not in defs:
        raise ContractError(f"{where}: cannot resolve $ref {ref!r}")
    return name, defs[name]


def _check_schema(schema, root=None, where="$", depth=0, stack=()):
    root = schema if root is None else root
    if not isinstance(schema, dict):
        raise ContractError(f"{where}: a schema must be an object")
    if depth > MAX_DEPTH:
        raise ContractError(f"{where}: schema nested deeper than {MAX_DEPTH}")
    unknown = set(schema) - SUPPORTED
    if unknown:
        raise ContractError(f"{where}: unsupported keyword(s) {sorted(unknown)}")
    if schema.get("format") not in (None, *FORMATS):
        raise ContractError(f"{where}: unsupported format {schema['format']!r}")
    if not isinstance(schema.get("additionalProperties", True), bool):
        raise ContractError(f"{where}: additionalProperties must be true or false")
    if "$ref" in schema:
        name, target = _resolve(schema["$ref"], root, where)
        if name in stack:
            raise ContractError(f"{where}: $ref cycle through {name!r}")
        _check_schema(target, root, f"{where}->{name}", depth + 1, stack + (name,))
    if where == "$":
        for name, sub in schema.get("$defs", {}).items():
            _check_schema(sub, root, f"$defs.{name}", depth + 1, stack + (name,))
    for name, sub in schema.get("properties", {}).items():
        _check_schema(sub, root, f"{where}.{name}", depth + 1, stack)
    if "items" in schema:
        _check_schema(schema["items"], root, f"{where}[]", depth + 1, stack)
    if "oneOf" in schema:
        if not isinstance(schema["oneOf"], list) or not schema["oneOf"]:
            raise ContractError(f"{where}: oneOf must be a non-empty list")
        for i, sub in enumerate(schema["oneOf"]):
            _check_schema(sub, root, f"{where}.oneOf[{i}]", depth + 1, stack)


def load(path=DEFAULT_PATH):
    """Read a schema file and check that this validator supports it."""
    schema = json.loads(Path(path).read_text(encoding="utf-8"))
    _check_schema(schema)
    return schema


def _type_ok(value, name):
    if name == "null":
        return value is None
    if name == "boolean":
        return isinstance(value, bool)
    if name == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if name == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if name == "string":
        return isinstance(value, str)
    if name == "object":
        return isinstance(value, dict)
    if name == "array":
        return isinstance(value, list)
    raise ContractError(f"unknown type {name!r}")


def _format_ok(value, fmt):
    try:
        if fmt == "date":
            date.fromisoformat(value)
            return len(value) == 10
        # RFC 3339 date-time: needs a "T" and an explicit offset or "Z".
        ts = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return "T" in value and ts.tzinfo is not None
    except ValueError:
        return False


def validate(record, schema, path="$", root=None):
    """Return a list of (path, rule, message) for each violation. Empty means valid."""
    root = schema if root is None else root
    errors = []
    if "$ref" in schema:
        _, target = _resolve(schema["$ref"], root, path)
        errors.extend(validate(record, target, path, root))
    types = schema.get("type")
    if types is not None:
        types = [types] if isinstance(types, str) else types
        if not any(_type_ok(record, t) for t in types):
            return errors + [(path, "type",
                              f"expected {'/'.join(types)}, got {type(record).__name__}")]
    if "const" in schema and record != schema["const"]:
        errors.append((path, "const", f"must be {schema['const']!r}"))
    if "enum" in schema and record not in schema["enum"]:
        errors.append((path, "enum", f"{record!r} not in allowed values"))
    if isinstance(record, str):
        if "pattern" in schema and not re.search(schema["pattern"], record):
            errors.append((path, "pattern", f"{record!r} does not match {schema['pattern']}"))
        if len(record) < schema.get("minLength", 0):
            errors.append((path, "minLength", f"shorter than {schema['minLength']}"))
        if "maxLength" in schema and len(record) > schema["maxLength"]:
            errors.append((path, "maxLength", f"longer than {schema['maxLength']}"))
        if "format" in schema and not _format_ok(record, schema["format"]):
            errors.append((path, "format", f"{record!r} is not a valid {schema['format']}"))
    if isinstance(record, (int, float)) and not isinstance(record, bool):
        for rule, bad in (("minimum", lambda v, lim: v < lim), ("maximum", lambda v, lim: v > lim),
                          ("exclusiveMinimum", lambda v, lim: v <= lim),
                          ("exclusiveMaximum", lambda v, lim: v >= lim)):
            if rule in schema and bad(record, schema[rule]):
                errors.append((path, rule, f"{record} breaks {rule} {schema[rule]}"))
    if isinstance(record, dict):
        props = schema.get("properties", {})
        for name in schema.get("required", []):
            if name not in record:
                errors.append((f"{path}.{name}", "required", "missing"))
        for name, value in record.items():
            if name in props:
                errors.extend(validate(value, props[name], f"{path}.{name}", root))
            elif schema.get("additionalProperties", True) is False:
                errors.append((f"{path}.{name}", "additionalProperties", "field not in contract"))
    if isinstance(record, list):
        if len(record) < schema.get("minItems", 0):
            errors.append((path, "minItems", f"fewer than {schema['minItems']} items"))
        if "maxItems" in schema and len(record) > schema["maxItems"]:
            errors.append((path, "maxItems", f"more than {schema['maxItems']} items"))
        if "items" in schema:
            for i, item in enumerate(record):
                errors.extend(validate(item, schema["items"], f"{path}[{i}]", root))
    if "oneOf" in schema:
        matches = sum(not validate(record, sub, path, root) for sub in schema["oneOf"])
        if matches != 1:
            errors.append((path, "oneOf", f"matched {matches} of {len(schema['oneOf'])}, need exactly 1"))
    return errors


def payload(row, meta_prefix="_"):
    """Return the producer fields only: drop ingest metadata such as _ingested_at."""
    return {k: v for k, v in row.items() if not k.startswith(meta_prefix)}


def check_batch(records, schema, max_violation_rate=0.0):
    """Validate many records. Return a report dict.

    breached is True when the share of invalid records is above
    max_violation_rate. The caller decides to stop or to continue.
    """
    invalid, by_rule = [], Counter()
    for i, rec in enumerate(records):
        errs = validate(rec, schema)
        if errs:
            invalid.append({"index": i, "errors": errs})
            by_rule.update(f"{p} {rule}" for p, rule, _ in errs)
    n = len(records)
    rate = len(invalid) / n if n else 0.0
    return {
        "contract": schema.get("$id", "unnamed"),
        "checked": n,
        "valid": n - len(invalid),
        "invalid": len(invalid),
        "violation_rate": round(rate, 4),
        "max_violation_rate": max_violation_rate,
        "breached": rate > max_violation_rate,
        "by_rule": dict(sorted(by_rule.items())),
        "invalid_records": invalid,
    }
