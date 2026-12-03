"""Compare two versions of a data contract and flag breaking changes.

Usage (from src):
    py -3 -m lakehouse.contract_diff OLD.schema.json NEW.schema.json

Compatible changes (exit 0):
    add an optional property, widen an enum, make a property optional
Breaking changes (exit 1):
    remove a property, add a required property, make an optional property
    required, narrow an enum (drop a value, or add an enum where none
    existed), change a type
Exit code 2: a file cannot be read or is not a usable contract.

Nested objects and array items are compared by path, for example
$.address.zip or $.lines[].sku. A local $ref is resolved before the compare.
"""

import json
import sys

from . import contract


def _deref(schema, root, seen=()):
    while isinstance(schema, dict) and "$ref" in schema:
        name = schema["$ref"].rsplit("/", 1)[-1]
        if name in seen:
            break
        seen += (name,)
        schema = {**root.get("$defs", {}).get(name, {}),
                  **{k: v for k, v in schema.items() if k != "$ref"}}
    return schema


def _types(schema):
    t = schema.get("type")
    return None if t is None else set([t] if isinstance(t, str) else t)


def _walk(schema, root, path, out, required):
    """Collect {path: (schema, required)} for each property, depth first."""
    schema = _deref(schema, root)
    req = set(schema.get("required", []))
    for name, sub in schema.get("properties", {}).items():
        p = f"{path}.{name}"
        out[p] = (_deref(sub, root), name in req)
        _walk(sub, root, p, out, required)
    if "items" in schema:
        _walk(schema["items"], root, f"{path}[]", out, required)


def _flatten(schema):
    out = {}
    _walk(schema, schema, "$", out, None)
    return out


def diff(old, new):
    """Return a list of (kind, path, message). kind is "breaking" or "compatible"."""
    a, b = _flatten(old), _flatten(new)
    changes = []
    for p in sorted(set(a) | set(b)):
        if p not in b:
            changes.append(("breaking", p, "property removed"))
        elif p not in a:
            if b[p][1]:
                changes.append(("breaking", p, "required property added"))
            else:
                changes.append(("compatible", p, "optional property added"))
        else:
            (sa, ra), (sb, rb) = a[p], b[p]
            if rb and not ra:
                changes.append(("breaking", p, "property is now required"))
            elif ra and not rb:
                changes.append(("compatible", p, "property is now optional"))
            ta, tb = _types(sa), _types(sb)
            if ta != tb:
                changes.append(("breaking", p, f"type changed {sorted(ta or [])} -> {sorted(tb or [])}"))
            ea, eb = sa.get("enum"), sb.get("enum")
            if ea is not None and eb is not None:
                dropped = [v for v in ea if v not in eb]
                added = [v for v in eb if v not in ea]
                if dropped:
                    changes.append(("breaking", p, f"enum narrowed, dropped {dropped}"))
                if added:
                    changes.append(("compatible", p, f"enum widened, added {added}"))
            elif ea is None and eb is not None:
                changes.append(("breaking", p, "enum added, so the allowed values narrow"))
            elif ea is not None and eb is None:
                changes.append(("compatible", p, "enum removed, so the allowed values widen"))
    return changes


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if len(argv) != 2:
        print("usage: python -m lakehouse.contract_diff OLD.schema.json NEW.schema.json",
              file=sys.stderr)
        return 2
    try:
        old, new = contract.load(argv[0]), contract.load(argv[1])
    except (OSError, ValueError) as exc:
        print(f"cannot read contract: {exc}", file=sys.stderr)
        return 2
    changes = diff(old, new)
    print(f"{old.get('$id', 'old')} -> {new.get('$id', 'new')}")
    for kind, path, msg in changes:
        print(f"  {kind:<10} {path}: {msg}")
    breaking = sum(k == "breaking" for k, _, _ in changes)
    print(f"{len(changes)} change(s), {breaking} breaking")
    return 1 if breaking else 0


if __name__ == "__main__":
    sys.exit(main())
