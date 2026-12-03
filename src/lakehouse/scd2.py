"""Type 2 slowly changing dimension for customers.

Each customer snapshot is a full or partial list of customer records with
the same snapshot_date. apply_snapshot compares it with the current rows:

    new key            insert a current row
    tracked change     close the current row, insert a new current row
    no change          do nothing (so a replay is a no-op)
    key not in input   keep the row open, or close it when close_missing=True

With reopen=True, a key that returns after close_missing closed it, with
the same tracked values, gets its last row reopened instead of a new row.
If the values changed, the key gets a new row at the snapshot date and the
gap stays; check() reports that gap.

valid_from is inclusive and valid_to is exclusive. A current row has
valid_to None. The pipeline collects the small snapshot table and calls
build_history to write gold.dim_customer.
"""

from datetime import date
from itertools import groupby

KEY = "customer_id"
TRACKED = ("name", "region", "tier")


def _day(value):
    return value if isinstance(value, date) else date.fromisoformat(value)


def _latest_date(dim):
    days = [_day(r["valid_from"]) for r in dim]
    days += [_day(r["valid_to"]) for r in dim if r["valid_to"] is not None]
    return max(days, default=None)


def apply_snapshot(dim, snapshot, effective, tracked=TRACKED, close_missing=False, reopen=False):
    """Return (new_dim_rows, stats). The input list is not changed."""
    effective = _day(effective)
    incoming = {}
    for rec in snapshot:
        k = rec[KEY]
        vals = tuple(rec.get(c) for c in tracked)
        if k in incoming and incoming[k] != vals:
            raise ValueError(f"snapshot has conflicting rows for {KEY}={k}")
        incoming[k] = vals

    out = [dict(r) for r in dim]
    current = {r[KEY]: r for r in out if r["is_current"]}
    latest = _latest_date(out)
    changes = [k for k, v in incoming.items()
               if k not in current or tuple(current[k][c] for c in tracked) != v]
    missing = [k for k in current if k not in incoming]
    if latest is not None and (effective < latest or (effective == latest and (
            changes or (close_missing and missing)))):
        raise ValueError(f"snapshot {effective} is not after the latest change {latest}")

    next_sk = max((r["customer_sk"] for r in out), default=0) + 1
    stats = {"inserted": 0, "changed": 0, "unchanged": len(incoming) - len(changes),
             "closed": 0, "missing": len(missing)}
    if reopen:
        stats["reopened"] = 0
    for k in sorted(changes):
        last = None
        if reopen and k not in current:
            history = [r for r in out if r[KEY] == k]
            last = max(history, key=lambda r: _day(r["valid_from"]), default=None)
        if last is not None and tuple(last[c] for c in tracked) == incoming[k]:
            last["valid_to"] = None
            last["is_current"] = True
            stats["reopened"] += 1
            continue
        if k in current:
            current[k]["valid_to"] = effective.isoformat()
            current[k]["is_current"] = False
            stats["changed"] += 1
        else:
            stats["inserted"] += 1
        out.append({"customer_sk": next_sk, KEY: k, **dict(zip(tracked, incoming[k])),
                    "valid_from": effective.isoformat(), "valid_to": None, "is_current": True})
        next_sk += 1
    if close_missing:
        for k in missing:
            current[k]["valid_to"] = effective.isoformat()
            current[k]["is_current"] = False
            stats["closed"] += 1
    return out, stats


def build_history(snapshot_rows, tracked=TRACKED, close_missing=False, reopen=False):
    """Apply every snapshot in snapshot_date order. Return the dimension rows."""
    dim = []
    rows = sorted(snapshot_rows, key=lambda r: _day(r["snapshot_date"]))
    for day, group in groupby(rows, key=lambda r: _day(r["snapshot_date"])):
        dim, _ = apply_snapshot(dim, list(group), day, tracked, close_missing, reopen)
    return dim


def as_of(dim, key, day):
    """Return the dimension row for key that was valid on day, or None."""
    day = _day(day)
    for r in dim:
        if r[KEY] == key and _day(r["valid_from"]) <= day and (
                r["valid_to"] is None or day < _day(r["valid_to"])):
            return r
    return None


def check(dim):
    """Return a list of (key, rule, message) problems. Empty means the dimension is sound.

    Rules: "overlap" (a row starts before the previous row ends, or follows an
    open row), "gap" (a row starts after the previous row ends), "open"
    (more than one open row for a key, or is_current disagrees with valid_to).
    """
    problems = []
    by_key = {}
    for r in dim:
        by_key.setdefault(r[KEY], []).append(r)
    for k in sorted(by_key):
        rows = sorted(by_key[k], key=lambda r: _day(r["valid_from"]))
        open_rows = [r for r in rows if r["valid_to"] is None]
        if len(open_rows) > 1:
            problems.append((k, "open", f"{len(open_rows)} open rows"))
        for r in rows:
            if r["is_current"] != (r["valid_to"] is None):
                problems.append((k, "open", f"is_current disagrees with valid_to at {r['valid_from']}"))
        for prev, nxt in zip(rows, rows[1:]):
            start = _day(nxt["valid_from"])
            if prev["valid_to"] is None or start < _day(prev["valid_to"]):
                problems.append((k, "overlap", f"row from {nxt['valid_from']} starts before the previous row ends"))
            elif start > _day(prev["valid_to"]):
                problems.append((k, "gap", f"no row from {prev['valid_to']} to {nxt['valid_from']}"))
    return problems
