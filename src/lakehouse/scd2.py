"""Type 2 slowly changing dimension for customers.

Each customer snapshot is a full or partial list of customer records with
the same snapshot_date. apply_snapshot compares it with the current rows:

    new key            insert a current row
    tracked change     close the current row, insert a new current row
    no change          do nothing (so a replay is a no-op)
    key not in input   keep the row open, or close it when close_missing=True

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


def apply_snapshot(dim, snapshot, effective, tracked=TRACKED, close_missing=False):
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
    for k in sorted(changes):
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


def build_history(snapshot_rows, tracked=TRACKED, close_missing=False):
    """Apply every snapshot in snapshot_date order. Return the dimension rows."""
    dim = []
    rows = sorted(snapshot_rows, key=lambda r: _day(r["snapshot_date"]))
    for day, group in groupby(rows, key=lambda r: _day(r["snapshot_date"])):
        dim, _ = apply_snapshot(dim, list(group), day, tracked, close_missing)
    return dim


def as_of(dim, key, day):
    """Return the dimension row for key that was valid on day, or None."""
    day = _day(day)
    for r in dim:
        if r[KEY] == key and _day(r["valid_from"]) <= day and (
                r["valid_to"] is None or day < _day(r["valid_to"])):
            return r
    return None
