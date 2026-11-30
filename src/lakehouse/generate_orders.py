"""Generate a synthetic orders dataset as JSON Lines.

All names and IDs are fake. A small share of rows is deliberately dirty
(missing fields, bad numbers, unknown status, duplicates) so the silver
rules have something to reject.

Usage:
    py -3 -m lakehouse.generate_orders --rows 500 --seed 7 --out sample_data/orders.jsonl
"""

import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

CUSTOMERS = [
    "CUST-ACME-DIST", "CUST-DEMO-NORTH", "CUST-DEMO-SOUTH", "CUST-DEMO-EAST",
    "CUST-DEMO-WEST", "CUST-FAKE-CLINIC", "CUST-SAMPLE-LAB", "CUST-TEST-SUPPLY",
]
SKUS = {f"DEMO-{1000 + i}": round(2.5 + i * 3.75, 2) for i in range(1, 13)}
STATUSES = ["PLACED", "SHIPPED", "SHIPPED", "DELIVERED", "DELIVERED", "DELIVERED",
            "CANCELLED", "RETURNED"]
START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _clean_row(rng, n):
    sku = rng.choice(list(SKUS))
    ts = START + timedelta(days=rng.randrange(14), seconds=rng.randrange(86400))
    return {
        "order_id": f"ORD-{n:06d}",
        "customer_id": rng.choice(CUSTOMERS),
        "sku": sku,
        "order_ts": ts.isoformat().replace("+00:00", "Z"),
        "quantity": rng.randint(1, 20),
        "unit_price": f"{SKUS[sku]:.2f}",
        "status": rng.choice(STATUSES),
    }


def _make_dirty(rng, row):
    """Break one field so the row fails a silver rule."""
    kind = rng.choice(["no_id", "neg_qty", "bad_price", "bad_ts", "bad_status", "lower_case"])
    if kind == "no_id":
        row["order_id"] = ""
    elif kind == "neg_qty":
        row["quantity"] = -rng.randint(1, 5)
    elif kind == "bad_price":
        row["unit_price"] = "N/A"
    elif kind == "bad_ts":
        row["order_ts"] = "2026-13-45T99:00:00"
    elif kind == "bad_status":
        row["status"] = "LOST_IN_SPACE"
    else:
        # Lower case and padding are valid input; silver normalizes them.
        row["status"] = f"  {row['status'].lower()} "
        row["customer_id"] = row["customer_id"].lower()
    return row


def generate(rows=500, seed=7, dirty_rate=0.05, dup_rate=0.03):
    """Return a list of raw order dicts. Same seed gives the same output."""
    rng = random.Random(seed)
    out = []
    for n in range(1, rows + 1):
        row = _clean_row(rng, n)
        if rng.random() < dirty_rate:
            row = _make_dirty(rng, row)
        out.append(row)
        if rng.random() < dup_rate:
            # A late update for the same order: the status moves on.
            dup = dict(row, status="DELIVERED")
            out.append(dup)
    return out


def write_jsonl(rows, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")
    return path


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--rows", type=int, default=500)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--out", default="sample_data/orders.jsonl")
    args = p.parse_args(argv)
    rows = generate(args.rows, args.seed)
    path = write_jsonl(rows, args.out)
    print(f"wrote {len(rows)} records to {path}")


if __name__ == "__main__":
    main()
