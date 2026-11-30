"""Run the bronze -> silver -> gold flow locally on synthetic data. No Spark needed.

Usage: py -3 demo.py [--rows 500] [--seed 7]
"""

import argparse
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "src"))

from lakehouse import generate_orders, transforms  # noqa: E402


def main(argv=None):
    p = argparse.ArgumentParser(description="Local lakehouse demo")
    p.add_argument("--rows", type=int, default=500)
    p.add_argument("--seed", type=int, default=7)
    args = p.parse_args(argv)

    raw = generate_orders.generate(args.rows, args.seed)
    out = generate_orders.write_jsonl(raw, ROOT / "sample_data" / "orders.jsonl")
    bronze = [transforms.to_bronze(r, out.name, "2026-01-15T00:00:00Z") for r in raw]
    silver, rejects = transforms.to_silver(bronze)
    daily = transforms.daily_revenue(silver)
    customers = transforms.customer_summary(silver)

    dupes = len(bronze) - len(rejects) - len(silver)
    print(f"bronze  {len(bronze):>5} records  (written to {out.relative_to(ROOT)})")
    print(f"rejects {len(rejects):>5} records")
    for reason, n in sorted(Counter(r["reason"] for r in rejects).items()):
        print(f"          {n:>3}  {reason}")
    print(f"dupes   {dupes:>5} records collapsed (latest ingest wins)")
    print(f"silver  {len(silver):>5} orders")
    # Reconcile: every bronze row is a reject, a collapsed duplicate or a silver row.
    assert len(bronze) == len(rejects) + dupes + len(silver)

    print("\ngold.daily_revenue (CANCELLED and RETURNED excluded)")
    print(f"  {'order_date':<12}{'orders':>7}{'units':>7}{'revenue':>12}")
    for d in daily:
        print(f"  {d['order_date'].isoformat():<12}{d['orders']:>7}{d['units']:>7}{d['revenue']:>12,.2f}")
    total = sum(d["revenue"] for d in daily)
    print(f"  {'TOTAL':<12}{sum(d['orders'] for d in daily):>7}"
          f"{sum(d['units'] for d in daily):>7}{total:>12,.2f}")

    print("\ngold.customer_summary (top 3)")
    for c in customers[:3]:
        print(f"  {c['customer_id']:<22}{c['orders']:>5} orders {c['revenue']:>12,.2f}")
    assert total == sum(c["revenue"] for c in customers), "gold tables disagree"


if __name__ == "__main__":
    main()
