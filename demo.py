"""Run the bronze -> silver -> gold flow locally on synthetic data. No Spark needed.

Usage: py -3 demo.py [--rows 500] [--seed 7]

Part 1 is the original single-batch run. Part 2 adds the data contract,
quality expectations, an incremental merge over two batches and two
replays, a type 2 customer dimension, the lineage diagram and a run
summary. Part 2 writes its reports to the out/ folder.
"""

import argparse
import json
import os
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "src"))

from lakehouse import (  # noqa: E402
    contract, contract_diff, freshness, generate_orders, incremental, lineage, quality, run_summary, scd2,
    schema_drift, transforms,
)

BATCH1_TS = "2026-01-15T00:00:00Z"
BATCH2_TS = "2026-01-20T00:00:00Z"


def run_batch(name, bronze, schema, target, watermark):
    """Run one incremental batch over the whole bronze table. Return the new state."""
    checked = contract.check_batch([contract.payload(r) for r in bronze], schema,
                                   max_violation_rate=0.10)
    new_rows, new_wm = incremental.select_new(bronze, watermark)
    good, rejects = [], []
    for row in new_rows:
        reason = transforms.reject_reason(row)
        if reason:
            rejects.append({"record": row, "reason": reason})
        else:
            good.append(transforms.clean_order(row))
    kept, quarantine, q_report = quality.apply_expectations(good)
    merged, stats = incremental.merge(target, kept)
    daily = transforms.daily_revenue(merged)
    customers = transforms.customer_summary(merged)
    counts = run_summary.layer_counts(
        batch=name, bronze=bronze, contract=checked, new_rows=new_rows, rejects=rejects,
        quality=q_report, merge_stats=stats, target_before=target, target_after=merged,
        daily=daily, customers=customers)
    return {"target": merged, "watermark": new_wm, "counts": counts, "contract": checked,
            "quality": q_report, "quarantine": quarantine, "merge": stats}


def part_two(raw, args, out_dir):
    schema = contract.load()
    print("\n=== Part 2: contract, quality, incremental merge, SCD2, lineage ===")

    batch2_raw = generate_orders.generate_late_batch(raw, seed=args.seed + 4)
    generate_orders.write_jsonl(batch2_raw, ROOT / "sample_data" / "orders_batch2.jsonl")
    bronze1 = [transforms.to_bronze(r, "orders.jsonl", BATCH1_TS) for r in raw]
    bronze2 = bronze1 + [transforms.to_bronze(r, "orders_batch2.jsonl", BATCH2_TS)
                         for r in batch2_raw]

    runs = []
    state = {"target": [], "watermark": None}
    plan = [
        ("batch1", bronze1, "watermark"),
        ("batch2", bronze2, "watermark"),
        ("replay batch2", bronze2, "watermark"),   # same watermark: nothing is new
        ("full replay", bronze2, None),            # watermark reset: merge must not regress
    ]
    for name, bronze, mode in plan:
        wm = state["watermark"] if mode == "watermark" else None
        run = run_batch(name, bronze, schema, state["target"], wm)
        runs.append(run)
        state = {"target": run["target"], "watermark": run["watermark"]}

    b1, b2 = runs[0], runs[1]
    c = b2["contract"]
    print(f"\ncontract {c['contract']} on bronze after batch2: {c['checked']} checked, "
          f"{c['invalid']} invalid ({c['violation_rate']:.1%}), "
          f"breached at {c['max_violation_rate']:.0%}: {'yes' if c['breached'] else 'no'}")
    for rule, n in c["by_rule"].items():
        print(f"  {n:>4}  {rule}")

    print("\nquality expectations, batch2 (batch1 had "
          f"{b1['quality']['quarantined_rows']} quarantined)")
    for line in quality.format_report(b2["quality"]):
        print(line)
    for q in b2["quarantine"]:
        print(f"  quarantine  {q['row']['order_id']}  {', '.join(q['failed'])}")
    # Run the SQL form of every expectation in sqlite and compare with the Python form.
    check_rows = [transforms.clean_order(r) for r in bronze2
                  if r["_source_file"] == "orders_batch2.jsonl"
                  and transforms.reject_reason(r) is None]
    for act in quality.ACTIONS:
        names = set(quality.sql_rules(act))
        py = [[n for n in quality.failed_expectations(r) if n in names] for r in check_rows]
        assert quality.sql_failures(check_rows, act) == py, f"SQL and Python differ for {act}"
    print(f"  SQL form run in sqlite on {len(check_rows)} batch2 rows: agrees with the Python form")

    print("\nincremental merge (late = order_ts more than "
          f"{incremental.LATENESS.days} days behind the newest order_ts in silver)")
    for run in runs:
        m = run["merge"]
        print(f"  {run['counts']['batch']:<14} ingest watermark {run['watermark']}  "
              f"new {run['counts']['new_rows']:>3}  ins {m['inserted']:>3}  upd {m['updated']:>3}  "
              f"stale {m['stale_skipped']:>3}  late {m['late_rows']:>2}")
    m = b2["merge"]
    print(f"  batch2 event watermark {m['event_watermark']}, "
          f"reopened gold days: {', '.join(m['reopened_dates']) or '-'}")

    snap1, snap2 = generate_orders.customer_snapshots()
    for snap in (snap1, snap2):
        generate_orders.write_jsonl(
            snap, ROOT / "sample_data" / f"customers_{snap[0]['snapshot_date']}.jsonl")
    dim, s1 = scd2.apply_snapshot([], snap1, "2026-01-01")
    dim, s2 = scd2.apply_snapshot(dim, snap2, "2026-01-20")
    dim_again, s3 = scd2.apply_snapshot(dim, snap2, "2026-01-20")
    assert dim_again == dim, "SCD2 replay changed the dimension"
    print(f"\ngold.dim_customer (type 2): {len(dim)} rows, "
          f"{sum(r['is_current'] for r in dim)} current")
    print(f"  2026-01-01  inserted {s1['inserted']}")
    print(f"  2026-01-20  inserted {s2['inserted']}, changed {s2['changed']}, "
          f"unchanged {s2['unchanged']}")
    print(f"  replay      inserted {s3['inserted']}, changed {s3['changed']}")
    for r in dim:
        if r["customer_id"] == "CUST-DEMO-EAST":
            print(f"  sk {r['customer_sk']:>2}  {r['customer_id']}  {r['region']:<6}"
                  f"{r['valid_from']} .. {r['valid_to'] or 'open'}")

    summary = run_summary.build([r["counts"] for r in runs])
    print("\nrun summary (row counts per layer)")
    for line in run_summary.format_summary(summary):
        print(line)

    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "run_summary.json").write_text(run_summary.to_json(summary), encoding="utf-8")
    (out_dir / "quality_report.json").write_text(
        json.dumps({r["counts"]["batch"]: r["quality"] for r in runs}, indent=2), encoding="utf-8")
    generate_orders.write_jsonl(
        [{"failed": q["failed"], **{k: str(v) for k, v in q["row"].items()}}
         for r in runs for q in r["quarantine"]],
        out_dir / "quarantine.jsonl")
    (out_dir / "dim_customer.json").write_text(json.dumps(dim, indent=2), encoding="utf-8")
    (out_dir / "lineage.mmd").write_text(lineage.to_mermaid(), encoding="utf-8")
    print(f"\nreports written to {out_dir.name}{os.sep}"
          ": run_summary.json, quality_report.json, quarantine.jsonl, "
          "dim_customer.json, lineage.mmd")
    assert summary["ok"], "row counts do not reconcile"

    # Reopened gold days per run, from the merge stats.
    reopened = {r["counts"]["batch"]: incremental.reopened_days(r["merge"]) for r in runs}
    (out_dir / "reopened_days.json").write_text(json.dumps(reopened, indent=2), encoding="utf-8")
    print(f"reopened days written to {out_dir.name}{os.sep}reopened_days.json: "
          + ", ".join(f"{k} {len(v)}" for k, v in reopened.items()))

    # Freshness of bronze and silver after batch2, at two points in time.
    for now in ("2026-01-21T12:00:00Z", "2026-01-25T00:00:00Z"):
        fb = freshness.check(bronze2, now, 48)
        fs = freshness.check(b2["target"], now, 48, field="ingested_at")
        print(f"freshness at {now} (limit 48 h): bronze {fb['lag_hours']} h "
              f"{'ok' if fb['ok'] else 'STALE'}, silver {fs['lag_hours']} h "
              f"{'ok' if fs['ok'] else 'STALE'}")

    # Schema drift between the two raw order files.
    drift = schema_drift.compare(
        schema_drift.infer_types(raw), schema_drift.infer_types(batch2_raw))
    print("schema drift, orders.jsonl -> orders_batch2.jsonl: "
          + "; ".join(schema_drift.format_report(drift)))

    # Contract versions: v1 -> v2 adds an optional promo_code.
    v1, v2 = schema, contract.load(ROOT / "contracts" / "orders.v2.schema.json")
    changes = contract_diff.diff(v1, v2)
    print(f"contract diff {v1['$id']} -> {v2['$id']}: {len(changes)} change(s), "
          f"{sum(k == 'breaking' for k, _, _ in changes)} breaking ("
          + "; ".join(f"{p} {m}" for _, p, m in changes) + ")")

    # SCD2 soundness check: no gap, no overlap, one open row per key.
    problems = scd2.check(dim)
    print(f"scd2 check on gold.dim_customer: {len(problems)} problem(s)")
    assert not problems, problems
    return summary


def main(argv=None):
    p = argparse.ArgumentParser(description="Local lakehouse demo")
    p.add_argument("--rows", type=int, default=500)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--out", default=str(ROOT / "out"), help="folder for part 2 reports")
    args = p.parse_args(argv)

    raw = generate_orders.generate(args.rows, args.seed)
    out = generate_orders.write_jsonl(raw, ROOT / "sample_data" / "orders.jsonl")
    bronze = [transforms.to_bronze(r, out.name, BATCH1_TS) for r in raw]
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

    return part_two(raw, args, Path(args.out))


if __name__ == "__main__":
    main()
