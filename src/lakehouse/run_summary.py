"""Local run summary: row counts per layer and the checks that tie them together.

layer_counts collects the counts for one batch run. reconcile turns them
into named checks, each with a left value, a right value and ok. A run is
good only when every check is ok.
"""

import json
from decimal import Decimal

from . import freshness
from .transforms import NON_REVENUE_STATUSES


def layer_counts(*, batch, bronze, contract, new_rows, rejects, quality, merge_stats,
                 target_before, target_after, daily, customers,
                 now=None, max_lag_hours=24):
    """Return a flat dict of counts and totals for one batch run.

    When `now` is given, the dict also has a "freshness" entry with the
    bronze and silver lag, and reconcile adds two freshness checks.
    """
    revenue_rows = [r for r in target_after if r["status"] not in NON_REVENUE_STATUSES]
    counts = {
        "batch": batch,
        "bronze_rows": len(bronze),
        "contract_checked": contract["checked"],
        "contract_invalid": contract["invalid"],
        "new_rows": len(new_rows),
        "old_rows_skipped": len(bronze) - len(new_rows),
        "rejects": len(rejects),
        "quality_input": quality["input_rows"],
        "quarantined": quality["quarantined_rows"],
        "merge_input": merge_stats["incoming"],
        "keys_touched": merge_stats["inserted"] + merge_stats["updated"] + merge_stats["unchanged"],
        "inserted": merge_stats["inserted"],
        "updated": merge_stats["updated"],
        "unchanged": merge_stats["unchanged"],
        "repeat_key_rows": merge_stats["repeat_key_rows"],
        "stale_skipped": merge_stats["stale_skipped"],
        "late_rows": merge_stats["late_rows"],
        "silver_before": len(target_before),
        "silver_after": len(target_after),
        "silver_revenue_rows": len(revenue_rows),
        "silver_revenue": sum((r["amount"] for r in revenue_rows), Decimal("0.00")),
        "gold_daily_orders": sum(d["orders"] for d in daily),
        "gold_daily_revenue": sum((d["revenue"] for d in daily), Decimal("0.00")),
        "gold_customer_orders": sum(c["orders"] for c in customers),
        "gold_customer_revenue": sum((c["revenue"] for c in customers), Decimal("0.00")),
    }
    if now is not None:
        counts["freshness"] = {
            "bronze": freshness.check(bronze, now, max_lag_hours),
            "silver": freshness.check(target_after, now, max_lag_hours, field="ingested_at"),
        }
    return counts


def reconcile(c):
    """Return a list of checks for one layer_counts dict."""
    def chk(name, left, right):
        return {"check": name, "left": left, "right": right, "ok": left == right}

    checks = [
        chk("contract saw every bronze row", c["contract_checked"], c["bronze_rows"]),
        chk("bronze = new + skipped by watermark",
            c["bronze_rows"], c["new_rows"] + c["old_rows_skipped"]),
        chk("new = rejects + quality input", c["new_rows"], c["rejects"] + c["quality_input"]),
        chk("quality input = quarantined + merge input",
            c["quality_input"], c["quarantined"] + c["merge_input"]),
        chk("merge input = keys touched + repeat key rows",
            c["merge_input"], c["keys_touched"] + c["repeat_key_rows"]),
        chk("silver after = before + inserted", c["silver_after"], c["silver_before"] + c["inserted"]),
        chk("gold daily orders = silver revenue rows", c["gold_daily_orders"], c["silver_revenue_rows"]),
        chk("gold customer orders = silver revenue rows",
            c["gold_customer_orders"], c["silver_revenue_rows"]),
        chk("gold daily revenue = silver revenue", c["gold_daily_revenue"], c["silver_revenue"]),
        chk("gold customer revenue = silver revenue", c["gold_customer_revenue"], c["silver_revenue"]),
    ]
    # Freshness checks: left is the lag in hours, right is the limit.
    for layer, f in c.get("freshness", {}).items():
        checks.append({"check": f"freshness {layer}", "left": f["lag_hours"],
                       "right": f["max_lag_hours"], "ok": f["ok"]})
    return checks


def build(batches):
    """Return the full summary for a list of layer_counts dicts."""
    runs = [{"counts": c, "checks": reconcile(c)} for c in batches]
    return {"runs": runs, "ok": all(k["ok"] for r in runs for k in r["checks"])}


def format_summary(summary):
    """Return text lines: one row of counts per batch, then any failed checks."""
    cols = ("bronze_rows", "new_rows", "rejects", "quarantined", "merge_input",
            "inserted", "updated", "stale_skipped", "late_rows", "silver_after")
    heads = ("bronze", "new", "reject", "quar", "merge", "ins", "upd", "stale", "late", "silver")
    lines = ["  " + f"{'batch':<16}" + "".join(f"{h:>7}" for h in heads)]
    for r in summary["runs"]:
        c = r["counts"]
        lines.append("  " + f"{c['batch']:<16}" + "".join(f"{c[k]:>7}" for k in cols))
    n_checks = sum(len(r["checks"]) for r in summary["runs"])
    bad = [(r["counts"]["batch"], k) for r in summary["runs"] for k in r["checks"] if not k["ok"]]
    lines.append(f"  reconciliation: {n_checks - len(bad)}/{n_checks} checks ok")
    for batch, k in bad:
        lines.append(f"  FAILED {batch}: {k['check']} ({k['left']} != {k['right']})")
    return lines


def to_json(summary):
    """Return the summary as JSON text. Decimals become strings."""
    return json.dumps(summary, indent=2, default=str)
