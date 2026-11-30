"""Data quality expectations for silver order rows.

Each expectation has a name, an action, a SQL constraint for the pipeline
and a Python predicate for local runs and tests. The actions follow the
pipeline expectation modes:

    warn  keep the row, count the failure
    drop  move the row to the quarantine table
    fail  stop the run

The SQL and the Python forms must say the same thing. Only the Python form
is tested locally.
"""

from collections import namedtuple
from decimal import Decimal

from .transforms import _parse_ts

Expectation = namedtuple("Expectation", "name action sql check")
ACTIONS = ("warn", "drop", "fail")

EXPECTATIONS = (
    Expectation(
        "amount_not_negative", "fail",
        "amount >= 0",
        lambda r: r["amount"] >= 0,
    ),
    Expectation(
        "amount_matches_price", "fail",
        "amount = quantity * unit_price",
        lambda r: r["amount"] == (r["unit_price"] * r["quantity"]).quantize(Decimal("0.01")),
    ),
    Expectation(
        "order_not_after_ingest", "drop",
        "order_ts <= ingested_at",
        # _parse_ts accepts text or datetime, aware or naive (Spark passes naive UTC).
        lambda r: r["ingested_at"] is None
        or _parse_ts(r["order_ts"]) <= _parse_ts(r["ingested_at"]),
    ),
    Expectation(
        "quantity_within_limit", "drop",
        "quantity <= 1000",
        lambda r: r["quantity"] <= 1000,
    ),
    Expectation(
        "quantity_typical", "warn",
        "quantity <= 100",
        lambda r: r["quantity"] <= 100,
    ),
)


class ExpectationFailed(RuntimeError):
    """A fail-level expectation broke. The report is attached."""

    def __init__(self, message, report):
        super().__init__(message)
        self.report = report


def sql_rules(action, expectations=EXPECTATIONS):
    """Return {name: sql} for one action, as the pipeline decorators want."""
    return {e.name: e.sql for e in expectations if e.action == action}


def failed_expectations(row, expectations=EXPECTATIONS):
    """Return the names of the expectations that this row breaks."""
    return [e.name for e in expectations if not e.check(row)]


def apply_expectations(rows, expectations=EXPECTATIONS, raise_on_fail=True):
    """Check every row. Return (kept_rows, quarantine_rows, report).

    A quarantine row holds the original row and the drop-level names it broke.
    """
    by_name = {e.name: e for e in expectations}
    failed = {e.name: 0 for e in expectations}
    kept, quarantine, fail_rows = [], [], 0
    for row in rows:
        names = failed_expectations(row, expectations)
        for n in names:
            failed[n] += 1
        actions = {by_name[n].action for n in names}
        if "fail" in actions:
            fail_rows += 1
        if "drop" in actions or "fail" in actions:
            quarantine.append({"row": row, "failed": names})
        else:
            kept.append(row)
    report = {
        "input_rows": len(rows),
        "kept_rows": len(kept),
        "quarantined_rows": len(quarantine),
        "fail_level_rows": fail_rows,
        "expectations": [
            {
                "name": e.name, "action": e.action, "constraint": e.sql,
                "failed": failed[e.name],
                "pass_rate": round(1 - failed[e.name] / len(rows), 4) if rows else 1.0,
            }
            for e in expectations
        ],
    }
    if fail_rows and raise_on_fail:
        raise ExpectationFailed(f"{fail_rows} row(s) broke a fail-level expectation", report)
    return kept, quarantine, report


def format_report(report):
    """Return the report as aligned text lines."""
    lines = [f"  {'expectation':<24}{'action':<7}{'failed':>7}{'pass rate':>11}"]
    for e in report["expectations"]:
        lines.append(f"  {e['name']:<24}{e['action']:<7}{e['failed']:>7}{e['pass_rate']:>11.2%}")
    lines.append(f"  input {report['input_rows']}, kept {report['kept_rows']}, "
                 f"quarantined {report['quarantined_rows']}")
    return lines
