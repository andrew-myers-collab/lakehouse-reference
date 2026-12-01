"""Data quality expectations for silver order rows.

Each expectation has a name, an action, a SQL constraint for the pipeline
and a Python predicate for local runs and tests. The actions follow the
pipeline expectation modes:

    warn  keep the row, count the failure
    drop  move the row to the quarantine table
    fail  stop the run

The SQL and the Python forms must say the same thing. sql_failures runs the
SQL form in an in-memory sqlite3 database, so a test can compare it with
the Python form for every row. The pipeline itself runs the SQL in Spark
and is not tested locally.
"""

import re
import sqlite3
from collections import namedtuple
from datetime import date, datetime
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


# Spark SQL function name -> sqlite3 function name. A rule that calls any
# other function is refused, so a new function cannot pass by accident.
SQLITE_FUNCTIONS = {"abs": "abs", "round": "round", "to_timestamp": "datetime"}


def _sqlite_value(value):
    """Convert a silver value to a sqlite value. Money becomes integer cents."""
    if isinstance(value, Decimal):
        return int(value * 100)
    if isinstance(value, str) and re.match(r"\d{4}-\d\d-\d\dT", value):
        value = _parse_ts(value) or value  # ingested_at is ISO text in silver rows
    if isinstance(value, datetime):
        # One text form for every timestamp, so text order is time order.
        return _parse_ts(value).strftime("%Y-%m-%d %H:%M:%S.%f")
    if isinstance(value, date):
        return value.isoformat()
    return value


def _to_sqlite(sql, functions):
    for name in re.findall(r"\b([A-Za-z_]\w*)\s*\(", sql):
        if name.lower() not in functions:
            raise ValueError(f"SQL function {name!r} has no sqlite substitute: {sql}")
    return re.sub(r"\b([A-Za-z_]\w*)(\s*\()",
                  lambda m: functions[m.group(1).lower()] + m.group(2), sql)


def sql_failures(rows, action, rules=None, functions=SQLITE_FUNCTIONS):
    """Run the SQL form of one action's rules in sqlite3, one entry per row.

    Return a list parallel to rows: the names of the rules the row breaks.
    Money columns are stored as integer cents, so only compare them with
    each other or with 0. A NULL result counts as a pass, as in the Python form.
    Pass rules to test other SQL; the default is sql_rules(action).
    """
    rules = sql_rules(action) if rules is None else rules
    failed = [[] for _ in rows]
    if not rows:
        return failed
    cols = list(rows[0])
    db = sqlite3.connect(":memory:")
    try:
        db.execute(f"CREATE TABLE orders ({', '.join(cols)})")
        db.executemany(
            f"INSERT INTO orders VALUES ({', '.join('?' * len(cols))})",
            [[_sqlite_value(r[c]) for c in cols] for r in rows])
        for name, sql in rules.items():
            query = f"SELECT rowid FROM orders WHERE NOT ({_to_sqlite(sql, functions)})"
            for (rowid,) in db.execute(query):
                failed[rowid - 1].append(name)
    finally:
        db.close()
    return failed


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
