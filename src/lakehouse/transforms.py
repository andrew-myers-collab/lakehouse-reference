"""Pure Python transforms for the orders lakehouse.

These functions hold the business rules for the bronze, silver and gold
layers. They use only the standard library, so the unit tests run without
Spark. The pipeline in src/pipelines/orders_pipeline.py calls the same
functions, so one set of rules applies locally and in Databricks.
"""

from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

VALID_STATUSES = {"PLACED", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED"}
# These statuses do not count as revenue in the gold layer.
NON_REVENUE_STATUSES = {"CANCELLED", "RETURNED"}

SILVER_FIELDS = (
    "order_id", "customer_id", "sku", "order_ts", "order_date",
    "quantity", "unit_price", "amount", "status", "ingested_at",
)


def to_bronze(record, source_file, ingested_at):
    """Return the raw record plus ingest metadata. Bronze keeps bad rows."""
    row = dict(record)
    row["_source_file"] = source_file
    row["_ingested_at"] = ingested_at
    return row


def _text(value):
    if value is None:
        return None
    value = str(value).strip()
    return value or None


def _parse_ts(value):
    """Parse an ISO 8601 timestamp. Naive values are treated as UTC."""
    value = _text(value)
    if value is None:
        return None
    try:
        ts = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _money(value):
    try:
        amount = Decimal(str(value).strip())
    except (InvalidOperation, AttributeError):
        return None
    if not amount.is_finite():
        return None
    return amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def reject_reason(record):
    """Return why a bronze record fails silver rules, or None if it passes."""
    if _text(record.get("order_id")) is None:
        return "missing order_id"
    if _text(record.get("customer_id")) is None:
        return "missing customer_id"
    if _text(record.get("sku")) is None:
        return "missing sku"
    if _parse_ts(record.get("order_ts")) is None:
        return "bad order_ts"
    try:
        qty = int(str(record.get("quantity")).strip())
    except ValueError:
        return "bad quantity"
    if qty <= 0:
        return "quantity not positive"
    price = _money(record.get("unit_price"))
    if price is None or price < 0:
        return "bad unit_price"
    status = (_text(record.get("status")) or "").upper()
    if status not in VALID_STATUSES:
        return "unknown status"
    return None


def clean_order(record):
    """Return a typed, normalized silver row, or None if the record fails."""
    if reject_reason(record) is not None:
        return None
    ts = _parse_ts(record["order_ts"])
    qty = int(str(record["quantity"]).strip())
    price = _money(record["unit_price"])
    return {
        "order_id": _text(record["order_id"]).upper(),
        "customer_id": _text(record["customer_id"]).upper(),
        "sku": _text(record["sku"]).upper(),
        "order_ts": ts,
        "order_date": ts.date(),
        "quantity": qty,
        "unit_price": price,
        "amount": (price * qty).quantize(Decimal("0.01")),
        "status": _text(record["status"]).upper(),
        "ingested_at": record.get("_ingested_at"),
    }


def dedupe_latest(rows, key="order_id", order_by="ingested_at", tie_break=("source_file",)):
    """Keep one row per key: the row that sorts last by order_by, then tie_break.

    A missing or None field counts as an empty string. With no ties the
    result is the same as before. If every sort field is equal, the row
    that comes last in the input wins.
    """
    def rank(row):
        return tuple(row.get(f) or "" for f in (order_by, *tie_break))

    latest = {}
    for row in rows:
        k = row[key]
        if k not in latest or rank(row) >= rank(latest[k]):
            latest[k] = row
    return [latest[k] for k in sorted(latest)]


def to_silver(bronze_rows):
    """Clean and dedupe bronze rows. Return (silver_rows, rejects)."""
    good, rejects = [], []
    for row in bronze_rows:
        reason = reject_reason(row)
        if reason:
            rejects.append({"record": row, "reason": reason})
        else:
            clean = clean_order(row)
            # The source file breaks ties in dedupe. It is not a silver field.
            clean["source_file"] = row.get("_source_file")
            good.append(clean)
    silver = dedupe_latest(good)
    for row in silver:
        del row["source_file"]
    return silver, rejects


# Gold aggregations as data. The pipeline builds its groupBy from this, and
# a test computes the same spec in plain Python. Each aggregate is
# (alias, function, column); a column of None means "all rows".
GOLD_SPEC = {
    "daily_revenue": {
        "group_by": ("order_date",),
        "aggregates": (("orders", "count", None), ("units", "sum", "quantity"),
                       ("revenue", "sum", "amount")),
    },
    "customer_summary": {
        "group_by": ("customer_id",),
        "aggregates": (("orders", "count", None), ("revenue", "sum", "amount"),
                       ("last_order_ts", "max", "order_ts")),
    },
}


def gold_spec():
    """Return the gold group keys and aggregates as data."""
    return {name: {"group_by": tuple(s["group_by"]), "aggregates": tuple(s["aggregates"])}
            for name, s in GOLD_SPEC.items()}


def daily_revenue(silver_rows):
    """Gold: one row per order_date with order count, units and revenue."""
    acc = defaultdict(lambda: {"orders": 0, "units": 0, "revenue": Decimal("0.00")})
    for row in silver_rows:
        if row["status"] in NON_REVENUE_STATUSES:
            continue
        day = acc[row["order_date"]]
        day["orders"] += 1
        day["units"] += row["quantity"]
        day["revenue"] += row["amount"]
    return [{"order_date": d, **acc[d]} for d in sorted(acc)]


def customer_summary(silver_rows):
    """Gold: one row per customer with revenue, order count and last order."""
    acc = {}
    for row in silver_rows:
        if row["status"] in NON_REVENUE_STATUSES:
            continue
        c = acc.setdefault(row["customer_id"], {
            "orders": 0, "revenue": Decimal("0.00"), "last_order_ts": row["order_ts"],
        })
        c["orders"] += 1
        c["revenue"] += row["amount"]
        c["last_order_ts"] = max(c["last_order_ts"], row["order_ts"])
    return sorted(
        ({"customer_id": k, **v} for k, v in acc.items()),
        key=lambda r: (-r["revenue"], r["customer_id"]),
    )
