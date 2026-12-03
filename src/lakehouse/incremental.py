"""Incremental, idempotent merge of silver orders with a watermark.

Each run does three things:

1. select_new keeps only bronze rows ingested after the stored watermark,
   then moves the watermark to the newest ingest time it saw.
2. merge upserts clean rows by key. A row with an older sequence value than
   the stored row is skipped as stale, so a replay can never move a row back.
3. The event watermark is the newest order_ts already in the target. A row
   whose order_ts is more than LATENESS behind it is late. Late rows are
   merged, not dropped. Their order dates are reported as reopened so gold
   can rebuild those days. The first load has no event watermark, so
   nothing in it is late.

Run the same batch twice and the second run changes nothing. The pipeline
gets the same behavior from an auto CDC flow keyed on KEYS and sequenced
by SEQUENCE_BY, and it calls is_late to fill the late-arrival audit table.
"""

from datetime import datetime, timedelta, timezone

from .transforms import _parse_ts

KEYS = ("order_id",)
SEQUENCE_BY = "ingested_at"
LATENESS = timedelta(days=3)
_MIN = datetime.min.replace(tzinfo=timezone.utc)


def _seq(row):
    return _parse_ts(row.get(SEQUENCE_BY)) or _MIN


def event_watermark(target_rows):
    """Return the newest order_ts in the target, or None when it is empty."""
    return max((r["order_ts"] for r in target_rows), default=None)


def is_late(order_ts, watermark, lateness=LATENESS):
    """True when order_ts is more than `lateness` behind the event watermark."""
    if order_ts is None or watermark is None:
        return False
    return order_ts < watermark - lateness


def select_new(bronze_rows, watermark):
    """Return (rows ingested after watermark, new watermark as ISO text)."""
    wm = _parse_ts(watermark) if watermark else None
    new, newest = [], wm
    for row in bronze_rows:
        ts = _parse_ts(row.get("_ingested_at"))
        if ts is None:
            raise ValueError(f"bronze row has no usable _ingested_at: {row!r}")
        if wm is None or ts > wm:
            new.append(row)
            newest = ts if newest is None else max(newest, ts)
    new_wm = newest.isoformat().replace("+00:00", "Z") if newest else watermark
    return new, new_wm


def _key(row):
    return tuple(row[k] for k in KEYS)


def merge(target_rows, incoming_rows, lateness=LATENESS):
    """Upsert incoming silver rows into the target. Return (rows, stats).

    The input target list is not changed. On equal sequence values the later
    incoming row wins, which matches transforms.dedupe_latest.
    """
    before = {_key(r): r for r in target_rows}
    after = dict(before)
    wm = event_watermark(target_rows)
    stale = 0
    for row in incoming_rows:
        k = _key(row)
        cur = after.get(k)
        if cur is not None and _seq(row) < _seq(cur):
            stale += 1
            continue
        after[k] = row
    inserted = {k for k in after if k not in before}
    updated = {k for k in after if k in before and after[k] != before[k]}
    touched = {_key(r) for r in incoming_rows}
    late = [after[k] for k in inserted | updated if is_late(after[k]["order_ts"], wm, lateness)]
    reopened = sorted({r["order_date"] for r in late})
    stats = {
        "incoming": len(incoming_rows),
        "inserted": len(inserted),
        "updated": len(updated),
        "unchanged": len(touched) - len(inserted) - len(updated),
        "repeat_key_rows": len(incoming_rows) - len(touched),
        "stale_skipped": stale,
        "late_rows": len(late),
        "event_watermark": wm.isoformat().replace("+00:00", "Z") if wm else None,
        "reopened_dates": [d.isoformat() for d in reopened],
        "target_rows": len(after),
    }
    return [after[k] for k in sorted(after)], stats


def reopened_days(merge_stats):
    """Return the sorted, unique ISO order dates that gold must rebuild.

    Reads the reopened_dates list of a merge stats dict. A missing or empty
    list gives an empty result.
    """
    return sorted(set(merge_stats.get("reopened_dates") or ()))
