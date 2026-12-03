"""Freshness check: how old is the newest row of a table?

check compares the newest timestamp in a field with `now`. The table is
fresh when the lag is not more than max_lag_hours. A table with no usable
timestamp is not fresh. A timestamp in the future gives a lag of zero.
"""

from datetime import datetime

from .transforms import _parse_ts


def _as_utc(value):
    if isinstance(value, datetime):
        return _parse_ts(value.isoformat())
    return _parse_ts(value)


def check(rows, now, max_lag_hours, field="_ingested_at"):
    """Return a dict: newest, lag_hours, max_lag_hours and ok.

    `now` is a datetime or an ISO 8601 text. Naive values count as UTC.
    Silver rows use field="ingested_at".
    """
    now_ts = _as_utc(now)
    if now_ts is None:
        raise ValueError(f"now is not a timestamp: {now!r}")
    stamps = [t for t in (_parse_ts(r.get(field)) for r in rows) if t is not None]
    if not stamps:
        return {"newest": None, "lag_hours": None, "max_lag_hours": max_lag_hours, "ok": False}
    newest = max(stamps)
    lag = max((now_ts - newest).total_seconds() / 3600, 0.0)
    return {
        "newest": newest.isoformat().replace("+00:00", "Z"),
        "lag_hours": round(lag, 2),
        "max_lag_hours": max_lag_hours,
        "ok": lag <= max_lag_hours,
    }
