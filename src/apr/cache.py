"""Incident fix cache entries with a time-to-live.

A fix that was applied (automatically or after human approval) is reused for the same failure fingerprint,
but an entry must not live forever: the upstream behaviour it was verified against may have changed.
Entries without a timestamp (written by older versions) are treated as expired.
"""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime, timedelta

DEFAULT_TTL_DAYS = 7.0


def key(fingerprint: str) -> str:
    """Airflow Variable that holds the applied fix for one failure fingerprint."""
    return f"apr_cache_{fingerprint}"


def ttl_days_from_env() -> float:
    return float(os.environ.get("APR_CACHE_TTL_DAYS", DEFAULT_TTL_DAYS))


def dump(report: dict, now: datetime | None = None) -> str:
    return json.dumps({"report": report, "stats": {}, "cached_at": (now or datetime.now(UTC)).isoformat()})


def load(raw: str | None, ttl_days: float = DEFAULT_TTL_DAYS, now: datetime | None = None) -> dict | None:
    """Return the cached entry if present and younger than the TTL, otherwise None."""
    if not raw:
        return None
    try:
        entry = json.loads(raw)
        cached_at = datetime.fromisoformat(entry["cached_at"])
    except (ValueError, KeyError, TypeError):
        return None
    if cached_at.tzinfo is None:
        cached_at = cached_at.replace(tzinfo=UTC)
    if (now or datetime.now(UTC)) - cached_at > timedelta(days=ttl_days):
        return None
    return entry
