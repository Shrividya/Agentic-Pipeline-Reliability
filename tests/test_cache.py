from datetime import UTC, datetime, timedelta

from apr import cache

NOW = datetime(2026, 1, 10, tzinfo=UTC)


def test_fresh_entry_is_returned():
    raw = cache.dump({"root_cause": "x"}, now=NOW - timedelta(days=1))
    assert cache.load(raw, ttl_days=7, now=NOW)["report"] == {"root_cause": "x"}


def test_expired_entry_is_ignored():
    raw = cache.dump({"root_cause": "x"}, now=NOW - timedelta(days=8))
    assert cache.load(raw, ttl_days=7, now=NOW) is None


def test_legacy_or_corrupt_entries_count_as_expired():
    assert cache.load('{"report": {"root_cause": "x"}, "stats": {}}', now=NOW) is None
    assert cache.load("not json", now=NOW) is None
    assert cache.load(None, now=NOW) is None
