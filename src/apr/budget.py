
"""Daily LLM spend ledger with reserve-then-settle accounting.

A plain read-modify-write on a counter loses updates when runs overlap, and checking the budget only
after an agent has already spent lets concurrent incidents overshoot it. Instead each incident:

1. reserves its worst-case cost BEFORE the agent pod starts (refused if it would exceed the limit);
2. settles after the pod finishes: the reservation is replaced by the actual cost.

The ledger is one JSON document in a key-value store (an Airflow Variable). It is not atomic by itself:
the caller must serialize reserve() and settle() calls, which the DAGs do with a one-slot Airflow pool
(`apr_budget`). A run killed between reserve and settle leaks its reservation until the day rolls over.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime


class BudgetLedger:
    def __init__(self, get: Callable[[], str | None], put: Callable[[str], None], limit_usd: float,
                 today: Callable[[], str] | None = None) -> None:
        self._get, self._put, self.limit = get, put, limit_usd
        self._today = today or (lambda: f"{datetime.now(UTC):%Y%m%d}")

    def _load(self) -> dict:
        raw = self._get()
        state = json.loads(raw) if raw else {}
        if state.get("day") != self._today():  # new day: start clean
            state = {"day": self._today(), "spent": 0.0, "reserved": 0.0}
        return state

    def _save(self, state: dict) -> None:
        self._put(json.dumps(state))

    def reserve(self, amount: float) -> bool:
        """Reserve `amount` if spent + reserved + amount stays within the limit."""
        state = self._load()
        if state["spent"] + state["reserved"] + amount > self.limit:
            return False
        state["reserved"] += amount
        self._save(state)
        return True

    def settle(self, reserved: float, actual: float) -> None:
        """Replace a reservation with the actual cost."""
        state = self._load()
        state["reserved"] = max(0.0, state["reserved"] - reserved)
        state["spent"] += actual
        self._save(state)

    def snapshot(self) -> dict:
        return self._load()
