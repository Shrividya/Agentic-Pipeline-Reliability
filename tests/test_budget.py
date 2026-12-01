from apr.budget import BudgetLedger


class Store:
    def __init__(self):
        self.value = None

    def get(self):
        return self.value

    def put(self, v):
        self.value = v


def _ledger(limit=1.0, day="20260101", store=None):
    store = store or Store()
    return BudgetLedger(store.get, store.put, limit, today=lambda: day), store


def test_reservation_is_refused_when_it_would_exceed_the_limit():
    ledger, _ = _ledger(limit=0.5)
    assert ledger.reserve(0.2) and ledger.reserve(0.2)
    assert not ledger.reserve(0.2)  # 0.4 reserved + 0.2 > 0.5


def test_reservations_count_before_any_money_is_spent():
    """Concurrent incidents cannot overshoot: each reserves worst case up front."""
    ledger, _ = _ledger(limit=0.45)
    granted = [ledger.reserve(0.2) for _ in range(5)]
    assert granted == [True, True, False, False, False]


def test_settle_replaces_reservation_with_actual_cost():
    ledger, _ = _ledger(limit=1.0)
    ledger.reserve(0.2)
    ledger.settle(reserved=0.2, actual=0.03)
    snap = ledger.snapshot()
    assert snap["reserved"] == 0 and snap["spent"] == 0.03
    assert ledger.reserve(0.9)  # the unused 0.17 was freed


def test_new_day_starts_clean():
    store = Store()
    day1, _ = _ledger(limit=0.3, day="20260101", store=store)
    day1.reserve(0.3)
    day2, _ = _ledger(limit=0.3, day="20260102", store=store)
    assert day2.snapshot() == {"day": "20260102", "spent": 0.0, "reserved": 0.0}
    assert day2.reserve(0.3)


def test_settle_never_makes_reservation_negative():
    ledger, _ = _ledger()
    ledger.settle(reserved=5.0, actual=0.0)
    assert ledger.snapshot()["reserved"] == 0.0
