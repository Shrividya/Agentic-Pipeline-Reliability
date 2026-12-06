from apr.agent.config import AgentConfig
from apr.agent.loop import run_agent
from apr.core.contract import check_batch
from apr.core.evidence import build_evidence
from apr.core.heal import fix_key, heal
from apr.core.synthetic import TRANSACTIONS_CONTRACT as C
from apr.core.synthetic import generate_batch


def _rules_fix(fault):
    rows = generate_batch(fault)
    ev = build_evidence("t", rows, C, check_batch(rows, C), b"k")
    return rows, run_agent(ev, AgentConfig())[0].fix_sql


def test_rule_fixes_heal_their_own_fault():
    for fault in ("schema_drift", "type_drift"):
        rows, fix = _rules_fix(fault)
        healed = heal(rows, fix, C)
        assert healed is not None and check_batch(healed, C) == [] and len(healed) == len(rows)
        assert all(isinstance(r["card_present"], bool) for r in healed)  # SQLite 0/1 mapped back


def test_duplicate_fix_drops_the_replayed_rows():
    rows, fix = _rules_fix("duplicate_keys")
    healed = heal(rows, fix, C)
    assert healed is not None and len(healed) == 100 < len(rows)


def test_heal_refuses_a_missing_wrong_or_broken_fix():
    rows, fix = _rules_fix("schema_drift")
    assert heal(rows, None, C) is None
    assert heal(generate_batch("type_drift"), fix, C) is None  # fix for another fault does not repair it
    assert heal(rows, "DROP TABLE batch", C) is None
    assert heal(rows, "SELECT nope FROM batch", C) is None


def test_fix_key_is_a_safe_stable_variable_name():
    k = fix_key("manual__2026-12-06T01:12:57.123+00:00")
    assert k == fix_key("manual__2026-12-06T01:12:57.123+00:00") and k.replace("_", "").isalnum()
    assert k != fix_key("other")
