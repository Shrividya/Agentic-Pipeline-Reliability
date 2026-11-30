import json

import pytest

from apr.agent.config import AgentConfig
from apr.agent.loop import run_agent
from apr.core.contract import check_batch
from apr.core.evidence import PiiLeak, backstop_scan, build_evidence
from apr.core.policy import decide
from apr.core.sqlsandbox import SqlError, run_select
from apr.core.synthetic import FAULTS, ORDERS_CONTRACT, generate_batch
from apr.core.verify import verify_fix

KEY = b"test-key"
EXPECT = {  # fault -> expected action under the offline backend
    "schema_drift": "auto_remediate",
    "type_drift": "auto_remediate",
    "duplicate_keys": "require_approval",
    "null_spike": "escalate",
    "empty_batch": "escalate",
}


def _incident(fault):
    rows = generate_batch(fault)
    viol = check_batch(rows, ORDERS_CONTRACT)
    return rows, viol, build_evidence("inc-1", rows, ORDERS_CONTRACT, viol, KEY)


def test_healthy_has_no_violations():
    assert check_batch(generate_batch("healthy"), ORDERS_CONTRACT) == []


@pytest.mark.parametrize("fault", [f for f in FAULTS if f != "healthy"])
def test_faults_detected_and_decided(fault):
    rows, viol, ev = _incident(fault)
    assert viol
    report, stats = run_agent(ev, AgentConfig(backend="offline"))
    assert stats.cost_usd == 0 and not stats.used_llm
    # Gate verifies against FULL rows, not agent claims.
    v = verify_fix(rows, report.fix_sql, ORDERS_CONTRACT)
    assert decide(report, v).action == EXPECT[fault]


def test_raw_pii_never_in_evidence():
    rows, _, ev = _incident("schema_drift")
    payload = ev.model_dump_json()
    assert "@example.com" not in payload
    assert "Test St" not in payload  # sensitive column dropped
    assert "<customer_email:" in payload
    assert rows[0]["customer_email"] not in payload


def test_backstop_blocks_leak():
    with pytest.raises(PiiLeak):
        backstop_scan(json.dumps({"x": "bob@corp.com"}))


@pytest.mark.parametrize("sql", [
    "DROP TABLE batch", "SELECT 1; DROP TABLE batch", "PRAGMA table_info(batch)",
    "ATTACH DATABASE 'x.db' AS x", "WITH a AS (SELECT 1) INSERT INTO batch VALUES (1)",
    "SELECT load_extension('x')",
])
def test_sql_sandbox_rejects_writes(sql):
    with pytest.raises(SqlError):
        run_select(generate_batch("healthy", 3), sql)


def test_agent_never_trusted_unverified_fix():
    from apr.core.schemas import AgentReport

    rows = generate_batch("null_spike")
    bad = AgentReport(root_cause="x", fix_sql='SELECT * FROM batch', confidence=1.0)
    v = verify_fix(rows, bad.fix_sql, ORDERS_CONTRACT)
    assert decide(bad, v).action == "escalate"


def test_budget_exceeded_forces_escalation():
    rows, _, ev = _incident("schema_drift")
    report, _ = run_agent(ev, AgentConfig())
    v = verify_fix(rows, report.fix_sql, ORDERS_CONTRACT)
    assert decide(report, v, budget_exceeded=True).action == "escalate"


def test_timestamps_survive_redaction_but_phone_numbers_in_free_text_do_not():
    rows, _, ev = _incident("schema_drift")
    assert ev.sample_rows[0]["created_at"] == rows[0]["created_at"]  # dates are not phone numbers
    from apr.core.evidence import scrub_text

    assert "<phone:" in scrub_text("call 415-555-0134 now", KEY)


def test_sample_includes_the_rows_that_caused_the_violation():
    """Replayed duplicates sit at the END of the batch; a head-of-batch sample would never show them."""
    rows, _, ev = _incident("duplicate_keys")
    ids = [r["order_id"] for r in ev.sample_rows]
    assert len(ev.sample_rows) <= 50 and len(ids) != len(set(ids))  # duplicates are visible

    _, _, nulls = _incident("null_spike")
    assert any(r["customer_id"] is None for r in nulls.sample_rows)
