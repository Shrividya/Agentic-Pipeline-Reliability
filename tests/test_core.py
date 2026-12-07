import json

import pytest

from apr.agent.config import AgentConfig
from apr.agent.loop import run_agent
from apr.core.contract import check_batch
from apr.core.evidence import PiiLeak, backstop_scan, build_evidence
from apr.core.policy import decide
from apr.core.sqlsandbox import SqlError, run_select
from apr.core.synthetic import FAULTS, TRANSACTIONS_CONTRACT, generate_batch
from apr.core.verify import verify_fix

KEY = b"test-key"
EXPECT = {  # fault -> expected action under the offline backend
    "schema_drift": "auto_remediate",
    "type_drift": "auto_remediate",
    "duplicate_keys": "require_approval",
    "null_spike": "escalate",
    "empty_batch": "escalate",
    "epoch_timestamps": "escalate",  # no rule covers it; only the LLM path can propose a fix
}


def _incident(fault):
    rows = generate_batch(fault)
    viol = check_batch(rows, TRANSACTIONS_CONTRACT)
    return rows, viol, build_evidence("inc-1", rows, TRANSACTIONS_CONTRACT, viol, KEY)


def test_healthy_has_no_violations():
    assert check_batch(generate_batch("healthy"), TRANSACTIONS_CONTRACT) == []


@pytest.mark.parametrize("fault", [f for f in FAULTS if f != "healthy"])
def test_faults_detected_and_decided(fault):
    rows, viol, ev = _incident(fault)
    assert viol
    report, stats = run_agent(ev, AgentConfig(backend="offline"))
    assert stats.cost_usd == 0 and not stats.used_llm
    # Gate verifies against FULL rows, not agent claims.
    v = verify_fix(rows, report.fix_sql, TRANSACTIONS_CONTRACT)
    assert decide(report, v).action == EXPECT[fault]


def test_raw_pii_never_in_evidence():
    rows, _, ev = _incident("schema_drift")
    assert set(ev.withheld_columns) == {"auth_code", "card_present", "merchant_id", "terminal_id", "store_location"}
    payload = ev.model_dump_json()
    assert all(c not in r for r in ev.sample_rows for c in ev.withheld_columns)  # dropped entirely
    for col in ("auth_code", "merchant_id", "terminal_id", "store_location"):
        assert not any(str(r[col]) in payload for r in rows[:50] if col in r), col  # raw values never leak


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
    v = verify_fix(rows, bad.fix_sql, TRANSACTIONS_CONTRACT)
    assert decide(bad, v).action == "escalate"


def test_budget_exceeded_forces_escalation():
    rows, _, ev = _incident("schema_drift")
    report, _ = run_agent(ev, AgentConfig())
    v = verify_fix(rows, report.fix_sql, TRANSACTIONS_CONTRACT)
    assert decide(report, v, budget_exceeded=True).action == "escalate"


def test_timestamps_survive_redaction_but_phone_numbers_in_free_text_do_not():
    rows, _, ev = _incident("schema_drift")
    assert ev.sample_rows[0]["timestamp"] == rows[0]["timestamp"]  # dates are not phone numbers
    from apr.core.evidence import scrub_text

    assert "<phone:" in scrub_text("call 415-555-0134 now", KEY)


def test_sample_includes_the_rows_that_caused_the_violation():
    """Duplicates sit at the end of the batch and must still appear in the sample."""
    rows, _, ev = _incident("duplicate_keys")
    ids = [r["transaction_id"] for r in ev.sample_rows]
    assert len(ev.sample_rows) <= 50 and len(ids) != len(set(ids))  # duplicates are visible

    # merchant_id is sensitive, so a null spike on it is reported without exposing the column at all.
    _, viol, nulls = _incident("null_spike")
    assert any(v.kind == "null_spike" and v.column == "merchant_id" for v in nulls.violations)
    assert all("merchant_id" not in r for r in nulls.sample_rows)


def test_card_present_must_be_a_real_bool_but_a_sqlite_fix_may_return_0_1():
    rows = generate_batch("healthy", 5)
    assert all(isinstance(r["card_present"], bool) for r in rows)
    rows[0]["card_present"] = 1  # upstream sent an int: that is a violation in raw data
    assert any(v.kind == "type_mismatch" and v.column == "card_present"
               for v in check_batch(rows, TRANSACTIONS_CONTRACT))
    # a fix that passes the column through returns SQLite's 0/1 and must still verify
    healthy = generate_batch("healthy", 5)
    cols = ", ".join(f'"{c}"' for c in TRANSACTIONS_CONTRACT.column_names)
    assert verify_fix(healthy, f"SELECT {cols} FROM batch", TRANSACTIONS_CONTRACT).passed


def _select(overrides: dict[str, str]) -> str:
    cols = ", ".join(f'{overrides[c]} AS "{c}"' if c in overrides else f'"{c}"'
                     for c in TRANSACTIONS_CONTRACT.column_names)
    return f"SELECT {cols} FROM batch"


def test_fix_that_overwrites_values_is_not_auto_applied():
    """Row count and contract both pass, but the amounts are replaced by a constant."""
    from apr.core.schemas import AgentReport

    rows = generate_batch("type_drift")
    sql = _select({"total_amount": "0.0"})
    v = verify_fix(rows, sql, TRANSACTIONS_CONTRACT)
    assert v.passed and v.rows_out == v.rows_in and v.altered_columns == ["total_amount"]
    d = decide(AgentReport(root_cause="x", fix_sql=sql, confidence=0.99), v)
    assert d.action == "require_approval" and "total_amount" in d.reason


def test_swapping_or_reordering_counts_as_altered_but_casts_and_renames_do_not():
    rows = generate_batch("healthy")
    swapped = verify_fix(rows, _select({"status": '"transaction_type"'}), TRANSACTIONS_CONTRACT)
    assert swapped.altered_columns == ["status"]
    reordered = verify_fix(rows, _select({}) + " ORDER BY total_amount", TRANSACTIONS_CONTRACT)
    assert "transaction_id" in reordered.altered_columns
    # the rule-based fixes for rename and currency text keep every value
    for fault in ("schema_drift", "type_drift"):
        r, _, ev = _incident(fault)
        report, _ = run_agent(ev, AgentConfig())
        assert verify_fix(r, report.fix_sql, TRANSACTIONS_CONTRACT).altered_columns == []


def test_runaway_sql_is_stopped():
    rows = generate_batch("healthy", 5)
    with pytest.raises(SqlError, match="time limit"):
        run_select(rows, "WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM r) SELECT count(*) FROM r",
                   timeout_s=0.5)
    with pytest.raises(SqlError, match="too big"):
        run_select(rows, "SELECT zeroblob(100000000)")
    with pytest.raises(SqlError):
        run_select(rows, None)  # type: ignore[arg-type]


def test_email_pseudonym_ignores_case_and_surrounding_whitespace():
    from apr.core.evidence import pseudonym

    key = b"k"
    assert pseudonym("Jane@X.com", "email", key) == pseudonym(" jane@x.com ", "email", key)
    assert pseudonym("Jane", "str", key) != pseudonym("jane", "str", key)  # non-emails stay case-sensitive


def test_duplicate_check_treats_emails_differing_only_by_case_as_duplicates():
    from apr.core.schemas import Contract

    contract = Contract(name="t", key="email", columns=[{"name": "email", "type": "str", "pii": "direct"}])
    rows = [{"email": "Jane@X.com"}, {"email": " jane@x.com "}, {"email": "bob@x.com"}]
    viol = check_batch(rows, contract)
    assert [(v.kind, v.detail) for v in viol] == [("duplicate_key", "1 duplicates")]


def _email_keyed_rows(emails):
    from apr.core.schemas import Contract

    contract = Contract(name="t", key="email", columns=[
        {"name": "email", "type": "str", "pii": "none"}, {"name": "n", "type": "int", "pii": "none"}])
    return contract, [{"email": e, "n": i} for i, e in enumerate(emails)]


def test_rules_dedupe_fix_collapses_emails_that_differ_only_by_case():
    from apr.core.rules import classify
    from apr.core.verify import verify_fix

    contract, rows = _email_keyed_rows(["Jane@X.com", "jane@x.com", " JANE@x.com", "bob@x.com"])
    ev = build_evidence("inc-1", rows, contract, check_batch(rows, contract), KEY)
    report = classify(ev)
    assert report is not None and "GROUP BY" in report.fix_sql
    v = verify_fix(rows, report.fix_sql, contract)
    assert v.passed and v.rows_out == 2


def test_rules_dedupe_fix_keeps_non_email_keys_case_sensitive():
    from apr.core.rules import classify
    from apr.core.verify import verify_fix

    contract, rows = _email_keyed_rows(["TX-a", "TX-A", "TX-a"])
    ev = build_evidence("inc-1", rows, contract, check_batch(rows, contract), KEY)
    v = verify_fix(rows, classify(ev).fix_sql, contract)
    assert v.passed and v.rows_out == 2  # TX-a duplicate removed; TX-A is a different key
