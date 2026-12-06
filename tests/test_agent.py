import importlib.util
import json
from pathlib import Path

import pytest

from apr.agent.config import AgentConfig
from apr.agent.llm import ToolCall, Turn
from apr.agent.loop import run_agent
from apr.core.contract import check_batch
from apr.core.evidence import build_evidence
from apr.core.policy import assess_risk, decide
from apr.core.schemas import AgentReport, Verification
from apr.core.synthetic import TRANSACTIONS_CONTRACT, generate_batch

KEY = b"test-key"


def _evidence(fault):
    rows = generate_batch(fault)
    return build_evidence("t", rows, TRANSACTIONS_CONTRACT, check_batch(rows, TRANSACTIONS_CONTRACT), KEY)


class ScriptedBackend:
    """Replays a fixed list of turns; used to exercise the loop without an LLM."""

    def __init__(self, turns):
        self.turns = list(turns)
        self.calls = 0

    def step(self, messages):
        self.calls += 1
        return self.turns.pop(0) if self.turns else Turn(tool_calls=[ToolCall("x", "run_sql", {"sql": "SELECT 1"})],
                                                         tokens_in=100, tokens_out=10, raw_content=[])


def test_loop_stops_at_step_budget():
    backend = ScriptedBackend([])
    cfg = AgentConfig(backend="anthropic", rules_first=False, max_steps=3)
    report, stats = run_agent(_evidence("null_spike"), cfg, backend)
    assert backend.calls == 3 and stats.stop_reason == "max_steps"
    assert report.fix_sql is None and report.confidence == 0


def test_loop_stops_at_token_budget():
    cfg = AgentConfig(backend="anthropic", rules_first=False, max_steps=50, max_total_tokens=250)
    _, stats = run_agent(_evidence("null_spike"), cfg, ScriptedBackend([]))
    assert stats.stop_reason == "token_budget" and stats.cost_usd > 0


def test_loop_returns_submitted_report():
    submit = Turn(tool_calls=[ToolCall("1", "submit_report", {"root_cause": "x", "fix_sql": None, "confidence": 0.3})],
                  raw_content=[])
    report, stats = run_agent(_evidence("null_spike"), AgentConfig(rules_first=False), ScriptedBackend([submit]))
    assert report.root_cause == "x" and stats.stop_reason == "submitted"


def test_rules_first_makes_no_backend_call():
    backend = ScriptedBackend([])
    _, stats = run_agent(_evidence("schema_drift"), AgentConfig(), backend)
    assert backend.calls == 0 and stats.stop_reason == "rules_first"


@pytest.mark.parametrize(("rows_out", "sql", "risk"), [
    (100, "SELECT a AS b FROM batch", "low"),
    (90, "SELECT a FROM batch", "medium"),
    (100, "SELECT a FROM batch WHERE a > 0", "medium"),
])
def test_risk_tiers(rows_out, sql, risk):
    v = Verification(ran=True, passed=True, rows_in=100, rows_out=rows_out)
    assert assess_risk(AgentReport(root_cause="x", fix_sql=sql, confidence=0.9), v) == risk


def test_low_confidence_needs_approval_even_when_low_risk():
    v = Verification(ran=True, passed=True, rows_in=10, rows_out=10)
    d = decide(AgentReport(root_cause="x", fix_sql="SELECT 1", confidence=0.4), v)
    assert d.action == "require_approval"


def test_telemetry_failure_never_raises(monkeypatch):
    import sys

    from apr import observability

    monkeypatch.setitem(sys.modules, "mlflow", None)  # import fails inside log_incident
    observability.log_incident("i", "f", {}, {}, {}, {"action": "escalate", "risk": "high"}, KEY)


@pytest.mark.skipif(importlib.util.find_spec("airflow") is None, reason="airflow not installed")
def test_dags_import():
    from airflow.models import DagBag

    # Examples are disabled via AIRFLOW__CORE__LOAD_EXAMPLES=False (the DagBag argument was removed in 3.4).
    bag = DagBag(str(Path(__file__).parent.parent / "dags"))
    assert not bag.import_errors
    assert set(bag.dag_ids) == {"transactions", "incident_triage"}


def test_agent_can_verify_a_fix_when_a_sensitive_column_is_withheld():
    """Withheld sensitive columns must not make verify_fix fail inside the agent."""
    from apr.agent.tools import Tools
    from apr.core import rules
    from apr.core.verify import verify_fix

    ev = _evidence("schema_drift")
    assert set(ev.withheld_columns) == {"auth_code", "card_present", "merchant_id", "terminal_id", "store_location"}
    assert all(c not in r for r in ev.sample_rows for c in ev.withheld_columns)

    sql = rules.classify(ev).fix_sql  # SELECTs the withheld columns by name
    result = json.loads(Tools(ev).call("verify_fix", {"sql": sql}))
    assert result["passed"] is True, result

    # The gate stays strict: against the full batch the real contract must hold, including that column.
    assert verify_fix(generate_batch("schema_drift"), sql, TRANSACTIONS_CONTRACT).passed


def test_llm_path_fixes_a_fault_no_rule_covers_and_a_human_must_approve_it():
    """epoch_timestamps: rules return nothing, a model proposes strftime, the gate re-verifies and asks a human."""
    from apr.core import rules
    from apr.core.verify import verify_fix

    rows = generate_batch("epoch_timestamps")
    ev = _evidence("epoch_timestamps")
    assert rules.classify(ev) is None
    assert any(v.kind == "type_mismatch" and v.column == "timestamp" for v in ev.violations)
    assert [r["timestamp"] for r in ev.sample_rows][0] == rows[0]["timestamp"]  # the model can see the values

    cols = ", ".join("strftime('%Y-%m-%dT%H:%M:%S', \"timestamp\", 'unixepoch') AS \"timestamp\""
                     if c == "timestamp" else f'"{c}"' for c in TRANSACTIONS_CONTRACT.column_names)
    fix = f"SELECT {cols} FROM batch"
    submit = Turn(tool_calls=[ToolCall("1", "submit_report", {"root_cause": "timestamps are unix epoch seconds",
                                                              "fix_sql": fix, "confidence": 0.95})], raw_content=[])
    report, stats = run_agent(ev, AgentConfig(backend="anthropic", rules_first=False), ScriptedBackend([submit]))
    assert stats.used_llm and report.fix_sql == fix

    v = verify_fix(rows, report.fix_sql, TRANSACTIONS_CONTRACT)
    assert v.passed and v.altered_columns == ["timestamp"]  # derived values: not a pure cast or rename
    d = decide(report, v)
    assert d.action == "require_approval" and "timestamp" in d.reason
