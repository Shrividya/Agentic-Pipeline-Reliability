import pytest

from apr.agent.config import AgentConfig
from apr.agent.loop import run_agent
from apr.core.contract import check_batch
from apr.core.evidence import build_evidence
from apr.core.synthetic import TRANSACTIONS_CONTRACT, generate_batch

KEY = b"test-key"


def _evidence(fault):
    rows = generate_batch(fault)
    return build_evidence("t", rows, TRANSACTIONS_CONTRACT, check_batch(rows, TRANSACTIONS_CONTRACT), KEY)


def test_rules_path_records_a_rules_span():
    _, stats = run_agent(_evidence("schema_drift"), AgentConfig())
    assert [e["type"] for e in stats.trace] == ["rules"]


def test_llm_path_records_llm_and_tool_spans_with_tokens():
    from apr.agent.llm import ToolCall, Turn

    class Backend:
        def __init__(self):
            self.turns = [
                Turn(tool_calls=[ToolCall("1", "run_sql", {"sql": "SELECT 1 AS x"})], tokens_in=120,
                     tokens_out=15, raw_content=[]),
                Turn(tool_calls=[ToolCall("2", "submit_report",
                                          {"root_cause": "c", "fix_sql": None, "confidence": 0.3})],
                     tokens_in=150, tokens_out=20, raw_content=[]),
            ]

        def step(self, messages):
            return self.turns.pop(0)

    _, stats = run_agent(_evidence("null_spike"), AgentConfig(backend="anthropic", rules_first=False), Backend())
    assert [e["type"] for e in stats.trace] == ["llm", "tool", "llm", "tool"]
    llm = [e for e in stats.trace if e["type"] == "llm"]
    assert (llm[0]["tokens_in"], llm[0]["tokens_out"]) == (120, 15)
    assert all(e["end_ns"] >= e["start_ns"] for e in stats.trace)


def test_trace_text_is_size_capped():
    from apr.agent.loop import MAX_TRACE_CHARS, _clip

    assert len(_clip("x" * 100_000)) < MAX_TRACE_CHARS + 50


def test_incident_trace_reaches_mlflow(tmp_path, monkeypatch):
    mlflow = pytest.importorskip("mlflow")
    from apr import observability

    monkeypatch.delenv("DATABRICKS_HOST", raising=False)
    monkeypatch.setenv("APR_MLFLOW_EXPERIMENT", "apr-test")
    # mlflow-skinny has no SQL backend, and MLflow 3 gates the file store behind an explicit opt-in.
    monkeypatch.setenv("MLFLOW_ALLOW_FILE_STORE", "true")
    mlflow.set_tracking_uri(f"file:{tmp_path}/mlruns")
    exp = mlflow.set_experiment("apr-test")
    monkeypatch.setattr(observability, "_configure", lambda: mlflow)

    _, stats = run_agent(_evidence("schema_drift"), AgentConfig())
    observability.log_incident("inc-1", "fp", {"root_cause": "r"}, stats.dict(), {"passed": True},
                               {"action": "auto_remediate", "risk": "low"}, KEY)
    traces = mlflow.search_traces(experiment_ids=[exp.experiment_id], return_type="list")
    assert len(traces) == 1
    assert traces[0].info.tags.get("incident_id") == "inc-1"
    assert [s.name for s in traces[0].data.spans][0] == "incident_triage_agent"
