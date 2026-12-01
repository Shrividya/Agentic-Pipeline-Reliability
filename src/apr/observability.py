"""MLflow logging for each incident, called from the Airflow gate task (never from the agent pod).

Per incident: one run (params, metrics, report artifact) and one trace (agent span, with an LLM span per
model call and a tool span per tool call), rebuilt from the transcript the pod returns. The pod therefore
holds no telemetry credentials.

Logs to Databricks when DATABRICKS_HOST and DATABRICKS_TOKEN are set, otherwise to a local store.
Best-effort: a telemetry failure must not fail an incident. Inputs are already redacted; every string is
scrubbed again here.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from typing import Any

from apr.core.evidence import scrub_text

log = logging.getLogger("apr.observability")


def _configure() -> Any:
    import mlflow

    if os.environ.get("DATABRICKS_HOST") and os.environ.get("DATABRICKS_TOKEN"):
        mlflow.set_tracking_uri("databricks")
        default_exp = "/Shared/agentic-pipeline-reliability"
    else:
        default_exp = "agentic-pipeline-reliability"
    mlflow.set_experiment(os.environ.get("APR_MLFLOW_EXPERIMENT", default_exp))
    return mlflow


def _scrub(value: Any, key: bytes) -> Any:
    if isinstance(value, str):
        return scrub_text(value, key)
    if isinstance(value, dict):
        return {k: _scrub(v, key) for k, v in value.items()}
    if isinstance(value, list):
        return [_scrub(v, key) for v in value]
    return value


def _log_trace(mlflow: Any, incident_id: str, events: list[dict], report: dict, decision: dict, key: bytes) -> str:
    """Rebuild the agent transcript as an MLflow trace. Returns the trace id."""
    from mlflow.entities import SpanType
    from mlflow.tracing.constant import SpanAttributeKey

    kinds = {"llm": SpanType.LLM, "tool": SpanType.TOOL, "rules": SpanType.CHAIN}
    start = events[0]["start_ns"] if events else time.time_ns()
    end = events[-1]["end_ns"] if events else start
    root = mlflow.start_span_no_context(
        name="incident_triage_agent", span_type=SpanType.AGENT,
        inputs={"incident_id": incident_id}, start_time_ns=start)
    for e in events:
        span = mlflow.start_span_no_context(
            name=e["name"], span_type=kinds.get(e["type"], SpanType.UNKNOWN), parent_span=root,
            inputs=_scrub(e.get("input"), key), start_time_ns=e["start_ns"])
        if e["type"] == "llm":
            tin, tout = e.get("tokens_in", 0), e.get("tokens_out", 0)
            span.set_attribute(SpanAttributeKey.CHAT_USAGE,
                               {"input_tokens": tin, "output_tokens": tout, "total_tokens": tin + tout})
        span.end(outputs=_scrub(e.get("output"), key), end_time_ns=e["end_ns"])
    root.end(outputs=_scrub({"report": report, "decision": decision}, key), end_time_ns=end)
    mlflow.set_trace_tag(root.trace_id, "incident_id", incident_id)
    return root.trace_id


def _flush(mlflow: Any, timeout_s: float = float(os.environ.get("APR_MLFLOW_FLUSH_TIMEOUT", "20"))) -> None:
    """The gate task exits right after logging, so flush the async trace queue, but never hang on it."""
    t = threading.Thread(target=mlflow.flush_trace_async_logging, daemon=True)
    t.start()
    t.join(timeout_s)
    if t.is_alive():
        log.warning("mlflow trace flush still running after %.0fs; continuing", timeout_s)


def log_incident(
    incident_id: str,
    fingerprint: str,
    report: dict,
    stats: dict,
    verification: dict,
    decision: dict,
    key: bytes,
) -> None:
    """One MLflow run and one trace per incident, tied together by incident_id and trace_id."""
    try:
        mlflow = _configure()
        with mlflow.start_run(run_name=incident_id):
            trace_id = _log_trace(mlflow, incident_id, stats.get("trace", []), report, decision, key)
            mlflow.set_tags({"incident_id": incident_id, "fingerprint": fingerprint, "trace_id": trace_id,
                             "decision": decision["action"], "risk": decision["risk"]})
            mlflow.log_params({"backend_used_llm": stats.get("used_llm"),
                               "stop_reason": stats.get("stop_reason")})
            mlflow.log_metrics({
                "tokens_in": stats.get("tokens_in", 0),
                "tokens_out": stats.get("tokens_out", 0),
                "cost_usd": stats.get("cost_usd", 0.0),
                "latency_s": stats.get("latency_s", 0.0),
                "steps": stats.get("steps", 0),
                "verified": float(bool(verification.get("passed"))),
            })
            mlflow.log_dict(_scrub({"report": report, "verification": verification, "decision": decision}, key),
                            "incident.json")
        if hasattr(mlflow, "flush_trace_async_logging"):
            _flush(mlflow)
    except Exception as e:  # noqa: BLE001
        log.warning("mlflow logging skipped: %s", e)
