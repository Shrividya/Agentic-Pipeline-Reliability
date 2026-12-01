"""Budgeted agent loop. Always terminates; always returns an AgentReport.

Every model call and tool call is recorded in `RunStats.trace` so the Airflow gate can rebuild an
MLflow trace from it. The pod therefore never needs telemetry credentials.
"""

from __future__ import annotations

import json
import time
from dataclasses import asdict, dataclass, field

from apr.core import rules
from apr.core.schemas import AgentReport, Evidence

from .config import AgentConfig
from .llm import Backend, make_backend
from .tools import Tools

MAX_TRACE_CHARS = 4_000  # per input/output; keeps the XCom payload small


def _clip(value: object) -> str:
    text = value if isinstance(value, str) else json.dumps(value, default=str)
    return text if len(text) <= MAX_TRACE_CHARS else text[:MAX_TRACE_CHARS] + "...[truncated]"


@dataclass
class RunStats:
    steps: int = 0
    tokens_in: int = 0
    tokens_out: int = 0
    cost_usd: float = 0.0
    latency_s: float = 0.0
    used_llm: bool = False
    stop_reason: str = "submitted"
    # One dict per span: type (llm|tool|rules), name, input, output, start_ns, end_ns, tokens.
    trace: list[dict] = field(default_factory=list)

    def dict(self) -> dict:
        return asdict(self)


def run_agent(ev: Evidence, cfg: AgentConfig, backend: Backend | None = None) -> tuple[AgentReport, RunStats]:
    t0 = time.monotonic()
    stats = RunStats()

    if cfg.rules_first:
        start = time.time_ns()
        rep = rules.classify(ev)
        if rep:
            stats.stop_reason = "rules_first"
            stats.latency_s = time.monotonic() - t0
            stats.trace.append({"type": "rules", "name": "rules_classifier", "input": _clip(ev.fingerprint()),
                                "output": _clip(rep.model_dump()), "start_ns": start, "end_ns": time.time_ns()})
            return rep, stats

    backend = backend or make_backend(cfg, ev)
    stats.used_llm = cfg.backend == "anthropic"
    tools = Tools(ev, cfg.max_tool_output_chars)
    messages: list[dict] = [{
        "role": "user",
        "content": "Incident evidence (redacted):\n" + ev.model_dump_json(),
    }]

    while tools.report is None:
        if stats.steps >= cfg.max_steps:
            stats.stop_reason = "max_steps"
            break
        if stats.tokens_in + stats.tokens_out >= cfg.max_total_tokens:
            stats.stop_reason = "token_budget"
            break
        start = time.time_ns()
        turn = backend.step(messages)
        stats.trace.append({
            "type": "llm", "name": cfg.model if stats.used_llm else "offline-backend",
            "input": _clip(messages[-1]), "output": _clip(turn.raw_content),
            "start_ns": start, "end_ns": time.time_ns(),
            "tokens_in": turn.tokens_in, "tokens_out": turn.tokens_out,
        })
        stats.steps += 1
        stats.tokens_in += turn.tokens_in
        stats.tokens_out += turn.tokens_out
        if not turn.tool_calls:
            stats.stop_reason = "no_tool_call"
            break
        messages.append({"role": "assistant", "content": turn.raw_content})
        results = []
        for c in turn.tool_calls:
            tstart = time.time_ns()
            out = tools.call(c.name, c.input)
            stats.trace.append({"type": "tool", "name": c.name, "input": _clip(c.input), "output": _clip(out),
                                "start_ns": tstart, "end_ns": time.time_ns()})
            results.append({"type": "tool_result", "tool_use_id": c.id, "content": out})
        messages.append({"role": "user", "content": results})

    stats.cost_usd = cfg.cost_usd(stats.tokens_in, stats.tokens_out)
    stats.latency_s = time.monotonic() - t0
    report = tools.report or AgentReport(
        root_cause=f"agent stopped without a report ({stats.stop_reason})", confidence=0.0)
    return report, stats


def dump(report: AgentReport, stats: RunStats) -> str:
    return json.dumps({"report": report.model_dump(), "stats": stats.dict()})
