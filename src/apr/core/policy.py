"""Deterministic policy gate. Recomputes risk itself; ignores agent self-assessment."""

from __future__ import annotations

import re

from .schemas import AgentReport, Decision, Risk, Verification

_ROW_FILTERING = re.compile(r"\b(where|group\s+by|distinct|limit|having|join|union)\b", re.I)


def assess_risk(report: AgentReport, v: Verification) -> Risk:
    if not v.ran or not v.passed or not report.fix_sql:
        return "high"
    if v.rows_out != v.rows_in:
        return "medium"  # rows dropped/changed: a human should look
    if _ROW_FILTERING.search(report.fix_sql):
        return "medium"
    if v.altered_columns:
        return "medium"  # values were rewritten, not just cast or renamed
    return "low"  # row-preserving projection/cast/rename that passes the contract and keeps every value


def decide(report: AgentReport, v: Verification, budget_exceeded: bool = False) -> Decision:
    risk = assess_risk(report, v)
    if budget_exceeded:
        return Decision(action="escalate", risk=risk, reason="daily LLM budget exceeded")
    if risk == "high":
        why = v.error or "fix missing or failed verification"
        return Decision(action="escalate", risk=risk, reason=why)
    if risk == "medium":
        why = (f"verified but rewrites values in {', '.join(v.altered_columns)}"
               if v.altered_columns and v.rows_out == v.rows_in else "verified but changes row set")
        return Decision(action="require_approval", risk=risk, reason=why)
    if report.confidence < 0.7:
        return Decision(action="require_approval", risk=risk, reason="low agent confidence")
    return Decision(action="auto_remediate", risk=risk, reason="verified, row-preserving, confident")
