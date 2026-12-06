"""Pydantic models shared across the pipeline."""

from __future__ import annotations

import hashlib
from typing import Any, Literal

from pydantic import BaseModel, Field

ColType = Literal["int", "float", "str", "timestamp", "bool"]
PiiTag = Literal["none", "direct", "sensitive"]
ViolationKind = Literal[
    "empty_batch", "missing_column", "unexpected_column", "type_mismatch",
    "null_spike", "duplicate_key",
]
Row = dict[str, Any]


class ColumnSpec(BaseModel):
    name: str
    type: ColType
    nullable: bool = False
    max_null_rate: float = 0.0
    pii: PiiTag = "none"


class Contract(BaseModel):
    name: str
    key: str
    min_rows: int = 1
    columns: list[ColumnSpec]

    @property
    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]

    def without(self, names: list[str]) -> Contract:
        return self.model_copy(update={"columns": [c for c in self.columns if c.name not in names]})

    def spec(self, name: str) -> ColumnSpec | None:
        return next((c for c in self.columns if c.name == name), None)


class Violation(BaseModel):
    kind: ViolationKind
    column: str | None = None
    detail: str = ""


def fingerprint(violations: list[Violation], observed_columns: list[str]) -> str:
    """Stable failure signature. Needs no secret, so the pipeline and triage compute the same one."""
    sig = "|".join(sorted(f"{v.kind}:{v.column}" for v in violations))
    sig += "|" + ",".join(sorted(observed_columns))
    return hashlib.sha256(sig.encode()).hexdigest()[:16]


class Evidence(BaseModel):
    """Redacted, size-capped bundle. The only data the agent and the LLM see."""

    incident_id: str
    contract: Contract
    violations: list[Violation]
    observed_columns: list[str]
    # Columns dropped from the sample for privacy. They exist in the real batch.
    withheld_columns: list[str] = Field(default_factory=list)
    row_count: int
    sample_rows: list[Row]
    log_excerpt: str = ""

    def fingerprint(self) -> str:
        return fingerprint(self.violations, self.observed_columns)


class AgentReport(BaseModel):
    """What the agent submits. Treated as a claim and re-verified."""

    root_cause: str
    fix_sql: str | None = None
    confidence: float = Field(ge=0, le=1, default=0.5)
    notes: str = ""


class Verification(BaseModel):
    ran: bool
    passed: bool
    rows_in: int = 0
    rows_out: int = 0
    remaining_violations: list[Violation] = Field(default_factory=list)
    # Output columns whose values cannot be traced back to an input column, row by row. Only computed
    # when the row count is unchanged; a fix that rewrites data rather than repairing it shows up here.
    altered_columns: list[str] = Field(default_factory=list)
    error: str | None = None


Risk = Literal["low", "medium", "high"]
Action = Literal["auto_remediate", "require_approval", "escalate"]


class Decision(BaseModel):
    action: Action
    risk: Risk
    reason: str
