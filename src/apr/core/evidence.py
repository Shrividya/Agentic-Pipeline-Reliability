"""Evidence building: PII redaction, size caps, and a fail-closed backstop scan.

Runs in Airflow BEFORE anything reaches the agent pod, the LLM, Variables or MLflow.
"""

from __future__ import annotations

import hashlib
import hmac
import re
from collections import Counter

from .contract import observed_columns, value_matches_type
from .schemas import Contract, Evidence, Row, Violation

MAX_SAMPLE_ROWS = 50
MAX_LOG_CHARS = 2_000

EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]+")
PHONE = re.compile(r"(?<!\d)\+?\d[\d\s().-]{8,}\d(?!\d)")
CARD = re.compile(r"(?<!\d)(?:\d[ -]?){13,19}(?!\d)")


class PiiLeak(Exception):
    """Raised by the backstop scan; blocks the run rather than leaking."""


def pseudonym(value: object, kind: str, key: bytes) -> str:
    digest = hmac.new(key, str(value).encode(), hashlib.sha256).hexdigest()[:8]
    return f"<{kind}:{digest}>"


def scrub_text(text: str, key: bytes, phones: bool = True) -> str:
    text = EMAIL.sub(lambda m: pseudonym(m.group(), "email", key), text)
    text = CARD.sub(lambda m: pseudonym(m.group(), "card", key), text)
    if not phones:
        return text
    return PHONE.sub(lambda m: pseudonym(m.group(), "phone", key), text)


def redact_rows(rows: list[Row], contract: Contract, key: bytes, strict: bool = True) -> list[Row]:
    out: list[Row] = []
    for r in rows:
        new: Row = {}
        for col, val in r.items():
            spec = contract.spec(col)
            if spec and spec.pii == "sensitive":
                continue  # dropped entirely
            if isinstance(val, str):
                if spec and spec.pii == "direct":
                    val = pseudonym(val, col, key)
                elif spec is None and strict:
                    val = pseudonym(val, "str", key)  # untagged + unknown: fail closed
                else:
                    val = scrub_text(val, key, phones=not (spec and spec.type == "timestamp"))
            new[col] = val
        out.append(new)
    return out


IMPLICATED_PER_VIOLATION = 20


def select_sample(rows: list[Row], contract: Contract, violations: list[Violation],
                  cap: int = MAX_SAMPLE_ROWS) -> list[Row]:
    """Rows to show the agent: those implicated in the violations first, then the head of the batch.

    A plain head-of-batch sample can miss the problem entirely (e.g. replayed duplicates appended at the
    end), which leaves the agent unable to diagnose it. Original row order is preserved.
    """
    chosen: set[int] = set()
    for v in violations:
        if not v.column:
            continue
        if v.kind == "duplicate_key":
            counts = Counter(r.get(v.column) for r in rows)
            hits = [i for i, r in enumerate(rows) if counts[r.get(v.column)] > 1]
        elif v.kind == "null_spike":
            hits = [i for i, r in enumerate(rows) if r.get(v.column) is None]
        elif v.kind == "type_mismatch":
            spec = contract.spec(v.column)
            hits = [i for i, r in enumerate(rows)
                    if spec and r.get(v.column) is not None and not value_matches_type(r[v.column], spec.type)]
        else:
            continue
        chosen.update(hits[:IMPLICATED_PER_VIOLATION])
    chosen.update(i for i in range(len(rows)) if len(chosen) < cap)  # fill with the head of the batch
    return [rows[i] for i in sorted(chosen)[:cap]]


def backstop_scan(payload: str) -> None:
    for name, rx in (("email", EMAIL), ("card", CARD)):
        if rx.search(payload):
            raise PiiLeak(f"{name}-like value found in evidence bundle")


def build_evidence(
    incident_id: str,
    rows: list[Row],
    contract: Contract,
    violations: list[Violation],
    key: bytes,
    log_excerpt: str = "",
    strict: bool = True,
) -> Evidence:
    sample = redact_rows(select_sample(rows, contract, violations), contract, key, strict)
    observed = observed_columns(rows)
    ev = Evidence(
        incident_id=incident_id,
        contract=contract,
        violations=violations,
        observed_columns=observed_columns(rows),
        withheld_columns=[c.name for c in contract.columns if c.pii == "sensitive" and c.name in observed],
        row_count=len(rows),
        sample_rows=sample,
        log_excerpt=scrub_text(log_excerpt, key)[:MAX_LOG_CHARS],
    )
    backstop_scan(ev.model_dump_json())
    return ev
