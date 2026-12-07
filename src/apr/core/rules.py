"""Rule-based classifier for common faults. No LLM call."""

from __future__ import annotations

import difflib

from .schemas import AgentReport, Evidence


def _select_list(ev: Evidence, overrides: dict[str, str]) -> str:
    parts = []
    for col in ev.contract.column_names:
        expr = overrides.get(col)
        parts.append(f'{expr} AS "{col}"' if expr else f'"{col}"')
    return ", ".join(parts)


def classify(ev: Evidence) -> AgentReport | None:
    kinds = {(v.kind, v.column) for v in ev.violations}
    missing = [c for k, c in kinds if k == "missing_column" and c]
    unexpected = [c for k, c in kinds if k == "unexpected_column" and c]

    # Clean 1:1 column rename (schema drift)
    only_schema = all(k in ("missing_column", "unexpected_column") for k, _ in kinds)
    if missing and len(missing) == len(unexpected) and only_schema:
        mapping: dict[str, str] = {}
        for m in missing:
            hit = difflib.get_close_matches(m, unexpected, n=1, cutoff=0.5)
            if not hit:
                return None
            mapping[m] = f'"{hit[0]}"'
        if len(set(mapping.values())) == len(mapping):
            renames = ", ".join(f"{m} -> {v.strip(chr(34))}" for m, v in mapping.items())
            return AgentReport(
                root_cause=f"upstream renamed column(s): {renames}",
                fix_sql=f"SELECT {_select_list(ev, mapping)} FROM batch",
                confidence=0.9,
                notes="rules-first (no LLM)",
            )

    # Trailing unit/currency text in a numeric column
    bad_types = [c for k, c in kinds if k == "type_mismatch" and c]
    if bad_types and all(k in ("type_mismatch",) for k, _ in kinds):
        ov = {}
        for c in bad_types:
            spec = ev.contract.spec(c)
            if spec and spec.type in ("int", "float"):
                ov[c] = f'CAST(TRIM(REPLACE(REPLACE("{c}", \' USD\', \'\'), \'$\', \'\')) AS REAL)'
        if ov and len(ov) == len(bad_types):
            return AgentReport(
                root_cause=f"numeric column(s) {bad_types} arrive as text with currency suffix",
                fix_sql=f"SELECT {_select_list(ev, ov)} FROM batch",
                confidence=0.85,
                notes="rules-first (no LLM)",
            )

    # Exact duplicate keys
    if kinds == {("duplicate_key", ev.contract.key)}:
        cols = ", ".join(f'"{c}"' for c in ev.contract.column_names)
        k = f'"{ev.contract.key}"'
        # Mirror contract.normalize_value: email-shaped keys compare case-insensitively, others stay exact.
        group = f"CASE WHEN TRIM({k}) LIKE '%@%' THEN LOWER(TRIM({k})) ELSE {k} END"
        return AgentReport(
            root_cause="upstream replayed rows; duplicate primary keys",
            fix_sql=f"SELECT {cols} FROM batch WHERE rowid IN (SELECT MIN(rowid) FROM batch GROUP BY {group})",
            confidence=0.85,
            notes="rules-first (no LLM)",
        )
    return None  # ambiguous -> hand to the agent
