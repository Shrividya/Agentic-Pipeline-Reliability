"""Deterministic data-contract checker for a batch of rows."""

from __future__ import annotations

import re
from collections import Counter

from .schemas import Contract, Row, Violation


EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]+")


def normalize_value(value: object) -> object:
    """Canonical form for comparing values: emails are case-insensitive and ignore outer whitespace.

    Shared by pseudonymization and the duplicate check so both agree on what "the same email" means.
    """
    if isinstance(value, str) and EMAIL.fullmatch(value.strip()):
        return value.strip().lower()
    return value


def value_matches_type(value: object, typ: str) -> bool:
    if typ == "int":
        return isinstance(value, int) and not isinstance(value, bool)
    if typ == "float":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if typ == "bool":
        return isinstance(value, bool)  # strictly True/False; a raw 0/1 is a type violation
    return isinstance(value, str)  # str and timestamp (ISO-8601 text)


def observed_columns(rows: list[Row]) -> list[str]:
    seen: dict[str, None] = {}
    for r in rows:
        for k in r:
            seen.setdefault(k, None)
    return list(seen)


def check_batch(rows: list[Row], contract: Contract) -> list[Violation]:
    if len(rows) < contract.min_rows:
        return [Violation(kind="empty_batch", detail=f"{len(rows)} rows < {contract.min_rows}")]

    out: list[Violation] = []
    obs = observed_columns(rows)
    for name in contract.column_names:
        if name not in obs:
            out.append(Violation(kind="missing_column", column=name))
    for name in obs:
        if name not in contract.column_names:
            out.append(Violation(kind="unexpected_column", column=name))

    for spec in contract.columns:
        if spec.name not in obs:
            continue
        vals = [r.get(spec.name) for r in rows]
        nulls = sum(v is None for v in vals)
        rate = nulls / len(vals)
        if rate > spec.max_null_rate or (nulls and not spec.nullable and spec.max_null_rate == 0):
            out.append(Violation(kind="null_spike", column=spec.name, detail=f"null rate {rate:.0%}"))
        bad = [v for v in vals if v is not None and not value_matches_type(v, spec.type)]
        if bad:
            out.append(Violation(
                kind="type_mismatch", column=spec.name,
                detail=f"{len(bad)}/{len(vals)} not {spec.type}; e.g. {bad[0]!r}",
            ))

    if contract.key in obs:
        counts = Counter(normalize_value(r.get(contract.key)) for r in rows)
        dups = sum(c - 1 for c in counts.values() if c > 1)
        if dups:
            out.append(Violation(kind="duplicate_key", column=contract.key, detail=f"{dups} duplicates"))
    return out
