"""Run a proposed fix and re-check the contract. The agent's own claim is not trusted."""

from __future__ import annotations

import math
import re

from .contract import check_batch, observed_columns
from .schemas import Contract, Row, Verification
from .sqlsandbox import SqlError, run_select

# A number with an optional currency symbol or short unit around it: "12.30 USD", "$12.30", "12.30".
_AMOUNT = re.compile(r"^\s*[$€£]?\s*([+-]?\d+(?:\.\d+)?)\s*(?:[A-Za-z]{1,4}|[$€£])?\s*$")


def _is_number(v: object) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _same(src: object, out: object) -> bool:
    """Whether `out` is `src` unchanged, or `src` cast to a number (with a currency/unit stripped)."""
    if _is_number(out):
        if isinstance(src, str):
            m = _AMOUNT.match(src)
            if not m:
                return False
            src = float(m.group(1))
        if not _is_number(src):
            return False
        return math.isclose(float(src), float(out), rel_tol=1e-9, abs_tol=1e-9)
    if isinstance(out, bool) or isinstance(src, bool):
        return type(src) is type(out) and src == out
    return src == out


def altered_columns(rows_in: list[Row], rows_out: list[Row], contract: Contract) -> list[str]:
    """Output columns whose values do not match an input column row by row.

    A column that kept its name must match its own input values. A column that is missing from the input
    (a rename) may match any input column that is not in the contract. Anything else, such as a constant,
    a swapped column or reordered rows, is reported.
    """
    if len(rows_in) != len(rows_out) or not rows_out:
        return []
    in_cols = observed_columns(rows_in)
    spare = [c for c in in_cols if c not in contract.column_names]
    out: list[str] = []
    for col in observed_columns(rows_out):
        candidates = [col] if col in in_cols else spare
        if not any(all(_same(ri.get(src), ro.get(col)) for ri, ro in zip(rows_in, rows_out, strict=True))
                   for src in candidates):
            out.append(col)
    return out


def run_fix(rows: list[Row], fix_sql: str, contract: Contract, withheld: list[str] | None = None) -> list[Row]:
    """Run a fix and return its rows in contract types. Raises SqlError if the SQL is rejected or fails."""
    out = run_select(rows, fix_sql, extra_columns=tuple(withheld or ()))
    # Withheld columns are NULL placeholders in a redacted sample; check the rest of the contract.
    hidden = set(withheld or [])
    # SQLite returns 0/1 for bools; map them back for bool columns only.
    bools = {c.name for c in contract.columns if c.type == "bool"}
    return [{k: (bool(v) if k in bools and v in (0, 1) and not isinstance(v, bool) else v)
             for k, v in r.items() if k not in hidden} for r in out]


def verify_fix(rows: list[Row], fix_sql: str | None, contract: Contract,
               withheld: list[str] | None = None) -> Verification:
    if not fix_sql:
        return Verification(ran=False, passed=False, rows_in=len(rows), error="no fix proposed")
    try:
        out = run_fix(rows, fix_sql, contract, withheld)
    except SqlError as e:
        return Verification(ran=False, passed=False, rows_in=len(rows), error=str(e))
    remaining = check_batch(out, contract.without(withheld or []))
    return Verification(
        ran=True, passed=not remaining, rows_in=len(rows), rows_out=len(out),
        remaining_violations=remaining, altered_columns=altered_columns(rows, out, contract),
    )
