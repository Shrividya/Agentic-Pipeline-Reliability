"""Run a proposed fix and re-check the contract. The agent's own claim is not trusted."""

from __future__ import annotations

from .contract import check_batch
from .schemas import Contract, Row, Verification
from .sqlsandbox import SqlError, run_select


def verify_fix(rows: list[Row], fix_sql: str | None, contract: Contract,
               withheld: list[str] | None = None) -> Verification:
    if not fix_sql:
        return Verification(ran=False, passed=False, rows_in=len(rows), error="no fix proposed")
    try:
        out = run_select(rows, fix_sql, extra_columns=tuple(withheld or ()))
    except SqlError as e:
        return Verification(ran=False, passed=False, rows_in=len(rows), error=str(e))
    # Withheld columns are NULL placeholders in a redacted sample; check the rest of the contract.
    hidden = set(withheld or [])
    # SQLite returns 0/1 for bools; map them back for bool columns only.
    bools = {c.name for c in contract.columns if c.type == "bool"}
    out = [{k: (bool(v) if k in bools and v in (0, 1) and not isinstance(v, bool) else v)
            for k, v in r.items() if k not in hidden} for r in out]
    remaining = check_batch(out, contract.without(withheld or []))
    return Verification(
        ran=True, passed=not remaining, rows_in=len(rows), rows_out=len(out),
        remaining_violations=remaining,
    )
