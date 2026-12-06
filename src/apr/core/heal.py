"""Apply a stored fix to a broken batch and keep the result only if it passes the contract."""

from __future__ import annotations

import hashlib

from .contract import check_batch
from .schemas import Contract, Row
from .sqlsandbox import SqlError
from .verify import run_fix


def heal(rows: list[Row], fix_sql: str | None, contract: Contract) -> list[Row] | None:
    """Return the repaired rows, or None if there is no fix, it fails, or the result still breaks the contract.

    Never returns a partly repaired batch: a stale fix cannot mask a problem or add a new one.
    """
    if not fix_sql:
        return None
    try:
        candidate = run_fix(rows, fix_sql, contract)
    except SqlError:
        return None
    return None if check_batch(candidate, contract) else candidate


def fix_key(incident_id: str) -> str:
    """Variable name under which triage hands the approved fix for one incident back to its pipeline run."""
    return "apr_fix_" + hashlib.sha256(incident_id.encode()).hexdigest()[:16]
