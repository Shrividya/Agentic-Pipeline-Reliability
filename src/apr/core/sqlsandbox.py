
"""Read-only SQL execution over an in-memory SQLite copy of the (redacted) batch.

The sqlite3 authorizer allows reads only, so a statement cannot write, attach, run pragmas or load extensions.
A wall-clock deadline and a cap on string/blob size stop a runaway query (e.g. an unbounded recursive CTE or
zeroblob(1e9)) from hanging the caller, which matters because the gate task holds a one-slot pool.
"""

from __future__ import annotations

import sqlite3
import time

from .schemas import Row

TABLE = "batch"
MAX_ROWS = 10_000
TIMEOUT_S = 5.0
MAX_VALUE_BYTES = 1_000_000
_PROGRESS_EVERY = 10_000  # sqlite VM instructions between deadline checks
_ALLOWED = {sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION,
            sqlite3.SQLITE_RECURSIVE}


class SqlError(Exception):
    pass


def _authorizer(action, arg1, arg2, dbname, source):  # noqa: ANN001
    return sqlite3.SQLITE_OK if action in _ALLOWED else sqlite3.SQLITE_DENY


def _load(rows: list[Row], extra_columns: tuple[str, ...] = ()) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    cols: list[str] = []
    for r in rows:
        for k in r:
            if k not in cols:
                cols.append(k)
    cols += [c for c in extra_columns if c not in cols]  # withheld columns exist, with NULL values
    if not cols:
        cols = ["_empty"]
    quoted = ", ".join('"' + c.replace('"', '""') + '"' for c in cols)
    conn.execute(f"CREATE TABLE {TABLE} ({quoted})")
    if rows:
        ph = ", ".join("?" for _ in cols)
        conn.executemany(f"INSERT INTO {TABLE} VALUES ({ph})", [[r.get(c) for c in cols] for r in rows])
    conn.set_authorizer(_authorizer)
    return conn


def run_select(rows: list[Row], sql: str, limit: int = MAX_ROWS, extra_columns: tuple[str, ...] = (),
               timeout_s: float = TIMEOUT_S) -> list[Row]:
    if not isinstance(sql, str):
        raise SqlError("sql must be a string")
    stripped = sql.strip().rstrip(";")
    if ";" in stripped:
        raise SqlError("multiple statements are not allowed")
    if not stripped.lower().startswith(("select", "with")):
        raise SqlError("only SELECT statements are allowed")
    conn = _load(rows, extra_columns)
    conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, MAX_VALUE_BYTES)
    deadline = time.monotonic() + timeout_s
    conn.set_progress_handler(lambda: int(time.monotonic() > deadline), _PROGRESS_EVERY)
    try:
        cur = conn.execute(stripped)
        names = [d[0] for d in cur.description or []]
        return [dict(zip(names, rec, strict=True)) for rec in cur.fetchmany(limit)]
    except sqlite3.Error as e:
        if time.monotonic() > deadline:
            raise SqlError(f"query exceeded the {timeout_s:g}s time limit") from e
        raise SqlError(str(e)) from e
    finally:
        conn.close()
