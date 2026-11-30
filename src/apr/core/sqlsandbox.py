
"""Read-only SQL execution over an in-memory SQLite copy of the (redacted) batch.

The sqlite3 authorizer denies everything except SELECT/READ/safe functions, so even a
hostile model-written statement cannot write, attach, pragma, or load extensions.
"""

from __future__ import annotations

import sqlite3

from .schemas import Row

TABLE = "batch"
MAX_ROWS = 10_000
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


def run_select(rows: list[Row], sql: str, limit: int = MAX_ROWS, extra_columns: tuple[str, ...] = ()) -> list[Row]:
    stripped = sql.strip().rstrip(";")
    if ";" in stripped:
        raise SqlError("multiple statements are not allowed")
    if not stripped.lower().startswith(("select", "with")):
        raise SqlError("only SELECT statements are allowed")
    conn = _load(rows, extra_columns)
    try:
        cur = conn.execute(stripped)
        names = [d[0] for d in cur.description or []]
        return [dict(zip(names, rec, strict=True)) for rec in cur.fetchmany(limit)]
    except sqlite3.Error as e:
        raise SqlError(str(e)) from e
    finally:
        conn.close()
