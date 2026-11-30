"""Sinks: SQLite upsert (idempotent load) + JSONL export."""
from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from typing import Any, Iterator, Optional


class SinkError(Exception):
    pass


def _sql_type(python_type: type) -> str:
    if python_type is int:
        return "INTEGER"
    if python_type is float:
        return "REAL"
    if python_type is bool:
        return "INTEGER"
    return "TEXT"


def _coerce_sql(val: Any) -> Any:
    if isinstance(val, (dict, list)):
        return json.dumps(val)
    if isinstance(val, bool):
        return int(val)
    return val


class SqliteSink:
    """Idempotent load: upsert by primary key; rerun = same table state."""

    def __init__(self, path: str | Path, table: str,
                 primary_key: list[str], batch_size: int = 500,
                 retries: int = 3, backoff_ms: int = 100):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.table = table
        self.pk = primary_key
        self.batch_size = batch_size
        self.retries = retries
        self.backoff_ms = backoff_ms
        self._conn: Optional[sqlite3.Connection] = None
        self._cols: Optional[list[str]] = None

    def _connect(self) -> sqlite3.Connection:
        if self._conn is None:
            self._conn = sqlite3.connect(str(self.path))
            self._conn.execute("PRAGMA journal_mode=WAL")
        return self._conn

    def load(self, records: Iterator[dict]) -> dict:
        conn = self._connect()
        written = 0
        buf: list[dict] = []
        cols: Optional[list[str]] = None

        def flush():
            nonlocal written, cols
            if not buf:
                return
            cols = cols or list(buf[0].keys())
            self._ensure_table(conn, cols)
            rows = [tuple(_coerce_sql(r.get(c)) for c in cols) for r in buf]
            ph = ",".join("?" * len(cols))
            collist = ",".join(f'"{c}"' for c in cols)
            if self.pk:
                pk_cols = ", ".join(f'"{c}"' for c in self.pk)
                pk_where = " AND ".join(f'"{c}"=excluded."{c}"'
                                        for c in self.pk)
                updates = ",".join(f'"{c}"=excluded."{c}"'
                                   for c in cols if c not in self.pk)
                set_clause = f" DO UPDATE SET {updates}" if updates \
                    else " DO NOTHING"
                sql = (f'INSERT INTO "{self.table}" ({collist}) VALUES ({ph})'
                       f' ON CONFLICT({pk_cols}){set_clause}')
            else:
                sql = (f'INSERT INTO "{self.table}" ({collist}) '
                       f'VALUES ({ph})')
            for attempt in range(self.retries):
                try:
                    conn.executemany(sql, rows)
                    conn.commit()
                    break
                except sqlite3.Error as e:
                    if attempt == self.retries - 1:
                        raise SinkError(f"load failed: {e}")
                    time.sleep(self.backoff_ms * (2 ** attempt) / 1000.0)
            written += len(rows)
            buf.clear()

        for r in records:
            buf.append(r)
            if len(buf) >= self.batch_size:
                flush()
        flush()
        return {"rows_written": written, "table": self.table,
                "path": str(self.path)}

    def _ensure_table(self, conn: sqlite3.Connection,
                      cols: list[str]) -> None:
        existing = {row[1] for row in conn.execute(
            f'PRAGMA table_info("{self.table}")')}
        if not existing:
            defs = ", ".join(f'"{c}" TEXT' for c in cols)
            if self.pk:
                pk_cols = ", ".join(f'"{c}"' for c in self.pk)
                defs += f", PRIMARY KEY ({pk_cols})"
            conn.execute(f'CREATE TABLE "{self.table}" ({defs})')
            conn.commit()
        else:
            # add missing columns
            for c in cols:
                if c not in existing:
                    conn.execute(
                        f'ALTER TABLE "{self.table}" ADD COLUMN "{c}" TEXT')
            conn.commit()

    def count(self) -> int:
        conn = self._connect()
        return conn.execute(f'SELECT COUNT(*) FROM "{self.table}"'
                            ).fetchone()[0]

    def close(self) -> None:
        if self._conn:
            self._conn.close()
            self._conn = None


class JsonlSink:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def load(self, records: Iterator[dict]) -> dict:
        n = 0
        with open(self.path, "w", encoding="utf-8") as f:
            for r in records:
                f.write(json.dumps(r, default=str) + "\n")
                n += 1
        return {"rows_written": n, "path": str(self.path)}
