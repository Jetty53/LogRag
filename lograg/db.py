from __future__ import annotations

from typing import Any

import psycopg
from psycopg.rows import dict_row

from lograg.config import DATABASE_URL

# Design note: we never store one row per log line. A huge ingest (thousands
# of files, hundreds of millions of lines) would make that table itself the
# bottleneck, both to write and to index. Instead:
#   - the uploaded zip itself is the source of truth, kept on local disk
#     (lograg.config.ZIP_STORE_DIR) — reading any specific line's exact text
#     always goes back to it, never to a DB row.
#   - `events` caches full text only for the lines that matter for RCA/overview
#     questions (ERROR/FATAL/WARNING and Postgres-style DETAIL/CONTEXT/HINT/
#     STATEMENT continuations) — a tiny fraction of any real log's volume.
#   - `ids` is a pointer table (file_id, line_no) for correlation-id hops, not
#     a copy of the line text.
#   - `field_counts` is a per-file aggregate histogram (level/service/host),
#     computed once at ingest, so count_by/window_stats answer exactly without
#     ever scanning raw lines.
SCHEMA = """
CREATE TABLE IF NOT EXISTS files (
    id SERIAL PRIMARY KEY,
    zip_name TEXT NOT NULL,
    path TEXT NOT NULL,
    service TEXT,
    host TEXT,
    line_count INTEGER NOT NULL DEFAULT 0,
    ts_min TEXT,
    ts_max TEXT,
    format TEXT,
    fingerprint TEXT,
    UNIQUE (zip_name, path)
);
CREATE TABLE IF NOT EXISTS events (
    id SERIAL PRIMARY KEY,
    file_id INTEGER NOT NULL REFERENCES files(id),
    line_no INTEGER NOT NULL,
    ts TEXT,
    pid TEXT,
    level TEXT,
    raw TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ids (
    file_id INTEGER NOT NULL REFERENCES files(id),
    line_no INTEGER NOT NULL,
    kind TEXT NOT NULL,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS field_counts (
    file_id INTEGER NOT NULL REFERENCES files(id),
    field TEXT NOT NULL,
    value TEXT NOT NULL,
    count INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_file ON events(file_id, line_no);
CREATE INDEX IF NOT EXISTS idx_events_level ON events(level);
CREATE INDEX IF NOT EXISTS idx_ids_kv ON ids(kind, value);
CREATE INDEX IF NOT EXISTS idx_ids_file ON ids(file_id);
CREATE INDEX IF NOT EXISTS idx_field_counts_ffv ON field_counts(field, value);
CREATE INDEX IF NOT EXISTS idx_files_zip ON files(zip_name);
CREATE TABLE IF NOT EXISTS log_schemas (
    fingerprint TEXT PRIMARY KEY,
    schema_json TEXT NOT NULL,
    confidence REAL NOT NULL,
    sample TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


def connect() -> psycopg.Connection:
    return psycopg.connect(DATABASE_URL, row_factory=dict_row)


def q(sql: str) -> str:
    return sql.replace("?", "%s")


def execute(conn: psycopg.Connection, sql: str, args: Any = None):
    return conn.execute(q(sql), args)


def executemany(conn: psycopg.Connection, sql: str, rows: list[tuple]) -> None:
    if not rows:
        return
    with conn.cursor() as cur:
        cur.executemany(q(sql), rows)


def init_db(conn: psycopg.Connection) -> None:
    for stmt in SCHEMA.split(";"):
        stmt = stmt.strip()
        if stmt:
            conn.execute(stmt)
    conn.commit()


def reset_zip(conn: psycopg.Connection, zip_name: str) -> None:
    file_ids = [r["id"] for r in execute(conn, "SELECT id FROM files WHERE zip_name = ?", (zip_name,))]
    if not file_ids:
        return
    ph = ",".join("?" * len(file_ids))
    execute(conn, f"DELETE FROM ids WHERE file_id IN ({ph})", file_ids)
    execute(conn, f"DELETE FROM events WHERE file_id IN ({ph})", file_ids)
    execute(conn, f"DELETE FROM field_counts WHERE file_id IN ({ph})", file_ids)
    execute(conn, "DELETE FROM files WHERE zip_name = ?", (zip_name,))
