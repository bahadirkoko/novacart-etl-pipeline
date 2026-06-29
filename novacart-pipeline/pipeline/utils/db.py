"""Shared SQLite connection helpers and run-metadata table management."""
import sqlite3
import uuid
from pathlib import Path
from datetime import datetime, timezone
from contextlib import contextmanager


@contextmanager
def get_connection(db_path: Path):
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_metadata_table(db_path: Path) -> None:
    with get_connection(db_path) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS pipeline_runs (
                run_id      TEXT PRIMARY KEY,
                run_date    TEXT NOT NULL,
                status      TEXT NOT NULL,
                started_at  TEXT NOT NULL,
                finished_at TEXT,
                error       TEXT,
                rows_ingested_orders   INTEGER,
                rows_ingested_customers INTEGER,
                rows_ingested_products  INTEGER,
                rows_silver_orders     INTEGER,
                rows_quarantined       INTEGER,
                rows_gold_fact         INTEGER
            )
        """)


def start_run(db_path: Path, run_date: str) -> str:
    run_id = str(uuid.uuid4())
    with get_connection(db_path) as conn:
        conn.execute(
            "INSERT INTO pipeline_runs (run_id, run_date, status, started_at) VALUES (?,?,?,?)",
            (run_id, run_date, "running", datetime.now(timezone.utc).isoformat()),
        )
    return run_id


def finish_run(db_path: Path, run_id: str, status: str, error: str | None = None, **counts) -> None:
    fields = ", ".join(f"{k} = ?" for k in counts)
    values = list(counts.values())
    sql = f"""
        UPDATE pipeline_runs
        SET status = ?, finished_at = ?, error = ?{', ' + fields if fields else ''}
        WHERE run_id = ?
    """
    with get_connection(db_path) as conn:
        conn.execute(sql, [status, datetime.now(timezone.utc).isoformat(), error] + values + [run_id])
