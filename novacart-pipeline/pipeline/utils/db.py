"""Shared SQLite connection helpers and run-metadata table management."""
import sqlite3 #file db pytohn builtin, .db files, file on disk
import uuid #universal unique identifier random ID creation, never collapse even different machine
from pathlib import Path #modern path work, using oop approach for files and directory files
from datetime import datetime, timezone #timestamps, work with dates and formatting them
from contextlib import contextmanager #makes @contextmanager decorator work, auto colse without using commit, close


# ---------------------------------------------------------------------------
# get_connection
# ---------------------------------------------------------------------------
# A context manager that handles the full lifecycle of a SQLite connection:
# open → yield (caller does work) → commit on success OR rollback on error → close.
#
# Using @contextmanager means callers write:
#     with get_connection(db_path) as conn:
#         conn.execute(...)
# and never have to worry about committing or closing manually.
# ---------------------------------------------------------------------------
@contextmanager
def get_connection(db_path: Path):
    conn = sqlite3.connect(db_path)

    # row_factory=sqlite3.Row makes query results behave like dicts:
    # row["column_name"] instead of row[0] — much safer and more readable
    conn.row_factory = sqlite3.Row

    # WAL (Write-Ahead Logging) mode: allows reads and writes to happen
    # concurrently without blocking each other. Important because the pipeline
    # reads and writes to the same databases in overlapping stages.
    conn.execute("PRAGMA journal_mode=WAL")

    try:
        yield conn          # caller executes their SQL here
        conn.commit()       # only reached if no exception was raised
    except Exception:
        conn.rollback()     # undo everything in this transaction if anything failed
        raise               # re-raise so the caller/orchestrator sees the error
    finally:
        conn.close()        # always runs, even if rollback raised a second exception


# ---------------------------------------------------------------------------
# init_metadata_table
# ---------------------------------------------------------------------------
# Creates the pipeline_runs table if it doesn't already exist.
# Called once at startup (in run.py) before any run begins.
# "CREATE TABLE IF NOT EXISTS" makes this safe to call on every startup —
# it's a no-op if the table is already there.
# ---------------------------------------------------------------------------
def init_metadata_table(db_path: Path) -> None:
    with get_connection(db_path) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS pipeline_runs (
                run_id      TEXT PRIMARY KEY,      -- UUID generated at run start
                run_date    TEXT NOT NULL,          -- the business date being processed (e.g. "2025-11-08")
                status      TEXT NOT NULL,          -- "running" → "success" or "failure"
                started_at  TEXT NOT NULL,          -- ISO timestamp, UTC
                finished_at TEXT,                   -- NULL until the run completes
                error       TEXT,                   -- NULL on success; exception message on failure
                -- Row counts per stage — what an on-call engineer checks first to find where things broke
                rows_ingested_orders    INTEGER,
                rows_ingested_customers INTEGER,
                rows_ingested_products  INTEGER,
                rows_silver_orders      INTEGER,
                rows_quarantined        INTEGER,
                rows_gold_fact          INTEGER
            )
        """)


# ---------------------------------------------------------------------------
# start_run
# ---------------------------------------------------------------------------
# Called at the very beginning of a pipeline run.
# Generates a unique run_id (UUID), inserts a "running" record, and returns
# the run_id so every downstream stage can tag its logs and metadata with it.
#
# Why UUID? It's collision-proof across machines and re-runs — no two runs
# will ever share an ID, even if the same date is processed multiple times.
# ---------------------------------------------------------------------------
def start_run(db_path: Path, run_date: str) -> str:
    run_id = str(uuid.uuid4())
    with get_connection(db_path) as conn:
        conn.execute(
            "INSERT INTO pipeline_runs (run_id, run_date, status, started_at) VALUES (?,?,?,?)",
            (run_id, run_date, "running", datetime.now(timezone.utc).isoformat()),
        )
    return run_id  # returned to run.py so it can be passed through the whole pipeline


# ---------------------------------------------------------------------------
# finish_run
# ---------------------------------------------------------------------------
# Called at the very end of a pipeline run (success or failure).
# Updates the existing "running" record with the final status, finish time,
# optional error message, and all the row counts collected during the run.
#
# The **counts trick: the caller passes row counts as keyword arguments, e.g.:
#     finish_run(db_path, run_id, "success",
#                rows_ingested_orders=342,
#                rows_silver_orders=339,
#                rows_quarantined=3)
# This dynamically builds the SET clause so you don't need a fixed signature
# for every possible combination of counts you might want to record.
# ---------------------------------------------------------------------------
def finish_run(db_path: Path, run_id: str, status: str, error: str | None = None, **counts) -> None:
    # Build "col1 = ?, col2 = ?" dynamically from whatever counts were passed in
    fields = ", ".join(f"{k} = ?" for k in counts)
    values = list(counts.values())

    sql = f"""
        UPDATE pipeline_runs
        SET status = ?, finished_at = ?, error = ?{', ' + fields if fields else ''}
        WHERE run_id = ?
    """
    with get_connection(db_path) as conn:
        conn.execute(sql, [status, datetime.now(timezone.utc).isoformat(), error] + values + [run_id])