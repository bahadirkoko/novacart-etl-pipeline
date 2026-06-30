"""Warehouse helpers: incremental watermark tracking for products."""
import sqlite3
from pathlib import Path


def get_last_products_watermark(db_path: Path) -> str | None:
    """Return the max updated_at seen in the last successful run, or None for full load."""
    try:
        with sqlite3.connect(db_path) as conn:
            # MAX(finished_at) of successful runs gives us the timestamp to use as the
            # products watermark — any product updated after this point is considered "changed"
            row = conn.execute("""
                SELECT MAX(finished_at) FROM pipeline_runs
                WHERE status = 'success'
            """).fetchone()
            # row[0] is None if no successful runs exist yet → triggers a full load
            return row[0] if row and row[0] else None
    except sqlite3.OperationalError:
        # pipeline_runs table doesn't exist yet (very first run) — return None for full load
        return None
