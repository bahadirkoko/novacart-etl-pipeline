"""Tests for db utils: watermark round-trip and query_to_df helper."""
import pytest
import sqlite3
import tempfile
from pathlib import Path

from pipeline.utils.db import (
    get_connection,
    save_watermark,
    get_watermark,
    query_to_df,
)


def _db():
    """Return a path to a fresh (empty) SQLite DB in a temp file — tests never share state."""
    return Path(tempfile.mktemp(suffix=".db"))


# --- Watermark helpers ---
def test_get_watermark_none_on_first_run():
    # No watermark saved yet (and table doesn't even exist) → must return None,
    # which is the signal for ingestion.products to do a FULL load
    db = _db()
    assert get_watermark(db, "products") is None


def test_save_then_get_watermark_round_trip():
    db = _db()
    save_watermark(db, "products", "2025-11-07T00:00:00")
    assert get_watermark(db, "products") == "2025-11-07T00:00:00"


def test_save_watermark_overwrites_existing():
    # Saving the same source twice must upsert (one row), keeping the latest value
    db = _db()
    save_watermark(db, "products", "2025-11-07T00:00:00")
    save_watermark(db, "products", "2025-11-08T00:00:00")
    assert get_watermark(db, "products") == "2025-11-08T00:00:00"
    # Verify only a single row exists for this source — no duplicate accumulation
    with sqlite3.connect(db) as conn:
        count = conn.execute(
            "SELECT COUNT(*) FROM pipeline_watermarks WHERE source='products'"
        ).fetchone()[0]
    assert count == 1


def test_watermarks_are_isolated_per_source():
    # Different sources must not clobber each other's watermarks
    db = _db()
    save_watermark(db, "products", "2025-11-07T00:00:00")
    save_watermark(db, "orders", "2025-11-01T00:00:00")
    assert get_watermark(db, "products") == "2025-11-07T00:00:00"
    assert get_watermark(db, "orders") == "2025-11-01T00:00:00"


def test_get_watermark_unknown_source_returns_none():
    # Table exists (products was saved) but the requested source has no row → None
    db = _db()
    save_watermark(db, "products", "2025-11-07T00:00:00")
    assert get_watermark(db, "customers") is None


# --- query_to_df ---
def test_query_to_df_returns_rows():
    db = _db()
    # Seed a small table using the shared connection helper
    with get_connection(db) as conn:
        conn.execute("CREATE TABLE t (id INTEGER, name TEXT)")
        conn.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
    df = query_to_df(db, "SELECT * FROM t ORDER BY id")
    assert list(df.columns) == ["id", "name"]
    assert len(df) == 2
    assert df.iloc[0]["name"] == "a"


def test_query_to_df_with_params():
    # Parameterized query must filter correctly and safely (no string interpolation)
    db = _db()
    with get_connection(db) as conn:
        conn.execute("CREATE TABLE t (id INTEGER, name TEXT)")
        conn.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
    df = query_to_df(db, "SELECT * FROM t WHERE id = ?", params=(2,))
    assert len(df) == 1
    assert df.iloc[0]["name"] == "b"


def test_query_to_df_empty_result():
    # A query matching nothing returns an empty DataFrame, not an error
    db = _db()
    with get_connection(db) as conn:
        conn.execute("CREATE TABLE t (id INTEGER)")
    df = query_to_df(db, "SELECT * FROM t")
    assert df.empty
