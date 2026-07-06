"""Tests for bronze layer: raw persistence, run_id stamping, duplicate detection."""
import sqlite3
import pandas as pd
from pipeline.bronze import land_orders, land_customers, land_products


# --- Writing raw data ---
def test_land_orders_writes_all_rows(tmp_path):
    df = pd.DataFrame([
        {"order_id": "ORD-1", "customer_id": "CUST-1"},
        {"order_id": "ORD-2", "customer_id": "CUST-2"},
    ])
    land_orders(df, tmp_path, run_id="run-1")
    with sqlite3.connect(tmp_path / "bronze.db") as conn:
        rows = conn.execute("SELECT order_id, customer_id FROM raw_orders").fetchall()
    assert len(rows) == 2


def test_land_customers_writes_all_rows(tmp_path):
    df = pd.DataFrame([{"customer_id": "CUST-1", "email": "a@x.com"}])
    land_customers(df, tmp_path, run_id="run-1")
    with sqlite3.connect(tmp_path / "bronze.db") as conn:
        rows = conn.execute("SELECT customer_id, email FROM raw_customers").fetchall()
    assert len(rows) == 1


def test_land_products_writes_all_rows(tmp_path):
    df = pd.DataFrame([{"product_id": "PROD-1", "unit_cost": "12.50"}])
    land_products(df, tmp_path, run_id="run-1")
    with sqlite3.connect(tmp_path / "bronze.db") as conn:
        rows = conn.execute("SELECT product_id, unit_cost FROM raw_products").fetchall()
    assert len(rows) == 1


# --- All three sources share one DB file ---
def test_all_three_sources_share_one_db_file(tmp_path):
    land_orders(pd.DataFrame([{"order_id": "ORD-1"}]), tmp_path, run_id="run-1")
    land_customers(pd.DataFrame([{"customer_id": "CUST-1"}]), tmp_path, run_id="run-1")
    land_products(pd.DataFrame([{"product_id": "PROD-1"}]), tmp_path, run_id="run-1")

    db_path = tmp_path / "bronze.db"
    assert db_path.exists()
    with sqlite3.connect(db_path) as conn:
        tables = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()}
    assert tables == {"raw_orders", "raw_customers", "raw_products"}


# --- Bronze is a snapshot, not a history ---
def test_land_orders_replaces_not_appends(tmp_path):
    # First run lands 2 rows
    land_orders(pd.DataFrame([{"order_id": "ORD-1"}, {"order_id": "ORD-2"}]), tmp_path, run_id="run-1")
    # Second run lands a single, different row — must REPLACE, not accumulate history
    land_orders(pd.DataFrame([{"order_id": "ORD-3"}]), tmp_path, run_id="run-2")
    with sqlite3.connect(tmp_path / "bronze.db") as conn:
        rows = conn.execute("SELECT order_id FROM raw_orders").fetchall()
    assert len(rows) == 1
    assert rows[0][0] == "ORD-3"


# --- run_id stamping ---
def test_run_id_stamped_on_every_row(tmp_path):
    df = pd.DataFrame([{"order_id": "ORD-1"}, {"order_id": "ORD-2"}])
    land_orders(df, tmp_path, run_id="run-abc-123")
    with sqlite3.connect(tmp_path / "bronze.db") as conn:
        run_ids = [r[0] for r in conn.execute("SELECT _run_id FROM raw_orders").fetchall()]
    assert run_ids == ["run-abc-123", "run-abc-123"]


def test_land_orders_does_not_mutate_input_dataframe(tmp_path):
    # _stamp_run_id must copy before adding _run_id — the caller's original df should be untouched
    df = pd.DataFrame([{"order_id": "ORD-1"}])
    land_orders(df, tmp_path, run_id="run-1")
    assert "_run_id" not in df.columns


# --- Duplicate detection ---
def test_duplicate_rows_logged_as_warning(tmp_path, caplog):
    # Two fully identical rows — should trigger a duplicate-count warning
    df = pd.DataFrame([
        {"order_id": "ORD-1", "customer_id": "CUST-1"},
        {"order_id": "ORD-1", "customer_id": "CUST-1"},
    ])
    with caplog.at_level("WARNING", logger="bronze"):
        land_orders(df, tmp_path, run_id="run-1")

    warnings = [r for r in caplog.records if "duplicate rows detected" in r.getMessage()]
    assert len(warnings) == 1
    assert warnings[0].duplicate_count == 1   # 1 row is a duplicate of an earlier one
    assert warnings[0].source == "orders"


def test_duplicates_are_not_dropped(tmp_path):
    # Bronze only observes and reports duplicates — Silver decides what to do with them.
    # Both rows must still be written to raw_orders.
    df = pd.DataFrame([
        {"order_id": "ORD-1", "customer_id": "CUST-1"},
        {"order_id": "ORD-1", "customer_id": "CUST-1"},
    ])
    land_orders(df, tmp_path, run_id="run-1")
    with sqlite3.connect(tmp_path / "bronze.db") as conn:
        count = conn.execute("SELECT COUNT(*) FROM raw_orders").fetchone()[0]
    assert count == 2


def test_no_duplicates_no_warning_logged(tmp_path, caplog):
    df = pd.DataFrame([
        {"order_id": "ORD-1", "customer_id": "CUST-1"},
        {"order_id": "ORD-2", "customer_id": "CUST-2"},
    ])
    with caplog.at_level("WARNING", logger="bronze"):
        land_orders(df, tmp_path, run_id="run-1")

    warnings = [r for r in caplog.records if "duplicate rows detected" in r.getMessage()]
    assert warnings == []
