"""Tests for bronze layer: raw persistence, run_id stamping, duplicate detection, history accumulation."""
import sqlite3
import pandas as pd
from pipeline.bronze import land_orders, land_customers, land_products


# --- Writing raw data ---
def test_land_orders_writes_all_rows(tmp_path):
    df = pd.DataFrame([
        {"order_id": "ORD-1", "order_date": "2025-11-07", "customer_id": "CUST-1"},
        {"order_id": "ORD-2", "order_date": "2025-11-07", "customer_id": "CUST-2"},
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
    land_orders(pd.DataFrame([{"order_id": "ORD-1", "order_date": "2025-11-07"}]), tmp_path, run_id="run-1")
    land_customers(pd.DataFrame([{"customer_id": "CUST-1"}]), tmp_path, run_id="run-1")
    land_products(pd.DataFrame([{"product_id": "PROD-1"}]), tmp_path, run_id="run-1")

    db_path = tmp_path / "bronze.db"
    assert db_path.exists()
    with sqlite3.connect(db_path) as conn:
        tables = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()}
    assert tables == {"raw_orders", "raw_customers", "raw_products"}


# --- History accumulation: orders (partitioned by order_date) ---
def test_land_orders_same_date_overwrites_only_that_date(tmp_path):
    # Re-running the SAME order_date must replace only that date's rows, not duplicate them
    land_orders(pd.DataFrame([
        {"order_id": "ORD-1", "order_date": "2025-11-07"},
        {"order_id": "ORD-2", "order_date": "2025-11-07"},
    ]), tmp_path, run_id="run-1")
    land_orders(pd.DataFrame([
        {"order_id": "ORD-3", "order_date": "2025-11-07"},
    ]), tmp_path, run_id="run-2")

    with sqlite3.connect(tmp_path / "bronze.db") as conn:
        rows = conn.execute("SELECT order_id FROM raw_orders WHERE order_date='2025-11-07'").fetchall()
    assert [r[0] for r in rows] == ["ORD-3"]


def test_land_orders_different_dates_accumulate(tmp_path):
    # Regression test: running a NEW date must not wipe out a previously-landed date.
    # This was the original bug — if_exists="replace" destroyed all prior history.
    land_orders(pd.DataFrame([{"order_id": "ORD-1", "order_date": "2025-11-07"}]), tmp_path, run_id="run-1")
    land_orders(pd.DataFrame([{"order_id": "ORD-2", "order_date": "2025-11-08"}]), tmp_path, run_id="run-2")

    with sqlite3.connect(tmp_path / "bronze.db") as conn:
        dates = {r[0] for r in conn.execute("SELECT order_date FROM raw_orders").fetchall()}
    assert dates == {"2025-11-07", "2025-11-08"}  # both dates present — neither wiped the other


# --- History accumulation: products (partitioned by product_id, incremental loads) ---
def test_land_products_same_id_overwrites_only_that_product(tmp_path):
    # Re-ingesting the same product_id (e.g. it changed again) must replace only that
    # product's row, not duplicate it
    land_products(pd.DataFrame([{"product_id": "PROD-1", "unit_cost": "10.00"}]), tmp_path, run_id="run-1")
    land_products(pd.DataFrame([{"product_id": "PROD-1", "unit_cost": "12.00"}]), tmp_path, run_id="run-2")

    with sqlite3.connect(tmp_path / "bronze.db") as conn:
        rows = conn.execute("SELECT unit_cost FROM raw_products WHERE product_id='PROD-1'").fetchall()
    assert [r[0] for r in rows] == ["12.00"]


def test_land_products_incremental_batch_does_not_wipe_prior_catalog(tmp_path):
    # Regression test: products load incrementally (only rows changed since the watermark).
    # A later run containing just ONE changed product must not wipe out every other
    # product previously accumulated in bronze from earlier runs.
    land_products(pd.DataFrame([
        {"product_id": "PROD-1", "unit_cost": "10.00"},
        {"product_id": "PROD-2", "unit_cost": "20.00"},
    ]), tmp_path, run_id="run-1")
    # Next run's incremental batch only contains PROD-2 (the one that changed)
    land_products(pd.DataFrame([{"product_id": "PROD-2", "unit_cost": "25.00"}]), tmp_path, run_id="run-2")

    with sqlite3.connect(tmp_path / "bronze.db") as conn:
        ids = {r[0] for r in conn.execute("SELECT product_id FROM raw_products").fetchall()}
    assert ids == {"PROD-1", "PROD-2"}  # PROD-1 survived even though it wasn't in the latest batch


# --- Customers: full snapshot, no partition — replace is correct ---
def test_land_customers_full_snapshot_replaces_entirely(tmp_path):
    # Customers has no natural partition key — every run is the full current customer list,
    # so the whole table SHOULD be replaced (unlike orders/products)
    land_customers(pd.DataFrame([
        {"customer_id": "CUST-1"}, {"customer_id": "CUST-2"},
    ]), tmp_path, run_id="run-1")
    land_customers(pd.DataFrame([{"customer_id": "CUST-1"}]), tmp_path, run_id="run-2")

    with sqlite3.connect(tmp_path / "bronze.db") as conn:
        ids = {r[0] for r in conn.execute("SELECT customer_id FROM raw_customers").fetchall()}
    assert ids == {"CUST-1"}  # CUST-2 correctly dropped — no longer in the latest full snapshot


# --- run_id stamping ---
def test_run_id_stamped_on_every_row(tmp_path):
    df = pd.DataFrame([
        {"order_id": "ORD-1", "order_date": "2025-11-07"},
        {"order_id": "ORD-2", "order_date": "2025-11-07"},
    ])
    land_orders(df, tmp_path, run_id="run-abc-123")
    with sqlite3.connect(tmp_path / "bronze.db") as conn:
        run_ids = [r[0] for r in conn.execute("SELECT _run_id FROM raw_orders").fetchall()]
    assert run_ids == ["run-abc-123", "run-abc-123"]


def test_land_orders_does_not_mutate_input_dataframe(tmp_path):
    # _stamp_run_id must copy before adding _run_id — the caller's original df should be untouched
    df = pd.DataFrame([{"order_id": "ORD-1", "order_date": "2025-11-07"}])
    land_orders(df, tmp_path, run_id="run-1")
    assert "_run_id" not in df.columns


# --- Duplicate detection ---
def test_duplicate_rows_logged_as_warning(tmp_path, caplog):
    # Two fully identical rows — should trigger a duplicate-count warning
    df = pd.DataFrame([
        {"order_id": "ORD-1", "order_date": "2025-11-07", "customer_id": "CUST-1"},
        {"order_id": "ORD-1", "order_date": "2025-11-07", "customer_id": "CUST-1"},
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
        {"order_id": "ORD-1", "order_date": "2025-11-07", "customer_id": "CUST-1"},
        {"order_id": "ORD-1", "order_date": "2025-11-07", "customer_id": "CUST-1"},
    ])
    land_orders(df, tmp_path, run_id="run-1")
    with sqlite3.connect(tmp_path / "bronze.db") as conn:
        count = conn.execute("SELECT COUNT(*) FROM raw_orders").fetchone()[0]
    assert count == 2


def test_no_duplicates_no_warning_logged(tmp_path, caplog):
    df = pd.DataFrame([
        {"order_id": "ORD-1", "order_date": "2025-11-07", "customer_id": "CUST-1"},
        {"order_id": "ORD-2", "order_date": "2025-11-07", "customer_id": "CUST-2"},
    ])
    with caplog.at_level("WARNING", logger="bronze"):
        land_orders(df, tmp_path, run_id="run-1")

    warnings = [r for r in caplog.records if "duplicate rows detected" in r.getMessage()]
    assert warnings == []
