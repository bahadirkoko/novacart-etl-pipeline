"""Tests for gold layer: idempotency, SCD2, backfill."""
import pytest
import sqlite3
import pandas as pd
from pathlib import Path
import tempfile

from pipeline.gold import init_warehouse, load_fact_orders, load_dim_customer_scd2, load_dim_product_scd1


def _warehouse():
    """Return a path to a fresh, initialized warehouse SQLite DB in a temp file."""
    tmp = tempfile.mktemp(suffix=".db")  # unique path per test — tests never share state
    db = Path(tmp)
    init_warehouse(db)  # creates all four tables
    return db


def _orders_df(rows):
    # Helper to build a minimal orders DataFrame with the columns fact_orders needs
    return pd.DataFrame(rows, columns=["order_id", "order_date", "customer_id", "product_id", "quantity", "unit_price", "status"])


def _customers_df(rows):
    # Helper to build a minimal customers DataFrame with the columns dim_customer needs
    return pd.DataFrame(rows, columns=["customer_id", "first_name", "last_name", "email", "address_city", "address_country", "signup_date", "tier"])


# --- Idempotency ---
def test_fact_orders_idempotent():
    db = _warehouse()
    orders = _orders_df([("ORD-1", "2025-11-07", "CUST-1", "PROD-1", 1, 10.0, "shipped")])
    load_fact_orders(orders, db)
    load_fact_orders(orders, db)  # exact same data loaded again — simulates a pipeline re-run
    with sqlite3.connect(db) as conn:
        count = conn.execute("SELECT COUNT(*) FROM fact_orders").fetchone()[0]
    assert count == 1  # still just one row — no duplicate was inserted


# --- Duplicate handling ---
def test_fact_orders_new_date_not_duplicate():
    # Two different orders on two different dates — both should be inserted (not treated as duplicates)
    db = _warehouse()
    o1 = _orders_df([("ORD-1", "2025-11-07", "CUST-1", "PROD-1", 1, 10.0, "shipped")])
    o2 = _orders_df([("ORD-2", "2025-11-08", "CUST-1", "PROD-1", 2, 10.0, "delivered")])
    load_fact_orders(o1, db)
    load_fact_orders(o2, db)
    with sqlite3.connect(db) as conn:
        count = conn.execute("SELECT COUNT(*) FROM fact_orders").fetchone()[0]
    assert count == 2  # both rows present — different order_id/date combos are not duplicates


# --- SCD Type 2 ---
def test_scd2_customer_address_change_creates_new_version():
    db = _warehouse()
    # v1: customer lives in New York
    v1 = _customers_df([("CUST-1", "Alice", "Smith", "a@x.com", "New York", "US", "2024-01-01", "gold")])
    load_dim_customer_scd2(v1, db, "2025-11-01")
    # v2: customer moves to London — a tracked attribute changed, so a new version must be created
    v2 = _customers_df([("CUST-1", "Alice", "Smith", "a@x.com", "London", "GB", "2024-01-01", "gold")])
    load_dim_customer_scd2(v2, db, "2025-11-07")
    with sqlite3.connect(db) as conn:
        conn.row_factory = sqlite3.Row   # access columns by name for readable assertions
        rows = conn.execute("SELECT * FROM dim_customer WHERE customer_id='CUST-1'").fetchall()
    assert len(rows) == 2                 # one expired version + one current version
    current = [r for r in rows if r["is_current"] == 1]
    assert len(current) == 1             # exactly one active record
    assert current[0]["address_city"] == "London"  # current version reflects the new address


def test_scd2_no_change_no_new_version():
    # Exact same attributes loaded twice — no tracked field changed, so no new row should be inserted
    db = _warehouse()
    v1 = _customers_df([("CUST-1", "Alice", "Smith", "a@x.com", "New York", "US", "2024-01-01", "gold")])
    load_dim_customer_scd2(v1, db, "2025-11-01")
    load_dim_customer_scd2(v1, db, "2025-11-07")  # same data, different run date
    with sqlite3.connect(db) as conn:
        count = conn.execute("SELECT COUNT(*) FROM dim_customer").fetchone()[0]
    assert count == 1  # no new version created — data didn't change


# --- Backfill ---
def test_backfill_earlier_date_does_not_duplicate():
    # Simulates backfilling a missed earlier date after a later date was already loaded
    # The earlier date's orders must insert cleanly without affecting the later date's rows
    db = _warehouse()
    orders_nov8 = _orders_df([("ORD-5", "2025-11-08", "CUST-1", "PROD-1", 1, 10.0, "shipped")])
    load_fact_orders(orders_nov8, db)      # load Nov 8 first
    orders_nov7 = _orders_df([("ORD-1", "2025-11-07", "CUST-1", "PROD-1", 2, 10.0, "delivered")])
    load_fact_orders(orders_nov7, db)      # then backfill Nov 7
    with sqlite3.connect(db) as conn:
        count = conn.execute("SELECT COUNT(*) FROM fact_orders").fetchone()[0]
    assert count == 2  # both dates present — backfill didn't overwrite Nov 8


def test_backfilled_order_links_to_customer_version_active_on_order_date():
    # Regression test: fact_orders must join to the dim_customer version that was
    # ACTIVE ON THE ORDER'S DATE, not whichever version happens to be is_current=1
    # right now. Without this, backfilling an old order after a customer has since
    # changed would wrongly attribute history to a version that didn't exist yet.
    db = _warehouse()

    # Customer starts in New York
    v1 = _customers_df([("CUST-1", "Alice", "Smith", "a@x.com", "New York", "US", "2024-01-01", "gold")])
    load_dim_customer_scd2(v1, db, "2025-11-01")
    # Customer moves to London on 2025-11-10 — v1 expires, v2 becomes current
    v2 = _customers_df([("CUST-1", "Alice", "Smith", "a@x.com", "London", "GB", "2024-01-01", "gold")])
    load_dim_customer_scd2(v2, db, "2025-11-10")

    # Now backfill an order placed BEFORE the move, while the customer still lived in New York
    order = _orders_df([("ORD-1", "2025-11-01", "CUST-1", "PROD-1", 1, 10.0, "shipped")])
    load_fact_orders(order, db)

    with sqlite3.connect(db) as conn:
        conn.row_factory = sqlite3.Row
        fact = conn.execute("SELECT customer_key FROM fact_orders WHERE order_id='ORD-1'").fetchone()
        dim = conn.execute(
            "SELECT address_city FROM dim_customer WHERE surrogate_key=?", (fact["customer_key"],)
        ).fetchone()

    assert dim["address_city"] == "New York"  # linked to the version active when the order happened
