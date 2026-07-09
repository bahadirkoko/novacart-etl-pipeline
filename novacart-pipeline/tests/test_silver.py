"""Tests for silver layer: validation, quarantine, schema drift."""
import pytest
import pandas as pd
from pipeline.utils.schema import validate_columns, validate_rows


# Inline schema definition — mirrors schemas.yaml for orders so tests are self-contained
# and don't depend on the config file being in a specific location
ORDERS_SCHEMA = {
    "required_columns": ["order_id", "customer_id", "product_id", "order_date", "quantity", "unit_price", "status"],
    "optional_columns": [],
}


def _orders(**overrides):
    # Factory for a single valid order row — tests can override specific fields to inject bad data
    # All values are strings because that's what Bronze hands to Silver (dtype=str from read_csv)
    base = {
        "order_id": "ORD-001", "customer_id": "CUST-001", "product_id": "PROD-001",
        "order_date": "2025-11-07", "quantity": "2", "unit_price": "49.99", "status": "shipped",
        "_source_file": "test.csv", "_ingested_at": "2025-01-01T00:00:00",
    }
    base.update(overrides)  # caller's overrides replace the defaults for that key
    return pd.DataFrame([base])


def _customers(**overrides):
    # Factory for a single valid customer row — override to inject bad email data
    base = {
        "customer_id": "CUST-001", "first_name": "Alice", "last_name": "Smith",
        "email": "alice@example.com", "signup_date": "2024-01-01", "tier": "gold",
        "address_city": "New York", "address_country": "US",
        "_source_file": "customers.json", "_ingested_at": "2025-01-01T00:00:00",
    }
    base.update(overrides)
    return pd.DataFrame([base])


def _products(**overrides):
    # Factory for a single valid product row — override to inject bad data.
    # All values are strings because that's what Bronze hands to Silver.
    base = {
        "product_id": "PROD-001", "name": "Widget", "category": "Gadgets",
        "unit_cost": "12.50", "supplier_id": "SUP-001", "updated_at": "2025-11-07T00:00:00",
        "_source_file": "products.db", "_ingested_at": "2025-01-01T00:00:00",
    }
    base.update(overrides)
    return pd.DataFrame([base])


class FakeLogger:
    # Minimal stand-in for the real logger — captures warnings so tests can assert on them
    # without needing to configure the logging system or write to files
    warnings = []
    def warning(self, msg, **kw): self.warnings.append(msg)
    def info(self, msg, **kw): pass  # info calls are irrelevant to these tests


# --- Happy path ---
def test_valid_order_passes():
    result = validate_rows(_orders(), "orders")
    assert len(result.valid) == 1    # the one good row came through
    assert result.quarantine.empty   # nothing was quarantined


# --- Bad data quarantined ---
def test_zero_quantity_quarantined():
    # quantity=0 means nothing was actually ordered — business rule violation
    result = validate_rows(_orders(quantity="0"), "orders")
    assert result.valid.empty        # bad row should not reach Silver
    assert "invalid_quantity" in result.quarantine.iloc[0]["_rejection_reason"]


def test_negative_price_quarantined():
    result = validate_rows(_orders(unit_price="-5.00"), "orders")
    assert result.valid.empty
    assert "invalid_unit_price" in result.quarantine.iloc[0]["_rejection_reason"]


def test_unknown_status_quarantined():
    # Any status not in the allowed set should be quarantined
    result = validate_rows(_orders(status="unknown_status"), "orders")
    assert result.valid.empty
    assert "unknown_status" in result.quarantine.iloc[0]["_rejection_reason"]


# --- Schema drift ---
def test_additive_schema_drift_warns_not_raises():
    # A new upstream column (additive drift) should warn but let the pipeline continue
    log = FakeLogger()
    df = _orders()
    df["new_unexpected_column"] = "surprise"   # simulate upstream adding a column
    validate_columns(df, ORDERS_SCHEMA, log)   # should not raise
    assert any("schema drift" in w for w in log.warnings)  # but must have warned


def test_subtractive_schema_drift_raises():
    # A missing required column (subtractive drift) must fail hard — the pipeline cannot proceed
    log = FakeLogger()
    df = _orders().drop(columns=["status"])    # simulate upstream removing a required column
    with pytest.raises(ValueError, match="Missing required columns"):
        validate_columns(df, ORDERS_SCHEMA, log)


# --- Multiple bad reasons ---
def test_multiple_bad_reasons_combined():
    # A row that fails multiple checks should have all reasons recorded, not just the first
    result = validate_rows(_orders(quantity="0", unit_price="-1"), "orders")
    reason = result.quarantine.iloc[0]["_rejection_reason"]
    assert "invalid_quantity" in reason
    assert "invalid_unit_price" in reason


# --- Customer email validation ---
def test_valid_customer_passes():
    result = validate_rows(_customers(), "customers")
    assert len(result.valid) == 1
    assert result.quarantine.empty


def test_missing_email_quarantined():
    # A blank email string should be quarantined, not passed through
    result = validate_rows(_customers(email=""), "customers")
    assert result.valid.empty
    assert "missing_email" in result.quarantine.iloc[0]["_rejection_reason"]


@pytest.mark.parametrize("bad_email", [
    "eve-at-example.com",   # no @ at all
    "a@b.c",                # TLD too short (1 letter) — now rejected by tightened regex
    "user@localhost",       # no dot / no TLD
    "has space@x.com",      # space in local part
    "two@@at.com",          # double @
])
def test_malformed_email_quarantined(bad_email):
    # Each of these should fail the tightened regex and be quarantined
    result = validate_rows(_customers(email=bad_email), "customers")
    assert result.valid.empty
    assert "malformed_email" in result.quarantine.iloc[0]["_rejection_reason"]


def test_missing_and_malformed_email_not_double_flagged():
    # A blank email is "missing", not "malformed" — should only carry one reason
    result = validate_rows(_customers(email=""), "customers")
    reason = result.quarantine.iloc[0]["_rejection_reason"]
    assert "missing_email" in reason
    assert "malformed_email" not in reason


# --- Product validation ---
def test_valid_product_passes():
    result = validate_rows(_products(), "products")
    assert len(result.valid) == 1
    assert result.quarantine.empty


def test_negative_unit_cost_quarantined():
    result = validate_rows(_products(unit_cost="-3.00"), "products")
    assert result.valid.empty
    assert "invalid_unit_cost" in result.quarantine.iloc[0]["_rejection_reason"]


def test_zero_unit_cost_quarantined():
    # unit_cost of 0 is a data error for a purchasable product (no cost basis for margin)
    result = validate_rows(_products(unit_cost="0"), "products")
    assert result.valid.empty
    assert "invalid_unit_cost" in result.quarantine.iloc[0]["_rejection_reason"]


def test_non_numeric_unit_cost_quarantined():
    # A non-parseable cost (e.g. "N/A") coerces to NaN and must be quarantined
    result = validate_rows(_products(unit_cost="N/A"), "products")
    assert result.valid.empty
    assert "invalid_unit_cost" in result.quarantine.iloc[0]["_rejection_reason"]


@pytest.mark.parametrize("col", ["product_id", "name", "category", "supplier_id"])
def test_missing_required_product_field_quarantined(col):
    # A blank value in any identity/grouping column should be quarantined with its own reason
    result = validate_rows(_products(**{col: ""}), "products")
    assert result.valid.empty
    assert f"missing_{col}" in result.quarantine.iloc[0]["_rejection_reason"]


def test_invalid_updated_at_quarantined():
    # updated_at is the incremental watermark column — an unparseable value must be caught
    result = validate_rows(_products(updated_at="not-a-date"), "products")
    assert result.valid.empty
    assert "invalid_updated_at" in result.quarantine.iloc[0]["_rejection_reason"]


def test_product_multiple_bad_reasons_combined():
    # A product failing several checks should accumulate all reasons
    result = validate_rows(_products(unit_cost="-1", category="", updated_at="bad"), "products")
    reason = result.quarantine.iloc[0]["_rejection_reason"]
    assert "invalid_unit_cost" in reason
    assert "missing_category" in reason
    assert "invalid_updated_at" in reason


# --- Quarantine idempotency (integration: exercises the real sqlite write path) ---
import sqlite3
from pipeline.silver import process_orders, process_customers, process_products


def _quarantine_rows(quarantine_dir, table):
    with sqlite3.connect(quarantine_dir / "quarantine.db") as conn:
        conn.row_factory = sqlite3.Row
        return conn.execute(f"SELECT * FROM {table}").fetchall()


def test_process_orders_rerun_same_bad_row_not_duplicated(tmp_path):
    # A row that stays bad across two runs of the SAME date must produce exactly
    # ONE quarantine row, not one per run — this was the reported bug (Eve appearing
    # 4 times after 4 identical runs)
    silver_dir = tmp_path / "silver"; silver_dir.mkdir()
    quarantine_dir = tmp_path / "quarantine"; quarantine_dir.mkdir()
    raw = _orders(quantity="0")  # always invalid

    process_orders(raw, silver_dir, quarantine_dir, run_id="run-1")
    process_orders(raw, silver_dir, quarantine_dir, run_id="run-2")

    rows = _quarantine_rows(quarantine_dir, "quarantine_orders")
    assert len(rows) == 1  # not 2 — the second run's delete+insert replaced, not duplicated


def test_process_orders_fixed_row_clears_stale_quarantine(tmp_path):
    # A row quarantined in run 1 that's valid by run 2 (same order_date) must be
    # REMOVED from quarantine, not left behind as a stale entry
    silver_dir = tmp_path / "silver"; silver_dir.mkdir()
    quarantine_dir = tmp_path / "quarantine"; quarantine_dir.mkdir()

    process_orders(_orders(quantity="0"), silver_dir, quarantine_dir, run_id="run-1")
    assert len(_quarantine_rows(quarantine_dir, "quarantine_orders")) == 1

    process_orders(_orders(quantity="2"), silver_dir, quarantine_dir, run_id="run-2")  # now valid
    assert len(_quarantine_rows(quarantine_dir, "quarantine_orders")) == 0


def test_process_orders_different_dates_quarantine_independently(tmp_path):
    # Quarantining a bad row on one date must not touch a different date's quarantine history
    silver_dir = tmp_path / "silver"; silver_dir.mkdir()
    quarantine_dir = tmp_path / "quarantine"; quarantine_dir.mkdir()

    process_orders(_orders(order_date="2025-11-07", quantity="0"), silver_dir, quarantine_dir, run_id="run-1")
    process_orders(_orders(order_date="2025-11-08", quantity="0"), silver_dir, quarantine_dir, run_id="run-2")

    rows = _quarantine_rows(quarantine_dir, "quarantine_orders")
    assert {r["order_date"] for r in rows} == {"2025-11-07", "2025-11-08"}


def test_process_customers_rerun_same_bad_row_not_duplicated(tmp_path):
    # Same scenario as orders, but for customers' full-snapshot (no dedup_col) path
    silver_dir = tmp_path / "silver"; silver_dir.mkdir()
    quarantine_dir = tmp_path / "quarantine"; quarantine_dir.mkdir()
    raw = _customers(email="eve-at-example.com")

    for run_id in ("run-1", "run-2", "run-3", "run-4"):
        process_customers(raw, silver_dir, quarantine_dir, run_id=run_id)

    rows = _quarantine_rows(quarantine_dir, "quarantine_customers")
    assert len(rows) == 1  # not 4 — one per run was the reported bug


def test_process_customers_fixed_email_clears_stale_quarantine(tmp_path):
    silver_dir = tmp_path / "silver"; silver_dir.mkdir()
    quarantine_dir = tmp_path / "quarantine"; quarantine_dir.mkdir()

    process_customers(_customers(email="eve-at-example.com"), silver_dir, quarantine_dir, run_id="run-1")
    assert len(_quarantine_rows(quarantine_dir, "quarantine_customers")) == 1

    process_customers(_customers(email="eve@example.com"), silver_dir, quarantine_dir, run_id="run-2")
    assert len(_quarantine_rows(quarantine_dir, "quarantine_customers")) == 0


def test_process_products_rerun_same_bad_row_not_duplicated(tmp_path):
    silver_dir = tmp_path / "silver"; silver_dir.mkdir()
    quarantine_dir = tmp_path / "quarantine"; quarantine_dir.mkdir()
    raw = _products(unit_cost="-1")

    process_products(raw, silver_dir, quarantine_dir, run_id="run-1")
    process_products(raw, silver_dir, quarantine_dir, run_id="run-2")

    rows = _quarantine_rows(quarantine_dir, "quarantine_products")
    assert len(rows) == 1
