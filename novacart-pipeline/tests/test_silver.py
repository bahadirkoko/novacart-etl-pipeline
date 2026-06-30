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
