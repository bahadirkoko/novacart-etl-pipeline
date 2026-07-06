"""Tests for ingestion modules."""
import json
import pytest
import pandas as pd
from pathlib import Path
from pipeline.ingestion.orders import read_orders
from pipeline.ingestion.customers import read_customers
from pipeline.ingestion.products import read_products

# Point tests at the real landing data so we're testing against actual source files
LANDING = Path(__file__).parent.parent / "data" / "landing"


def test_read_orders_happy_path():
    df = read_orders("2025-11-07", LANDING)
    assert not df.empty                          # file was found and has rows
    assert "order_id" in df.columns             # core business column present
    assert "_source_file" in df.columns         # provenance metadata was attached
    assert "_ingested_at" in df.columns         # ingestion timestamp was attached


def test_read_orders_missing_file():
    # A date with no file should raise immediately, not return an empty DataFrame
    with pytest.raises(FileNotFoundError):
        read_orders("1999-01-01", LANDING)


def test_read_customers_flattens_address():
    df = read_customers(LANDING)
    # Nested {"address": {"city": ..., "country": ...}} should be flattened by json_normalize
    assert "address_city" in df.columns
    assert "address_country" in df.columns
    # The original nested key should be gone — not a dict column anymore
    assert "address" not in df.columns


def test_read_customers_rejects_non_list_json(tmp_path):
    # If the export is a single object (not a JSON array), it must fail loudly
    # rather than silently producing a malformed one-row frame
    customers_dir = tmp_path / "customers"
    customers_dir.mkdir()
    (customers_dir / "customers.json").write_text(json.dumps({"customer_id": "CUST-001"}))
    with pytest.raises(ValueError, match="Expected a list of customer records"):
        read_customers(tmp_path)


def test_read_products_full_load():
    # No `since` argument → full table scan, must return all rows
    df = read_products(LANDING)
    assert not df.empty
    assert "product_id" in df.columns


def test_read_products_incremental_since_future():
    # A far-future watermark means nothing has been updated since then → empty result
    # This is the expected behavior when no products changed since the last run
    df = read_products(LANDING, since="2099-01-01T00:00:00")
    assert df.empty
