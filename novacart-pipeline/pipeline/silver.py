"""Silver layer: validate, clean, type-cast, and quarantine bad rows."""
import pandas as pd
import sqlite3
from pathlib import Path
from pipeline.utils.schema import validate_columns, validate_rows, load_schema
from pipeline.utils.logger import get_logger

logger = get_logger("silver")

# Resolve schemas.yaml relative to this file so the path works from any working directory
SCHEMA_PATH = Path(__file__).parent.parent / "config" / "schemas.yaml"


def _write(df: pd.DataFrame, db_path: Path, table: str, dedup_col: str | None = None, dedup_values: list | None = None) -> None:
    """
    Persist df into `table`, accumulating history instead of wiping it on every run.
    Same contract as bronze._write_to_sqlite — see that docstring for the rationale.

    dedup_values must be derived from the FULL incoming batch, not from df itself —
    df here is a SUBSET after the valid/quarantine split, and that subset can
    legitimately be empty (e.g. every row for a date got quarantined, or every
    previously-bad row is now clean). Deriving delete values from df would skip
    the cleanup delete whenever df is empty, silently leaving stale rows behind
    for that partition. Callers pass the partition value(s) from the pre-split batch.
    """
    with sqlite3.connect(db_path) as conn:
        if dedup_col is None:
            # pandas to_sql with if_exists="replace" correctly drops+recreates the table
            # even when df is empty, so this branch handles the empty case correctly on its own
            df.to_sql(table, conn, if_exists="replace", index=False)
            return

        if dedup_values:
            placeholders = ",".join("?" for _ in dedup_values)
            try:
                conn.execute(f"DELETE FROM {table} WHERE {dedup_col} IN ({placeholders})", dedup_values)
            except sqlite3.OperationalError:
                pass  # table doesn't exist yet (first run ever) — nothing to delete
        if not df.empty:
            df.to_sql(table, conn, if_exists="append", index=False)


def _write_quarantine(
    df: pd.DataFrame, quarantine_dir: Path, source: str, run_id: str,
    dedup_col: str | None = None, dedup_values: list | None = None,
) -> None:
    """
    Persist quarantined rows with the same idempotency contract as _write: re-running
    the same partition reproduces the same quarantined rows, not a fresh duplicate
    every run — and a row that was bad before but is now clean gets cleared out
    instead of lingering forever. This reuses _write rather than plain append-forever.
    """
    db_path = quarantine_dir / "quarantine.db"
    _write(df, db_path, f"quarantine_{source}", dedup_col=dedup_col, dedup_values=dedup_values)
    if not df.empty:
        logger.warning("rows quarantined", stage="silver", source=source, rows_quarantined=len(df), run_id=run_id)


def process_orders(raw: pd.DataFrame, silver_dir: Path, quarantine_dir: Path, run_id: str) -> pd.DataFrame:
    schema = load_schema(SCHEMA_PATH, "orders")      # fetch expected columns from schemas.yaml
    validate_columns(raw, schema, logger)             # raises if required column is missing; warns on extras
    result = validate_rows(raw, "orders")             # splits rows into valid / quarantine based on business rules

    # Partition values from the FULL pre-split batch (never empty for a real run), normalized
    # the same way `clean["order_date"]` is below — so the delete step matches whatever format
    # previous runs actually stored, regardless of which subset (valid/quarantine) is empty
    order_dates = pd.to_datetime(raw["order_date"], errors="coerce").dt.date.astype(str).dropna().unique().tolist()

    _write_quarantine(
        result.quarantine, quarantine_dir, "orders", run_id, dedup_col="order_date", dedup_values=order_dates,
    )  # persist bad rows with rejection reason; also clears stale quarantine for rows now fixed
    clean = result.valid.copy()                       # copy so we don't mutate the original DataFrame

    # Type-cast now that bad rows are gone — safe to convert because values are validated
    clean["quantity"] = pd.to_numeric(clean["quantity"])
    clean["unit_price"] = pd.to_numeric(clean["unit_price"])

    # Normalize date to a plain string "YYYY-MM-DD" — strips any time component from the source
    clean["order_date"] = pd.to_datetime(clean["order_date"]).dt.date.astype(str)

    # Lowercase status so "Shipped" and "shipped" don't create separate groups in analytics
    clean["status"] = clean["status"].str.lower()

    # Dedup by order_date so re-running a date overwrites only that date's rows
    _write(clean, silver_dir / "silver.db", "orders", dedup_col="order_date", dedup_values=order_dates)
    logger.info(
        "silver orders processed",
        stage="silver", rows_valid=len(clean), rows_quarantined=len(result.quarantine), run_id=run_id,
    )
    return clean


def process_customers(raw: pd.DataFrame, silver_dir: Path, quarantine_dir: Path, run_id: str) -> pd.DataFrame:
    schema = load_schema(SCHEMA_PATH, "customers")
    validate_columns(raw, schema, logger)
    result = validate_rows(raw, "customers")          # checks for missing/malformed emails
    # No dedup_col — customers is a full snapshot every run, so quarantine_customers is
    # fully replaced too: a customer quarantined last run but fixed since simply won't
    # reappear in result.quarantine, and the empty-safe replace clears their stale row
    _write_quarantine(result.quarantine, quarantine_dir, "customers", run_id)
    clean = result.valid.copy()

    # No additional type-casting needed — all customer fields are strings or dates already
    # Customers are a full snapshot (no date partition) — full replace is correct here
    _write(clean, silver_dir / "silver.db", "customers")
    logger.info(
        "silver customers processed",
        stage="silver", rows_valid=len(clean), rows_quarantined=len(result.quarantine), run_id=run_id,
    )
    return clean


def process_products(raw: pd.DataFrame, silver_dir: Path, quarantine_dir: Path, run_id: str) -> pd.DataFrame:
    schema = load_schema(SCHEMA_PATH, "products")
    validate_columns(raw, schema, logger)
    result = validate_rows(raw, "products")

    # Partition values from the FULL pre-split batch — see process_orders for why
    product_ids = raw["product_id"].unique().tolist()

    _write_quarantine(
        result.quarantine, quarantine_dir, "products", run_id, dedup_col="product_id", dedup_values=product_ids,
    )
    clean = result.valid.copy()

    # unit_cost comes from SQLite as a float already, but cast explicitly for safety
    clean["unit_cost"] = pd.to_numeric(clean["unit_cost"])

    # Dedup by product_id so an incremental batch only overwrites the changed products,
    # leaving the rest of the accumulated catalog from prior runs untouched
    _write(clean, silver_dir / "silver.db", "products", dedup_col="product_id", dedup_values=product_ids)
    logger.info(
        "silver products processed",
        stage="silver", rows_valid=len(clean), rows_quarantined=len(result.quarantine), run_id=run_id,
    )
    return clean
