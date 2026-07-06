"""Silver layer: validate, clean, type-cast, and quarantine bad rows."""
import pandas as pd
import sqlite3
from pathlib import Path
from pipeline.utils.schema import validate_columns, validate_rows, load_schema
from pipeline.utils.logger import get_logger

logger = get_logger("silver")

# Resolve schemas.yaml relative to this file so the path works from any working directory
SCHEMA_PATH = Path(__file__).parent.parent / "config" / "schemas.yaml"


def _write(df: pd.DataFrame, db_path: Path, table: str) -> None:
    # Replace the table each run — Silver is the cleaned view of today's data, not a history
    with sqlite3.connect(db_path) as conn:
        df.to_sql(table, conn, if_exists="replace", index=False)


def _write_quarantine(df: pd.DataFrame, quarantine_dir: Path, source: str, run_id: str) -> None:
    # Nothing to quarantine — exit early to avoid creating an empty table
    if df.empty:
        return
    db_path = quarantine_dir / "quarantine.db"
    with sqlite3.connect(db_path) as conn:
        # append (not replace) so quarantine accumulates across all runs and all sources
        # _run_id already lives in df as a column (inherited from bronze) — this just
        # logs it too, so the log line itself is traceable without a DB lookup
        df.to_sql(f"quarantine_{source}", conn, if_exists="append", index=False)
    logger.warning("rows quarantined", stage="silver", source=source, rows_quarantined=len(df), run_id=run_id)


def process_orders(raw: pd.DataFrame, silver_dir: Path, quarantine_dir: Path, run_id: str) -> pd.DataFrame:
    schema = load_schema(SCHEMA_PATH, "orders")      # fetch expected columns from schemas.yaml
    validate_columns(raw, schema, logger)             # raises if required column is missing; warns on extras
    result = validate_rows(raw, "orders")             # splits rows into valid / quarantine based on business rules
    _write_quarantine(result.quarantine, quarantine_dir, "orders", run_id)  # persist bad rows with rejection reason
    clean = result.valid.copy()                       # copy so we don't mutate the original DataFrame

    # Type-cast now that bad rows are gone — safe to convert because values are validated
    clean["quantity"] = pd.to_numeric(clean["quantity"])
    clean["unit_price"] = pd.to_numeric(clean["unit_price"])

    # Normalize date to a plain string "YYYY-MM-DD" — strips any time component from the source
    clean["order_date"] = pd.to_datetime(clean["order_date"]).dt.date.astype(str)

    # Lowercase status so "Shipped" and "shipped" don't create separate groups in analytics
    clean["status"] = clean["status"].str.lower()

    _write(clean, silver_dir / "silver.db", "orders")
    logger.info(
        "silver orders processed",
        stage="silver", rows_valid=len(clean), rows_quarantined=len(result.quarantine), run_id=run_id,
    )
    return clean


def process_customers(raw: pd.DataFrame, silver_dir: Path, quarantine_dir: Path, run_id: str) -> pd.DataFrame:
    schema = load_schema(SCHEMA_PATH, "customers")
    validate_columns(raw, schema, logger)
    result = validate_rows(raw, "customers")          # checks for missing/malformed emails
    _write_quarantine(result.quarantine, quarantine_dir, "customers", run_id)
    clean = result.valid.copy()

    # No additional type-casting needed — all customer fields are strings or dates already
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
    _write_quarantine(result.quarantine, quarantine_dir, "products", run_id)
    clean = result.valid.copy()

    # unit_cost comes from SQLite as a float already, but cast explicitly for safety
    clean["unit_cost"] = pd.to_numeric(clean["unit_cost"])

    _write(clean, silver_dir / "silver.db", "products")
    logger.info(
        "silver products processed",
        stage="silver", rows_valid=len(clean), rows_quarantined=len(result.quarantine), run_id=run_id,
    )
    return clean
