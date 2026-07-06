"""Bronze layer: persist raw ingested DataFrames with metadata."""
import pandas as pd
import sqlite3
from pathlib import Path
from pipeline.utils.logger import get_logger

logger = get_logger("bronze")

# Single source of truth for the bronze DB filename —
# all three raw tables share one file, change it here and it propagates everywhere
_BRONZE_DB = "bronze.db"


def _stamp_run_id(df: pd.DataFrame, run_id: str) -> pd.DataFrame:
    """
    Attach the pipeline run identifier to every row.
    _run_id is added here, not in ingestion — ingestion reads, bronze owns identity.
    Underscore prefix marks it as pipeline metadata, not business data.
    """
    df = df.copy()  # never mutate the caller's DataFrame
    df["_run_id"] = run_id
    return df


def _log_duplicates(df: pd.DataFrame, source: str) -> None:
    """
    Warn if the raw data contained duplicate rows.
    We don't drop them here — Silver decides what to do.
    Bronze observes and reports, earliest possible detection point.
    """
    duplicate_count = df.duplicated().sum()
    if duplicate_count > 0:
        logger.warning(
            "duplicate rows detected in raw data",
            source=source,
            duplicate_count=int(duplicate_count),
            stage="bronze",
        )


def _write_to_sqlite(df: pd.DataFrame, db_path: Path, table: str) -> None:
    # if_exists="replace" drops and recreates the table on every run
    # Bronze is a faithful snapshot of what arrived today — not a running history
    with sqlite3.connect(db_path) as conn:
        df.to_sql(table, conn, if_exists="replace", index=False)


def land_orders(df: pd.DataFrame, bronze_dir: Path, run_id: str) -> pd.DataFrame:
    db_path = bronze_dir / _BRONZE_DB
    df = _stamp_run_id(df, run_id)
    _log_duplicates(df, source="orders")
    _write_to_sqlite(df, db_path, "raw_orders")
    logger.info("bronze orders landed", stage="bronze", rows_written=len(df), run_id=run_id)
    # Return the stamped df (not the caller's original) so Silver inherits _run_id —
    # bronze owns identity, but that identity only matters if it flows downstream
    return df


def land_customers(df: pd.DataFrame, bronze_dir: Path, run_id: str) -> pd.DataFrame:
    db_path = bronze_dir / _BRONZE_DB
    df = _stamp_run_id(df, run_id)
    _log_duplicates(df, source="customers")
    _write_to_sqlite(df, db_path, "raw_customers")
    logger.info("bronze customers landed", stage="bronze", rows_written=len(df), run_id=run_id)
    return df


def land_products(df: pd.DataFrame, bronze_dir: Path, run_id: str) -> pd.DataFrame:
    db_path = bronze_dir / _BRONZE_DB
    df = _stamp_run_id(df, run_id)
    _log_duplicates(df, source="products")
    _write_to_sqlite(df, db_path, "raw_products")
    logger.info("bronze products landed", stage="bronze", rows_written=len(df), run_id=run_id)
    return df