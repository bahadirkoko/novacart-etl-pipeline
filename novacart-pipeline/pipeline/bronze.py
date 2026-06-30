"""Bronze layer: persist raw ingested DataFrames with metadata."""
import pandas as pd
import sqlite3
from pathlib import Path
from pipeline.utils.logger import get_logger

# Module-level logger — all bronze functions share this single logger instance
logger = get_logger("bronze")


def _write_to_sqlite(df: pd.DataFrame, db_path: Path, table: str) -> None:
    # if_exists="replace" drops and recreates the table on every run
    # Bronze is a faithful snapshot of what arrived today — not a running history
    with sqlite3.connect(db_path) as conn:
        df.to_sql(table, conn, if_exists="replace", index=False)


def land_orders(df: pd.DataFrame, bronze_dir: Path) -> None:
    db_path = bronze_dir / "bronze.db"  # all three raw tables share one Bronze DB file
    _write_to_sqlite(df, db_path, "raw_orders")
    logger.info(f"Bronze orders landed: {len(df)} rows", extra={"stage": "bronze"})


def land_customers(df: pd.DataFrame, bronze_dir: Path) -> None:
    db_path = bronze_dir / "bronze.db"
    _write_to_sqlite(df, db_path, "raw_customers")
    logger.info(f"Bronze customers landed: {len(df)} rows", extra={"stage": "bronze"})


def land_products(df: pd.DataFrame, bronze_dir: Path) -> None:
    db_path = bronze_dir / "bronze.db"
    _write_to_sqlite(df, db_path, "raw_products")
    logger.info(f"Bronze products landed: {len(df)} rows", extra={"stage": "bronze"})
