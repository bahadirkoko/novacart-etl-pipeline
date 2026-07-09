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


def _write_to_sqlite(df: pd.DataFrame, db_path: Path, table: str, dedup_col: str | None = None) -> None:
    """
    Persist df into `table`, accumulating history instead of wiping it on every run.

    dedup_col=None: full replace — for a source that has no natural partition key
    (customers is a full snapshot re-read every run; there's no "date" to preserve
    history by, so this table always reflects the latest known full customer list).

    dedup_col="some_col": delete only the rows matching this batch's values in that
    column, then append. Re-running the same partition (e.g. the same order_date,
    or the same product_id on an incremental products load) overwrites just that
    partition, leaving every other partition's previously-landed history untouched.
    """
    with sqlite3.connect(db_path) as conn:
        if dedup_col is None:
            df.to_sql(table, conn, if_exists="replace", index=False)
            return

        if not df.empty:
            values = df[dedup_col].unique().tolist()
            placeholders = ",".join("?" for _ in values)
            try:
                conn.execute(f"DELETE FROM {table} WHERE {dedup_col} IN ({placeholders})", values)
            except sqlite3.OperationalError:
                pass  # table doesn't exist yet (first run ever) — nothing to delete
        df.to_sql(table, conn, if_exists="append", index=False)


def land_orders(df: pd.DataFrame, bronze_dir: Path, run_id: str) -> pd.DataFrame:
    db_path = bronze_dir / _BRONZE_DB
    df = _stamp_run_id(df, run_id)
    _log_duplicates(df, source="orders")
    # Orders are naturally partitioned by order_date (one CSV per day) — re-running a date
    # overwrites only that date's rows, so other dates already landed stay intact
    _write_to_sqlite(df, db_path, "raw_orders", dedup_col="order_date")
    logger.info("bronze orders landed", stage="bronze", rows_written=len(df), run_id=run_id)
    # Return the stamped df (not the caller's original) so Silver inherits _run_id —
    # bronze owns identity, but that identity only matters if it flows downstream
    return df


def land_customers(df: pd.DataFrame, bronze_dir: Path, run_id: str) -> pd.DataFrame:
    db_path = bronze_dir / _BRONZE_DB
    df = _stamp_run_id(df, run_id)
    _log_duplicates(df, source="customers")
    # Customers are a full snapshot, not date-partitioned — this table always reflects
    # the latest full customer list, so a full replace is the correct behavior here
    _write_to_sqlite(df, db_path, "raw_customers")
    logger.info("bronze customers landed", stage="bronze", rows_written=len(df), run_id=run_id)
    return df


def land_products(df: pd.DataFrame, bronze_dir: Path, run_id: str) -> pd.DataFrame:
    db_path = bronze_dir / _BRONZE_DB
    df = _stamp_run_id(df, run_id)
    _log_duplicates(df, source="products")
    # Products load incrementally (only rows changed since the watermark) — a plain
    # replace would wipe the accumulated catalog down to just this run's delta.
    # Dedup by product_id so only the changed products' prior rows are overwritten.
    _write_to_sqlite(df, db_path, "raw_products", dedup_col="product_id")
    logger.info("bronze products landed", stage="bronze", rows_written=len(df), run_id=run_id)
    return df