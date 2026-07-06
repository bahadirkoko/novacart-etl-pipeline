"""
Entry point: python run.py --date 2025-11-07
Runs the full Bronze → Silver → Gold pipeline for a given date.
"""
import argparse
from pathlib import Path

# Each import is a discrete pipeline stage — keeping them explicit makes the
# dependency order obvious at a glance
from pipeline.ingestion.orders import read_orders
from pipeline.ingestion.customers import read_customers
from pipeline.ingestion.products import read_products
from pipeline.bronze import land_orders, land_customers, land_products
from pipeline.silver import process_orders, process_customers, process_products
from pipeline.gold import init_warehouse, load_dim_date, load_dim_product_scd1, load_dim_customer_scd2, load_fact_orders
from pipeline.utils.db import init_metadata_table, start_run, finish_run, get_watermark
from pipeline.utils.logger import get_logger

# All paths are anchored to this file's location so the pipeline runs correctly
# from any working directory — not just when invoked from the project root
ROOT = Path(__file__).parent
DATA = ROOT / "data"
LANDING = DATA / "landing"      # raw source files — never written to by the pipeline
BRONZE = DATA / "bronze"        # raw copy + ingestion metadata
SILVER = DATA / "silver"        # validated, cleaned, typed
GOLD = DATA / "gold"            # star schema warehouse
QUARANTINE = DATA / "quarantine"  # rows that failed validation
LOGS = ROOT / "logs"
GOLD_DB = GOLD / "warehouse.db"
META_DB = GOLD_DB  # pipeline_runs metadata table lives inside the warehouse DB


def main(run_date: str) -> None:
    # Pass LOGS so the pipeline logger writes a persistent log file in addition to stdout
    logger = get_logger("pipeline", LOGS)

    # Ensure pipeline_runs table exists before we try to insert into it
    init_metadata_table(META_DB)

    # Insert a "running" record immediately — if the process crashes, the status stays
    # "running" rather than "success", which makes partial failures detectable
    run_id = start_run(META_DB, run_date)

    # Accumulate row counts throughout the run so we can store them all at the end
    counts: dict = {}

    try:
        logger.info("pipeline started", stage="pipeline", run_id=run_id, run_date=run_date)

        # --- Ingestion: read raw data from each source ---
        raw_orders = read_orders(run_date, LANDING)
        raw_customers = read_customers(LANDING)   # customers are a full snapshot, not date-partitioned

        # Get the watermark from the last successful run to enable incremental product loading
        watermark = get_watermark(META_DB, source="products")
        raw_products = read_products(LANDING, since=watermark)  # None on first run → full load

        # Record ingestion counts before validation so we can calculate how many were quarantined
        counts["rows_ingested_orders"] = len(raw_orders)
        counts["rows_ingested_customers"] = len(raw_customers)
        counts["rows_ingested_products"] = len(raw_products)

        # --- Bronze: land raw data as-is, stamped with this run's id ---
        # Bronze returns the _run_id-stamped DataFrame (not the original) so that lineage
        # flows into Silver and quarantine too — bronze owns identity, Silver inherits it
        bronze_orders = land_orders(raw_orders, BRONZE, run_id)
        bronze_customers = land_customers(raw_customers, BRONZE, run_id)
        bronze_products = land_products(raw_products, BRONZE, run_id)

        # --- Silver: validate, clean, and route bad rows to quarantine ---
        silver_orders = process_orders(bronze_orders, SILVER, QUARANTINE, run_id)
        silver_customers = process_customers(bronze_customers, SILVER, QUARANTINE, run_id)
        silver_products = process_products(bronze_products, SILVER, QUARANTINE, run_id)

        counts["rows_silver_orders"] = len(silver_orders)
        counts["rows_silver_customers"] = len(silver_customers)
        counts["rows_silver_products"] = len(silver_products)

        # Quarantined = ingested minus what passed validation, per source
        quarantined_orders = counts["rows_ingested_orders"] - len(silver_orders)
        quarantined_customers = counts["rows_ingested_customers"] - len(silver_customers)
        quarantined_products = counts["rows_ingested_products"] - len(silver_products)
        counts["rows_quarantined"] = quarantined_orders + quarantined_customers + quarantined_products

        # --- Gold: load into the star schema warehouse ---
        init_warehouse(GOLD_DB)  # creates tables if they don't exist yet (safe no-op on re-runs)

        # Dimensions must be loaded before facts so foreign keys resolve correctly
        load_dim_date(silver_orders["order_date"].unique().tolist(), GOLD_DB)
        load_dim_product_scd1(silver_products, GOLD_DB)          # SCD1: overwrite in place
        load_dim_customer_scd2(silver_customers, GOLD_DB, run_date)  # SCD2: new version on change

        # Facts last — needs dim_customer surrogate keys to already exist
        inserted = load_fact_orders(silver_orders, GOLD_DB)
        counts["rows_gold_fact"] = inserted

        # Mark run as successful and persist all row counts
        finish_run(META_DB, run_id, "success", **counts)
        logger.info("pipeline finished successfully", stage="pipeline", run_id=run_id, run_date=run_date)

    except Exception as e:
        # On any failure: record the error and re-raise so the process exits with a non-zero code
        # **counts captures whatever was collected before the failure — partial counts are useful
        finish_run(META_DB, run_id, "failed", error=str(e), **counts)
        logger.error("pipeline failed", stage="pipeline", run_id=run_id, run_date=run_date, error=str(e), exc_info=True)
        raise  # re-raise so the calling process (e.g. cron, Airflow) sees the failure


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="Run date YYYY-MM-DD")
    args = parser.parse_args()
    main(args.date)
