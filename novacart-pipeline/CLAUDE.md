# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

NovaCart ETL pipeline — a data engineering capstone project. A reliable, re-runnable, observable
Bronze → Silver → Gold pipeline in Python that ingests three source systems (daily orders CSV,
a nested customers JSON CRM export, a products SQLite DB) and produces a trustworthy star-schema
warehouse for analytics.

### Requirements this project is graded against

- Ingestion for all three sources, each in its own module.
- Layered store: Bronze (raw + metadata) → Silver (validated/cleaned) → Gold (star schema).
- Schema validation: missing required columns raise; unexpected new columns warn and continue.
- Quarantine for bad rows (negative amounts, unknown statuses, bad emails) — isolated with a
  reason, never silently dropped.
- Star schema: one fact table (`fact_orders`) + three dimensions (`dim_customer`, `dim_product`,
  `dim_date`). Customer history via **SCD Type 2**; product changes via **SCD Type 1** (overwrite).
- Incremental loading for products — only rows changed since the last successful run are re-read.
- Idempotent re-runs — running the same date twice produces identical output, no duplicates.
- Structured logging + run metadata — every stage emits row counts; every run records status,
  duration, and any error.
- Test suite proving: happy path, duplicate handling, bad data quarantined, additive schema drift,
  subtractive schema drift, idempotency, backfill.
- Must be runnable end-to-end by a stranger with a single command (`python run.py --date ...`).

Full original prompt: `docs/projectrequirements.md`.

## Commands

```bash
# Run the full pipeline for a date (from novacart-pipeline/)
.venv/bin/python run.py --date 2025-11-07

# Run the whole test suite
.venv/bin/python -m pytest tests/ -v

# Run a single test file / single test
.venv/bin/python -m pytest tests/test_gold.py -v
.venv/bin/python -m pytest tests/test_silver.py::test_zero_quantity_quarantined -v

# Inspect the layered SQLite outputs directly
sqlite3 data/bronze/bronze.db "SELECT * FROM raw_orders LIMIT 5;"
sqlite3 data/silver/silver.db "SELECT * FROM orders LIMIT 5;"
sqlite3 data/quarantine/quarantine.db "SELECT * FROM quarantine_orders;"
sqlite3 data/gold/warehouse.db "SELECT * FROM fact_orders;"
sqlite3 data/gold/warehouse.db "SELECT * FROM pipeline_runs;"
```

Always use `.venv/bin/python` / `.venv/bin/pip` explicitly — the shell environment does not share
the user's activated venv, and system Python on macOS is Homebrew-managed (externally-managed-environment).

## Architecture

### Pipeline flow (`run.py`)

`run.py::main()` orchestrates one linear flow per invocation: ingest all 3 sources → land to
Bronze → validate/clean into Silver → load Gold star schema → record run metadata. Every stage's
row counts accumulate into a single `counts` dict that gets persisted to `pipeline_runs` at the
end, on both success and failure.

**Identity/lineage flows one direction, mutating as it goes:** ingestion reads raw data with no
`_run_id`. Bronze's `land_*` functions stamp `_run_id` onto a *copy* of the frame and **return
that stamped copy** — `run.py` must feed Bronze's return value into Silver's `process_*`, not the
original ingested frame, or `_run_id` lineage never reaches Silver/quarantine. Silver's
`process_*`/`_write_quarantine` additionally take `run_id` as an explicit parameter so quarantined
rows and log lines are traceable to the exact run without a join.

### Bronze/Silver write contract: partition-aware history, not blind replace

`bronze._write_to_sqlite` and `silver._write` both take an optional `dedup_col`. This is the fix
for the pipeline's original core bug: `if_exists="replace"` was wiping out **all previously landed
dates/products** on every run, not just refreshing the current batch.

- `dedup_col=None` → full `if_exists="replace"`. Used **only for customers**, because customers is
  a full snapshot re-read every run with no natural partition key — replace is *correct* there.
- `dedup_col="order_date"` (orders) / `dedup_col="product_id"` (products) → `DELETE FROM table
  WHERE col IN (...)` for just this batch's values, then `if_exists="append"`. Re-running the same
  order_date or re-ingesting the same product overwrites only that partition; every other
  previously-landed date/product survives untouched.
- Products load **incrementally** (`ingestion/products.py` reads only rows where
  `updated_at > watermark`), so a plain replace there would have wiped the accumulated catalog down
  to just the latest delta — this was the more severe of the two variants of the same bug.

When adding a new writer, decide explicitly whether the source is snapshot-shaped (replace) or
partition-shaped (dedup_col) — don't default to replace.

### Gold: SCD2 fact linkage must use `order_date`, not "current"

`gold.load_fact_orders` resolves each order's `dim_customer.surrogate_key` by
`valid_from <= order_date < valid_to`, **not** `is_current=1`. `valid_to` is exclusive by
convention (an SCD2 expiry sets the old row's `valid_to` to the same date the new row's
`valid_from` starts, so the new version owns the boundary date). Using `is_current=1` instead
would silently mis-link backfilled orders to whatever customer version happens to be active
*today*, rather than the version that was active when the order actually happened.

`load_dim_customer_scd2` tracks four fields as change triggers: `address_city`, `address_country`,
`tier`, `email` (see `tracked` list in `gold.py`) — changes to other fields (e.g. name typo fixes)
do not create a new version.

### Idempotency, three different mechanisms per layer

- **Bronze/Silver**: DELETE-then-INSERT by partition key (see above).
- **Gold dimensions**: `INSERT OR IGNORE` (`dim_date`) or `ON CONFLICT DO UPDATE` upsert
  (`dim_product`, SCD1).
- **Gold fact**: composite `PRIMARY KEY (order_id, order_date)` plus a Python-side `existing` set
  filter (handles both re-runs and intra-batch duplicate rows within a single CSV) plus
  `INSERT OR IGNORE` as a DB-level safety net.

### Watermarking

Incremental products loading reads the last watermark via `db.get_watermark(META_DB,
source="products")` / writes it via `db.save_watermark`, backed by a dedicated
`pipeline_watermarks` table (one row per source, upserted). This stores the actual
`MAX(updated_at)` seen in the data — deliberately *not* derived from `pipeline_runs.finished_at`
(wall-clock run time), which would silently break incremental loading the moment a run's finish
time diverges from the data's own timestamps. `run.py` does not currently call `save_watermark`
after a successful products load — `get_watermark` will always return `None` until that's wired up.

### Logging: `PipelineLogger` accepts plain kwargs

`pipeline/utils/logger.py` defines `PipelineLogger(logging.Logger)`, installed only for loggers
created via `get_logger()` (the default logger class is swapped temporarily and restored right
after, so third-party loggers are unaffected). It lets every call site write:

```python
logger.info("silver orders processed", stage="silver", rows_valid=4, rows_quarantined=1, run_id=run_id)
```

instead of `extra={...}` or f-string-embedded counts. Both styles still work (`extra=` passes
through untouched), but new code should use plain kwargs — the whole point of JSON logs is that
counts are queryable fields, not text baked into `msg`.

### Validation (`utils/schema.py`)

`validate_columns` reads `config/schemas.yaml` at runtime (not import time) and excludes pipeline
metadata columns (`_source_file`, `_ingested_at`, `_run_id`) from the schema-drift warning — if you
add a new pipeline-metadata column anywhere, add it to that exclusion set too, or every run will
emit a false-positive drift warning.

`validate_rows` has one branch per source (`orders`, `customers`, `products`) inside a single
function, returning a `ValidationResult(valid, quarantine)` NamedTuple. Reasons accumulate as
semicolon-joined strings so a row failing multiple rules keeps all of them, not just the first.

### Connection handling

`pipeline/utils/db.py::get_connection` is the one context manager for all SQLite access — row
factory, WAL mode, commit-on-success/rollback-on-exception, always closes. `gold.py` used to have
its own separate `_conn()` helper with no rollback safety; it was removed in favor of
`get_connection` specifically because `load_dim_customer_scd2`'s expire-then-insert is a two-step
write that needs transactional rollback if the second step fails. `init_warehouse` is the one
exception — it uses `conn.executescript(...)`, which manages its own transaction outside
`get_connection`'s commit/rollback; that's fine only because every statement is
`CREATE TABLE IF NOT EXISTS` and re-running after a partial failure is always safe.

## Known gaps (not yet addressed)

- `save_watermark` is never called from `run.py` — products incremental loading currently always
  falls back to a full load.
