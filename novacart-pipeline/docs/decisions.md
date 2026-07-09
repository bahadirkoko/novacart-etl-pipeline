# Architecture Decision Records — NovaCart ETL Pipeline

Every decision below was made deliberately. This document records what was decided,
what the alternatives were, why this choice was made, and what the tradeoff is.

---

## 1. Medallion Architecture (Bronze → Silver → Gold)

**Decision:** Structure the pipeline as three discrete layers — Bronze (raw), Silver (validated), Gold (star schema).

**Alternatives considered:**
- Single-layer pipeline that reads, validates, and loads in one pass
- Two-layer pipeline (raw + warehouse) without a separate validation layer

**Justification:**
Each layer has a single responsibility. Bronze faithfully stores what arrived. Silver decides what is valid. Gold models for analytics. If Silver validation logic changes, you can reprocess from Bronze without re-ingesting from source. If Gold schema changes, you reprocess from Silver without re-validating.

**Tradeoff:** More storage — data exists in three places simultaneously. Accepted because storage is cheap and reprocessability is invaluable.

---

## 2. All Storage in SQLite

**Decision:** Use SQLite `.db` files for every layer — Bronze, Silver, Gold, Quarantine, and pipeline metadata.

**Alternatives considered:**
- PostgreSQL for Gold, flat files for Bronze/Silver
- DuckDB for analytical queries
- Parquet files for Bronze/Silver, SQLite for Gold only

**Justification:**
Keeps the project fully self-contained and portable — no database server required. Every layer is inspectable with a single `sqlite3` command. Right tool for a portfolio project where operational simplicity matters more than scale.

**Tradeoff:** SQLite does not support concurrent writes across processes. Acceptable here because the pipeline runs as a single process.

---

## 3. `dtype=str` in CSV Ingestion

**Decision:** Read every CSV column as a string — no type inference at ingestion time.

**Alternatives considered:**
- Let pandas infer dtypes automatically
- Specify explicit dtypes per column at ingestion

**Justification:**
Pandas silently coerces bad values — a `quantity=0` becomes an integer before Silver can catch it as invalid. A malformed date becomes NaT. Reading everything as string keeps Bronze faithful to the raw source and lets Silver make all type decisions deliberately, after validation.

**Tradeoff:** Silver must explicitly cast every column it needs typed. Small cost for a significant gain in data integrity.

---

## 4. Stdlib `datetime` over `pd.Timestamp`

**Decision:** Use `datetime.now(timezone.utc).isoformat()` from Python stdlib everywhere, not `pd.Timestamp.now("UTC")`.

**Alternatives considered:**
- `pd.Timestamp` throughout since pandas is already a dependency
- Mixed usage depending on context

**Justification:**
Timestamps leave DataFrames immediately — they go into logs, SQLite columns, and metadata tables as plain strings. No reason to use a pandas type for something that isn't staying in pandas. Stdlib is consistent across every module regardless of whether pandas is imported.

**Tradeoff:** None meaningful. Stdlib is more explicit and has no external dependency.

---

## 5. `_run_id` Stamped in Bronze, Not Ingestion

**Decision:** Ingestion functions return a plain DataFrame. Bronze stamps `_run_id` before persisting.

**Alternatives considered:**
- Pass `run_id` into ingestion functions and stamp there
- Stamp `_run_id` in Silver

**Justification:**
Ingestion has one job — read the source and return data. Adding `run_id` stamping gives it a side effect tied to pipeline orchestration concerns. Bronze owns pipeline identity. `_run_id` then flows from Bronze through Silver into quarantine automatically as a column, with no extra work required downstream.

**Tradeoff:** Bronze functions must accept `run_id` as a parameter, which means the orchestrator (`run.py`) must have it ready before calling Bronze. This is always true — `start_run()` is called before any stage.

---

## 6. Underscore Prefix for Pipeline Metadata Columns

**Decision:** All pipeline-owned columns use an underscore prefix — `_source_file`, `_ingested_at`, `_run_id`.

**Alternatives considered:**
- No convention — metadata columns mixed with business columns
- Suffix convention — `source_file_meta`, `ingested_at_meta`

**Justification:**
Makes pipeline metadata immediately distinguishable from business data at a glance — in any query, DataFrame inspection, or schema printout. Anyone reading the data instantly knows which columns came from the source and which were added by the pipeline.

**Tradeoff:** Slightly unusual column names that need explaining once. Worth it for the clarity.

---

## 7. SCD Type 2 for Customers, SCD Type 1 for Products

**Decision:** `dim_customer` uses SCD2 (full version history). `dim_product` uses SCD1 (overwrite in place).

**Alternatives considered:**
- SCD2 for both customers and products
- SCD1 for both (simplest implementation)
- SCD3 (store previous value in a separate column) for either

**Justification:**
Customer attributes like `tier`, `address_city`, and `email` have genuine analytical value over time — knowing what tier a customer was at when they placed an order matters for cohort analysis. Product `unit_cost` changing is a known limitation of SCD1; accepted as a scope tradeoff. Full historical pricing would require SCD2 on products too, which is the production-correct choice but out of scope here.

**Tradeoff:** SCD1 on products means historical revenue calculations are inaccurate if prices change. Documented limitation.

---

## 8. Watermark-Based Incremental Loading for Products

**Decision:** Products are loaded incrementally using a watermark stored in `pipeline_watermarks` table, not re-read in full every run.

**Alternatives considered:**
- Full reload of products every run (simpler, no watermark needed)
- Date-partition products like orders (not possible — no date column on orders themselves)
- Derive watermark from `pipeline_runs.finished_at`

**Justification:**
Products live in SQLite with an `updated_at` column — natural fit for watermark-based incremental load. Only pulling changed rows avoids full table scans on every run. Watermark stored separately from `pipeline_runs` because what matters is the latest *data* timestamp processed, not the wall-clock time the pipeline happened to finish.

**Tradeoff:** First run is always a full load. Watermark must be saved correctly after every successful run or the next run re-processes already-seen rows.

---

## 9. Idempotency via DELETE-then-INSERT

**Decision:** Every layer deletes existing rows for the current partition before inserting, rather than using upsert or ignore.

**Alternatives considered:**
- `INSERT OR IGNORE` everywhere (Gold already uses this for `dim_date`)
- `INSERT OR REPLACE` (destructive — loses surrogate keys)
- Upsert (`ON CONFLICT DO UPDATE`) for all tables

**Justification:**
Re-running the same date must produce identical results — not duplicate rows, not stale rows from a previous failed run. DELETE-then-INSERT is the simplest pattern that guarantees this. Makes backfilling and failure recovery safe by design.

**Tradeoff:** A DELETE + INSERT is two operations instead of one. Not a concern at this scale.

---

## 10. Quarantine Uses `append` with DELETE by `run_id`

**Decision:** Quarantine tables accumulate history across all runs but DELETE existing rows for the current `run_id` before appending.

**Alternatives considered:**
- Pure append forever (simple but produces duplicates on re-run)
- Replace on every run (loses quarantine history from other dates)
- Separate quarantine file per run

**Justification:**
Quarantine is an audit trail — you never want to lose a record of what was rejected and why. But re-running the same pipeline run should overwrite, not duplicate. DELETE by `run_id` before append achieves both: history is preserved across runs, re-runs are clean.

**Tradeoff:** Requires `_run_id` to be present on every quarantined row, which it always is since it flows from Bronze.

---

## 11. `get_connection` Context Manager in `db.py`

**Decision:** All SQLite connections go through a single `get_connection()` context manager that handles commit, rollback, WAL mode, and `row_factory`.

**Alternatives considered:**
- Each module manages its own connection lifecycle
- A connection pool (unnecessary at this scale)

**Justification:**
Three guarantees in one place — commit on success, rollback on exception, always close. Every layer uses it so no module manages its own transaction lifecycle. WAL mode and `row_factory=sqlite3.Row` are set consistently everywhere without repetition.

**Tradeoff:** All modules depend on `db.py` for connections. Acceptable — `db.py` is a stable utility with no business logic.

---

## 12. FAR_FUTURE Sentinel Date for SCD2

**Decision:** Use `9999-12-31` as `valid_to` for currently active SCD2 customer records instead of NULL.

**Alternatives considered:**
- NULL for open-ended records (common alternative)
- A configurable constant

**Justification:**
Makes date range queries simpler and more consistent — `WHERE order_date BETWEEN valid_from AND valid_to` works without NULL handling or COALESCE. Standard industry convention in data warehousing.

**Tradeoff:** Slightly artificial — `9999-12-31` is not a real date. Any query that checks `valid_to` must be aware of the sentinel convention.

---

## 13. Composite Primary Key on `fact_orders`

**Decision:** `fact_orders` uses `(order_id, order_date)` as a composite primary key.

**Alternatives considered:**
- `order_id` alone as primary key
- Surrogate key on fact table
- No primary key (rely on application logic only)

**Justification:**
Enforces idempotency at the database level — even if application logic fails, the DB will not accept duplicate fact rows for the same order on the same date. The composite key reflects the natural partition of the data (one orders file per date).

**Tradeoff:** Slightly more complex primary key. No meaningful downside at this scale.

---

## 14. Surrogate Key on `dim_customer`

**Decision:** `dim_customer` uses an auto-increment integer surrogate key, not `customer_id` as primary key.

**Alternatives considered:**
- `customer_id` as primary key (simpler, no surrogate needed)
- UUID surrogate key

**Justification:**
SCD2 requires multiple rows per customer — a natural key can only appear once as a primary key. The surrogate key gives each version its own unique identity. It is also pipeline-owned and stable regardless of source system changes, and integer keys join faster than string natural keys at scale.

**Tradeoff:** `fact_orders` must look up the surrogate key at load time rather than using `customer_id` directly. A small complexity cost for a fundamental correctness gain.

---

## 15. `warehouse.py` Deleted

**Decision:** Remove `warehouse.py` entirely and consolidate its only function into `db.py`.

**Alternatives considered:**
- Keep `warehouse.py` for future warehouse helpers
- Move DDL into `warehouse.py` from `gold.py`

**Justification:**
`warehouse.py` contained a single function — `get_last_products_watermark` — that duplicated `get_watermark()` already in `db.py`. Watermark tracking is pipeline state management, not a warehouse concern. A module with one function that duplicates another module is a maintenance liability.

**Tradeoff:** None. Fewer files, clearer responsibilities.

---

## 16. Structured JSON Logger with Plain Kwargs

**Decision:** Use a custom `PipelineLogger` subclass that accepts plain keyword arguments and folds them into `extra` automatically.

**Alternatives considered:**
- Stdlib logger with `extra={}` dict at every call site
- Third-party structured logging library (structlog, loguru)
- Plain text logging

**Justification:**
JSON logs are queryable — filter by `stage`, `run_id`, or `rows_quarantined` programmatically or pipe into log aggregation tools (Datadog, CloudWatch, Splunk). Plain kwargs at the call site are cleaner and less error-prone than wrapping every field in `extra={}`. Building on stdlib means no additional dependency.

**Tradeoff:** A custom logger subclass adds a small amount of framework code to maintain. Justified by the call-site ergonomics across every stage of the pipeline.