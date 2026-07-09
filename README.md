# NovaCart ETL Pipeline

A reliable, re-runnable, observable ETL pipeline that ingests NovaCart's daily order CSVs, a
customer JSON export, and a products SQLite database, and turns them into a validated,
idempotent Bronze → Silver → Gold star-schema warehouse ready for analytics.

## Architecture overview

![Pipeline architecture](novacart-pipeline/docs/Novacart_ETL_pipeline_diagram.jpeg)

**Bronze** lands each source's data essentially as ingested, stamped with `_source_file`,
`_ingested_at`, and `_run_id` for full lineage (`pipeline/bronze.py`). Writes are
partition-aware rather than a blanket overwrite: orders are deleted and re-inserted by
`order_date`, products by `product_id`, and customers — a full snapshot with no natural
partition key — are replaced wholesale on every run. Duplicate rows are logged but never
dropped here; Bronze observes and reports, Silver decides what to do with them.

**Silver** validates every batch against `config/schemas.yaml`: a missing required column
raises immediately, while an unrecognized new column only logs a warning (additive schema
drift). Row-level rules — invalid quantities, negative prices, unknown statuses, malformed
emails, non-positive product costs — split each batch into valid and quarantined rows, and the
valid rows are type-cast and normalized before landing in `silver.db`.

**Gold** loads the validated Silver data into a star schema: `dim_date`, `dim_customer` (SCD
Type 2), `dim_product` (SCD Type 1), and `fact_orders` (`pipeline/gold.py`). Fact rows are
inserted idempotently via a composite `(order_id, order_date)` primary key plus
`INSERT OR IGNORE`, and each order links to whichever `dim_customer` version was active on the
order's own date — not whichever version happens to be current today — so backfills attribute
history correctly.

**Quarantine** isolates rows that fail Silver's validation with a `_rejection_reason` explaining
exactly why, rather than silently dropping them. It follows the same idempotent write contract
as the rest of Silver: re-running the same input doesn't pile up duplicate rejection records,
and a row that gets fixed upstream is cleared out instead of lingering forever.

## Star schema

![Star schema](/novacart-pipeline/docs/ETL_Novacart_Starschema.jpeg)

The warehouse models orders as a single fact table, `fact_orders`, surrounded by three
dimensions — `dim_date`, `dim_customer`, and `dim_product`. `fact_orders` carries a composite
`(order_id, order_date)` primary key, a denormalized `total_amount` (quantity × unit_price,
pre-calculated for query speed), and foreign keys into all three dimensions, including
`customer_key`, which resolves to the exact `dim_customer` surrogate-key version that was active
at the time the order was placed rather than the customer's current version.

## SCD Type 2

![SCD Type 2 customer versioning](/novacart-pipeline/docs/ETLNovacart_SCD2.jpeg)

Customers use SCD Type 2 because attributes like `tier`, `address_city`, `address_country`, and
`email` carry real analytical value over time — knowing which loyalty tier a customer held when
a given order was placed matters for cohort analysis, and that's only possible if history is
preserved instead of overwritten (`docs/decisions.md`). `load_dim_customer_scd2` expires the old
version (`valid_to`, `is_current=0`) and inserts a new one only when one of those four tracked
fields actually changes — a cosmetic edit like a name-typo fix does not create a new version.
Products use SCD Type 1 instead: `load_dim_product_scd1` overwrites `unit_cost`, `category`, and
the rest in place via `ON CONFLICT DO UPDATE`, keeping no price history. This is a documented
scope limitation — historical revenue calculations are not accurate if a product's price
changes, since only the latest cost is retained.

## Data quality

The landing data includes a handful of deliberately bad or edge-case rows that exercise the
validation and idempotency logic end to end.

**ORD-004** (`orders_2025-11-07.csv`) has `quantity=0`. Silver's row-level rule flags any
non-positive quantity, so it's quarantined into `quarantine_orders` with reason
`invalid_quantity` and never reaches Silver's clean `orders` table or Gold.

**CUST-005**, Eve Davis (`customers.json`), has the email `eve-at-example.com` — missing the
`@` entirely. Silver's email regex rejects it, and the row is quarantined into
`quarantine_customers` with reason `malformed_email`.

**ORD-001 duplicate** appears twice, identically, in `orders_2025-11-07.csv`. Bronze's
`_log_duplicates` detects and logs the duplicate but lands both copies as-is (Bronze never
drops rows). Both valid-looking copies pass Silver's row-level checks and reach `silver.db`
unchanged, since Silver only partitions by date — it doesn't deduplicate individual rows. The
duplicate is actually resolved in Gold: `load_fact_orders`'s existing-row filter doesn't catch
it (both copies are new within the same batch), but the composite `(order_id, order_date)`
primary key does — the second `INSERT OR IGNORE` is silently rejected, leaving exactly one
`ORD-001` row in `fact_orders`.

**ORD-007** (`orders_2025-11-08.csv`) has `status="refunded"`. This is not bad data —
`refunded` is one of the five statuses Silver's `valid_statuses` set accepts
(`pending`, `shipped`, `delivered`, `refunded`, `cancelled`), so the row passes validation
cleanly and flows through to `fact_orders` like any other valid order.

## Test Scenarios

1. Happy path — all valid rows flow Bronze → Silver → Gold
2. Duplicate handling — ORD-001 resolved by composite PK in Gold
3. Bad data quarantined — ORD-004, CUST-005 isolated with rejection reason
4. Additive schema drift — new column warns, pipeline continues
5. Subtractive schema drift — missing required column raises immediately
6. Idempotency — running same date twice produces identical output
7. Backfill — running all four dates produces correct totals


## Project structure

```
novacart-pipeline/
├── README.md                     — this file
├── CLAUDE.md                     — architecture notes for AI coding assistants working in this repo
├── requirements.txt              — pinned dependencies: pandas, PyYAML, pytest
├── run.py                        — pipeline entry point: python run.py --date YYYY-MM-DD
├── config/
│   └── schemas.yaml              — required/optional columns per source; source of truth for validation
├── data/
│   ├── landing/                  — raw source files the pipeline reads from, never written to
│   │   ├── orders/               — daily orders CSVs, one file per date
│   │   ├── customers/customers.json — nested JSON CRM export, full snapshot each run
│   │   └── products.db           — SQLite source database for products
│   ├── bronze/bronze.db          — raw landed data plus pipeline lineage metadata (gitignored, generated)
│   ├── silver/silver.db          — validated, cleaned, type-cast data (gitignored, generated)
│   ├── gold/warehouse.db         — star schema warehouse plus pipeline_runs/pipeline_watermarks (gitignored, generated)
│   └── quarantine/quarantine.db  — rows that failed validation, with a rejection reason (gitignored, generated)
├── docs/
│   ├── decisions.md              — architecture decision records
│   ├── projectrequirements.md    — original capstone problem statement and requirements
│   ├── Novacart_ETL_pipeline_diagram.jpeg — Bronze/Silver/Gold/Quarantine flow diagram
│   ├── ETL_Novacart_Starschema.jpeg       — star schema entity-relationship diagram
│   └── ETLNovacart_SCD2.jpeg              — SCD Type 2 customer versioning example
├── logs/
│   └── pipeline.log              — structured JSON log output (gitignored, generated)
├── pipeline/
│   ├── bronze.py                 — lands raw data with run_id lineage and partition-aware writes
│   ├── silver.py                 — validates, type-casts, and quarantines bad rows
│   ├── gold.py                   — loads the star schema warehouse (SCD1/SCD2, idempotent fact inserts)
│   ├── ingestion/
│   │   ├── orders.py             — reads the daily orders CSV
│   │   ├── customers.py          — reads and flattens the customers JSON export
│   │   └── products.py           — reads products from SQLite, full or incremental
│   └── utils/
│       ├── db.py                 — shared SQLite connection, run metadata, and watermark helpers
│       ├── logger.py             — structured JSON logging (PipelineLogger)
│       └── schema.py             — column- and row-level validation against schemas.yaml
└── tests/
    ├── test_ingestion.py         — ingestion module tests
    ├── test_bronze.py            — Bronze write, partitioning, and lineage tests
    ├── test_silver.py            — validation, quarantine, and quarantine-idempotency tests
    ├── test_gold.py              — SCD2, idempotency, and backfill tests
    └── test_db.py                — connection, metadata, and watermark helper tests
```

## Quickstart

```bash
git clone https://github.com/bahadirkoko/novacart-etl-pipeline.git
cd novacart-etl-pipeline/novacart-pipeline

python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# Run a single date
python run.py --date 2025-11-07

# Unix run all four available dates in order for
for d in 2025-11-07 2025-11-08 2025-11-09 2025-11-10; do
    python run.py --date "$d"
done

# Windows (PowerShell) run all four available dates in order for

foreach ($d in "2025-11-07","2025-11-08","2025-11-09","2025-11-10") { python run.py --date $d }

# Run the test suite
python -m pytest tests/ -v
```

## Tech stack

- **Python** — the pipeline's implementation language; no framework, just the standard library
  plus a small set of focused dependencies.
- **pandas** — DataFrame-based reading, validation, and transformation across all three
  ingestion sources and all three pipeline layers.
- **SQLite** — every layer (Bronze, Silver, Gold, quarantine, and pipeline run/watermark
  metadata) is stored as a `.db` file, keeping the whole pipeline self-contained and
  inspectable with a single `sqlite3` command.
- **pytest** — the test suite covering ingestion, validation, quarantine idempotency, SCD2,
  and backfill scenarios.
- **PyYAML** — loads `config/schemas.yaml` at runtime, so the required/optional column contract
  per source lives in one external, human-editable file.

## Further reading

See [`docs/decisions.md`](docs/decisions.md) for the full set of architectural and technical
decisions made in this codebase, including the alternatives considered and the tradeoffs
accepted for each.
