**Data Engineering Capstone**

Problem Statement

# The Problem

You've joined NovaCart, a growing online retailer. NovaCart sells thousands of products to customers in 30+ countries and processes thousands of orders every day.

The analytics team is unhappy. Reports don't match each other. Orders sometimes go missing. Customers sometimes appear twice. The pipeline that feeds their dashboards is fragile - when it breaks, nobody knows why.

After your first day of conversations, you have a clear picture of what's wrong:

- **Three source systems, three formats.** Orders arrive as daily CSV files. Customers come from a JSON-based CRM export. Products live in a SQL database. None of them talk to each other.
- **No validation.** Malformed rows either pollute the reports or silently disappear. Nobody can tell which.
- **Re-runs cause duplicates.** When the pipeline fails partway through and someone re-runs it, the same order can land in the database twice.
- **Schema changes break things silently.** Last month a new column was added upstream. The pipeline didn't crash; it silently dropped 12,000 rows. Nobody noticed for three weeks - until the monthly revenue report came in \$400K low.
- **Customer history is lost.** When a customer moves from one city to another, the old address is overwritten. Geographic trend analysis is impossible.
- **No observability.** When something fails at 3 a.m., the on-call engineer has nothing useful to debug with.

Your manager hands you a week. "Fix this properly - not with duct tape."

# What You're Expected to Build

A reliable, re-runnable, observable ETL pipeline in Python that takes raw data from the three source systems and produces clean tables the analytics team can trust.

Concretely, by the end of the week you must have:

- **Ingestion for all three sources** - a CSV file (orders), a nested JSON file (customers), and a SQL database (products) - each handled with its own module.
- **A layered data store** organized as Bronze (raw + metadata) → Silver (validated and cleaned) → Gold (business-ready analytics tables).
- **Schema validation** that catches missing required columns immediately and tolerates unexpected new columns with a warning.
- **A quarantine for bad data.** Rows that fail validation (negative amounts, unknown statuses, bad emails) are isolated with a clear reason - never silently dropped.
- **A star-schema warehouse** with one fact table (orders) and three dimension tables (customer, product, date). Customer history is preserved using SCD Type 2; product changes overwrite in place using SCD Type 1.
- **Incremental loading** for the products source - only rows that have changed since the last successful run are re-read.
- **Idempotent re-runs.** Running the pipeline twice for the same date produces identical output. No duplicates, no missing rows.
- **Structured logging and run metadata.** Every stage emits row counts. Every run records its status, duration, and any error. An engineer who's never seen your code should be able to debug it.
- **A test suite** that proves the seven required scenarios work: happy path, duplicate handling, bad data quarantined, additive schema drift, subtractive schema drift, idempotency, and backfill.

# The Final Deliverable

On Friday afternoon you'll give a 10-minute live demo showing:

- A clean pipeline run, end to end.
- A run where bad data is caught and quarantined - and the rest of the batch completes successfully.
- The same date re-run, producing identical output (idempotency in action).
- Your test suite passing in full.

And you'll submit a working repository that **any reviewer can clone, install, and run with a single command** - reproducing your results on their own machine.

**That's the lab.** Everything else you'll receive - the lab guide, the requirements doc, the execution guide - exists to help you get here.