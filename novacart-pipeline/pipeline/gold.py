"""Gold layer: star schema load with SCD Type 1 (products) and SCD Type 2 (customers)."""
import pandas as pd
from pathlib import Path
from datetime import date
from pipeline.utils.db import get_connection
from pipeline.utils.logger import get_logger

logger = get_logger("gold")

# Sentinel end-date for "currently active" SCD2 records.
# Using a far-future date instead of NULL makes date-range queries simpler:
#   WHERE '2025-11-07' BETWEEN valid_from AND valid_to
FAR_FUTURE = "9999-12-31"


def init_warehouse(db_path: Path) -> None:
    # executescript manages its own transaction (implicit COMMIT before it runs) — it does NOT
    # participate in get_connection's commit/rollback. That's fine specifically here because every
    # statement is "CREATE TABLE IF NOT EXISTS": there's nothing to roll back, and re-running this
    # after a partial failure (e.g. process killed mid-script) is always safe — it just no-ops on
    # tables that already exist.
    with get_connection(db_path) as conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS dim_date (
                date_key    TEXT PRIMARY KEY,  -- "2025-11-07" — the join key used by fact_orders
                year        INTEGER,
                month       INTEGER,
                day         INTEGER,
                quarter     INTEGER,           -- derived: (month-1)//3 + 1
                day_of_week INTEGER            -- 1=Monday … 7=Sunday (ISO standard)
            );
            CREATE TABLE IF NOT EXISTS dim_customer (
                surrogate_key  INTEGER PRIMARY KEY AUTOINCREMENT,  -- synthetic key; never reused
                customer_id    TEXT NOT NULL,    -- natural key from the CRM source
                first_name     TEXT,
                last_name      TEXT,
                email          TEXT,
                address_city   TEXT,
                address_country TEXT,
                signup_date    TEXT,
                tier           TEXT,
                valid_from     TEXT NOT NULL,            -- date this version became active
                valid_to       TEXT NOT NULL DEFAULT '9999-12-31',  -- "9999-12-31" means still current
                is_current     INTEGER NOT NULL DEFAULT 1 -- 1=active, 0=expired; faster filter than date check
            );
            CREATE TABLE IF NOT EXISTS dim_product (
                product_id  TEXT PRIMARY KEY,  -- natural key; SCD1 so only one row per product
                name        TEXT,
                category    TEXT,
                unit_cost   REAL,
                supplier_id TEXT,
                updated_at  TEXT               -- watermark column used for incremental loads
            );
            CREATE TABLE IF NOT EXISTS fact_orders (
                order_id         TEXT NOT NULL,
                order_date       TEXT NOT NULL,
                customer_key     INTEGER,   -- FK to dim_customer.surrogate_key (SCD2 — points to the version active on order_date)
                product_id       TEXT,      -- FK to dim_product.product_id
                quantity         INTEGER,
                unit_price       REAL,
                total_amount     REAL,      -- denormalized: quantity * unit_price, pre-calculated for query speed
                status           TEXT,
                PRIMARY KEY (order_id, order_date)  -- composite PK enforces idempotency at the DB level
            );
        """)


def load_dim_date(dates: list[str], db_path: Path) -> None:
    rows = []
    for d in dates:
        dt = date.fromisoformat(d)           # parse "2025-11-07" into a date object
        rows.append((
            d,                               # date_key
            dt.year,
            dt.month,
            dt.day,
            (dt.month - 1) // 3 + 1,        # quarter: month 1-3 → Q1, 4-6 → Q2, etc.
            dt.isoweekday()                  # 1=Monday, 7=Sunday
        ))
    with get_connection(db_path) as conn:
        # INSERT OR IGNORE: if this date_key already exists (re-run), skip silently
        conn.executemany(
            "INSERT OR IGNORE INTO dim_date VALUES (?,?,?,?,?,?)", rows
        )
    logger.info("dim_date upserted", stage="gold", rows_upserted=len(rows))


def load_dim_product_scd1(products: pd.DataFrame, db_path: Path) -> None:
    """SCD Type 1: overwrite in place — no history kept, latest value wins."""
    with get_connection(db_path) as conn:
        for _, row in products.iterrows():
            # ON CONFLICT ... DO UPDATE = "upsert": insert if new, update all fields if exists
            # This is SCD1: old values are simply overwritten, no versioning
            conn.execute("""
                INSERT INTO dim_product (product_id, name, category, unit_cost, supplier_id, updated_at)
                VALUES (?,?,?,?,?,?)
                ON CONFLICT(product_id) DO UPDATE SET
                    name=excluded.name,
                    category=excluded.category,
                    unit_cost=excluded.unit_cost,
                    supplier_id=excluded.supplier_id,
                    updated_at=excluded.updated_at
            """, (row.product_id, row["name"], row.category, row.unit_cost, row.supplier_id, row.updated_at))
    logger.info("dim_product upserted (SCD1)", stage="gold", rows_upserted=len(products))


def load_dim_customer_scd2(customers: pd.DataFrame, db_path: Path, run_date: str) -> None:
    """SCD Type 2: expire old record, insert new version when tracked attributes change."""
    # Only these fields trigger a new version — changes to other fields (e.g. first_name typo fix) do not
    tracked = ["address_city", "address_country", "tier", "email"]

    # Counters broken out by outcome — far more useful in logs/alerting than a single
    # "processed N customers" line, since "N changed" is the number worth watching
    new_count = 0
    changed_count = 0
    unchanged_count = 0

    with get_connection(db_path) as conn:
        for _, row in customers.iterrows():
            cid = row["customer_id"]

            # Look up the single currently-active row for this customer
            current = conn.execute(
                "SELECT * FROM dim_customer WHERE customer_id=? AND is_current=1", (cid,)
            ).fetchone()

            if current is None:
                # Brand-new customer — insert their first version, active from today to FAR_FUTURE
                conn.execute("""
                    INSERT INTO dim_customer
                        (customer_id, first_name, last_name, email,
                         address_city, address_country, signup_date, tier,
                         valid_from, valid_to, is_current)
                    VALUES (?,?,?,?,?,?,?,?,?,?,1)
                """, (cid, row.get("first_name"), row.get("last_name"), row.get("email"),
                      row.get("address_city"), row.get("address_country"),
                      row.get("signup_date"), row.get("tier"), run_date, FAR_FUTURE))
                new_count += 1
            else:
                # Existing customer — check if any tracked attribute has actually changed
                changed = any(current[col] != row.get(col) for col in tracked if col in row.index)
                if changed:
                    # Step 1: expire the old version by setting valid_to = today and is_current = 0
                    conn.execute(
                        "UPDATE dim_customer SET valid_to=?, is_current=0 WHERE surrogate_key=?",
                        (run_date, current["surrogate_key"]),
                    )
                    # Step 2: insert the new version as the current record
                    conn.execute("""
                        INSERT INTO dim_customer
                            (customer_id, first_name, last_name, email,
                             address_city, address_country, signup_date, tier,
                             valid_from, valid_to, is_current)
                        VALUES (?,?,?,?,?,?,?,?,?,?,1)
                    """, (cid, row.get("first_name"), row.get("last_name"), row.get("email"),
                          row.get("address_city"), row.get("address_country"),
                          row.get("signup_date"), row.get("tier"), run_date, FAR_FUTURE))
                    changed_count += 1
                else:
                    # Nothing changed — no new row, no update needed
                    unchanged_count += 1

    logger.info(
        "dim_customer processed (SCD2)",
        stage="gold", customers_new=new_count, customers_changed=changed_count, customers_unchanged=unchanged_count,
    )


def load_fact_orders(orders: pd.DataFrame, db_path: Path) -> int:
    """Idempotent insert: skip rows where (order_id, order_date) already exist."""
    with get_connection(db_path) as conn:
        # Fetch the full set of (order_id, order_date) pairs already in the fact table
        # Used to filter out rows from the current batch that were already loaded
        existing = {
            (r[0], r[1])
            for r in conn.execute("SELECT order_id, order_date FROM fact_orders").fetchall()
        }

        # Filter to only rows not yet in the DB — handles both re-runs and intra-batch duplicates
        new_rows = [
            row for _, row in orders.iterrows()
            if (row["order_id"], row["order_date"]) not in existing
        ]

        for row in new_rows:
            # Look up the surrogate key of the customer version that was ACTIVE ON THE ORDER'S DATE —
            # not whatever happens to be is_current=1 right now. is_current=1 only reflects "today",
            # so backfilling an old order after a customer has since changed (e.g. moved address)
            # would otherwise wrongly link history to a version that didn't exist yet at order time.
            # valid_to is exclusive (see load_dim_customer_scd2: old row's valid_to == new row's
            # valid_from on the change date), so the new version owns that boundary date.
            customer_key = conn.execute("""
                SELECT surrogate_key FROM dim_customer
                WHERE customer_id=? AND valid_from<=? AND ?<valid_to
            """, (row["customer_id"], row["order_date"], row["order_date"])).fetchone()

            # INSERT OR IGNORE as a safety net: if two rows in new_rows share the same PK
            # (shouldn't happen after the existing-set filter, but defends against edge cases)
            conn.execute("""
                INSERT OR IGNORE INTO fact_orders
                    (order_id, order_date, customer_key, product_id,
                     quantity, unit_price, total_amount, status)
                VALUES (?,?,?,?,?,?,?,?)
            """, (
                row["order_id"], row["order_date"],
                customer_key[0] if customer_key else None,  # NULL if customer not found in dim
                row["product_id"],
                int(row["quantity"]), float(row["unit_price"]),
                round(int(row["quantity"]) * float(row["unit_price"]), 2),  # pre-calculate revenue
                row["status"],
            ))

    logger.info(
        "fact_orders loaded",
        stage="gold", rows_inserted=len(new_rows), rows_skipped_duplicates=len(orders) - len(new_rows),
    )
    return len(new_rows)  # returned to run.py so it can be stored in pipeline_runs metadata
