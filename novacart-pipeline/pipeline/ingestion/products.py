"""Read products from the SQLite source database, incrementally."""
import sqlite3
import pandas as pd
from pathlib import Path
from datetime import datetime, timezone


def read_products(landing_dir: Path, since: str | None = None) -> pd.DataFrame:
    """
    Load products from products.db.
    If `since` is provided (ISO timestamp string), only rows where updated_at > since
    are returned — enabling incremental loads.
    """
    db_path = landing_dir / "products.db"

    if not db_path.exists():
        raise FileNotFoundError(f"Products DB not found: {db_path}")

    # Context manager ensures the connection closes cleanly even if read_sql_query raises —
    # manual conn.close() would leak the connection on any exception
    with sqlite3.connect(db_path) as conn:
        if since:
            # Incremental load: only pull rows updated after the last successful run
            # `since` comes from pipeline_runs.finished_at of the last success
            # Parameterized query prevents SQL injection from the timestamp string
            query = "SELECT * FROM products WHERE updated_at > ?"
            df = pd.read_sql_query(query, conn, params=(since,))
        else:
            # Full load: first run ever, or no previous successful run found
            df = pd.read_sql_query("SELECT * FROM products", conn)

    # SQLite has native types so pandas infers them correctly — unit_cost comes in as float,
    # supplier_id as int. This is intentional and safe, unlike CSV where dtype=str is needed
    # to prevent silent coercion of bad values before Silver validation
    df["_source_file"] = db_path.name
    df["_ingested_at"] = datetime.now(timezone.utc).isoformat()

    return df
