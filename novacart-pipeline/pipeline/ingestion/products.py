"""Read products from the SQLite source database, incrementally."""
import sqlite3
import pandas as pd
from pathlib import Path


def read_products(landing_dir: Path, since: str | None = None) -> pd.DataFrame:
    """
    Load products from products.db.
    If `since` is provided (ISO timestamp string), only rows where updated_at > since
    are returned — enabling incremental loads.
    """
    db_path = landing_dir / "products.db"
    if not db_path.exists():
        raise FileNotFoundError(f"Products DB not found: {db_path}")
    conn = sqlite3.connect(db_path)
    if since:
        query = "SELECT * FROM products WHERE updated_at > ?"
        df = pd.read_sql_query(query, conn, params=(since,))
    else:
        df = pd.read_sql_query("SELECT * FROM products", conn)
    conn.close()
    df["_source_file"] = db_path.name
    df["_ingested_at"] = pd.Timestamp.utcnow().isoformat()
    return df
