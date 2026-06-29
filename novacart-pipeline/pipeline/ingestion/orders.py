"""Read daily orders CSV from the landing zone."""
import pandas as pd
from pathlib import Path


def read_orders(date: str, landing_dir: Path) -> pd.DataFrame:
    """
    Load the orders CSV for a given date string (YYYY-MM-DD).
    Returns a raw DataFrame with no transformations applied.
    """
    path = landing_dir / "orders" / f"orders_{date}.csv"
    if not path.exists():
        raise FileNotFoundError(f"Orders file not found: {path}")
    df = pd.read_csv(path, dtype=str)
    df["_source_file"] = path.name
    df["_ingested_at"] = pd.Timestamp.utcnow().isoformat()
    return df
