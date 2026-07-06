"""Read daily orders CSV from the landing zone."""
import pandas as pd
from pathlib import Path
from datetime import datetime, timezone


def read_orders(date: str, landing_dir: Path) -> pd.DataFrame:
    """
    Load the orders CSV for a given date string (YYYY-MM-DD).
    Returns a raw DataFrame with no transformations applied.
    """
    # Build the expected file path: landing/orders/orders_2025-11-07.csv
    path = landing_dir / "orders" / f"orders_{date}.csv"

    # Fail loudly if the file doesn't exist — better than returning an empty DataFrame silently
    if not path.exists():
        raise FileNotFoundError(f"Orders file not found: {path}")

    # Read every column as a string — we don't cast types here, that's Silver's job
    # This keeps Bronze faithful to the raw source: no silent coercion of bad values
    df = pd.read_csv(path, dtype=str)

    # Tag each row with where it came from — critical for debugging quarantined rows later
    df["_source_file"] = path.name

    # Tag each row with when it was ingested — lets you audit how fresh the data is
    df["_ingested_at"] = datetime.now(timezone.utc).isoformat()

    return df