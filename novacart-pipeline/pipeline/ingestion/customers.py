"""Read the CRM customers JSON export from the landing zone."""
import json
import pandas as pd
from pathlib import Path


def read_customers(landing_dir: Path) -> pd.DataFrame:
    """
    Load customers.json, flatten the nested address object, and return a raw DataFrame.
    """
    # Customers are a full snapshot export (not date-partitioned like orders)
    path = landing_dir / "customers" / "customers.json"

    if not path.exists():
        raise FileNotFoundError(f"Customers file not found: {path}")

    # Load the raw JSON array into a Python list of dicts
    with open(path) as f:
        records = json.load(f)

    # json_normalize flattens nested objects using sep as the separator:
    # {"address": {"city": "NY", "country": "US"}} → address_city="NY", address_country="US"
    # This makes every field a flat column — required for loading into a relational table
    df = pd.json_normalize(records, sep="_")

    # Provenance metadata — same pattern as orders for consistency across all sources
    df["_source_file"] = path.name
    df["_ingested_at"] = pd.Timestamp.now("UTC").isoformat()

    return df
