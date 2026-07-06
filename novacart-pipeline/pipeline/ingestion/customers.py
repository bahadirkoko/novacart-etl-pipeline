"""Read the CRM customers JSON export from the landing zone."""
import json
import pandas as pd
from pathlib import Path
from datetime import datetime, timezone


def read_customers(landing_dir: Path) -> pd.DataFrame:
    """
    Load customers.json, flatten the nested address object, and return a raw DataFrame.
    """
    # Customers are a full snapshot export (not date-partitioned like orders)
    path = landing_dir / "customers" / "customers.json"

    if not path.exists():
        raise FileNotFoundError(f"Customers file not found: {path}")

    with open(path) as f:
        records = json.load(f)

    # Guard against malformed JSON — we expect an array of customer objects.
    # A single object or unexpected type would cause json_normalize to error cryptically
    if not isinstance(records, list):
        raise ValueError(f"Expected a list of customer records, got {type(records).__name__}: {path}")

    # json_normalize flattens nested objects using sep as the separator:
    # {"address": {"city": "NY", "country": "US"}} → address_city="NY", address_country="US"
    # This makes every field a flat column — required for loading into a relational table
    df = pd.json_normalize(records, sep="_")

    # Provenance metadata — same pattern as orders for consistency across all sources
    df["_source_file"] = path.name
    df["_ingested_at"] = datetime.now(timezone.utc).isoformat()

    return df