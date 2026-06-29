"""Read the CRM customers JSON export from the landing zone."""
import json
import pandas as pd
from pathlib import Path


def read_customers(landing_dir: Path) -> pd.DataFrame:
    """
    Load customers.json, flatten the nested address object, and return a raw DataFrame.
    """
    path = landing_dir / "customers" / "customers.json"
    if not path.exists():
        raise FileNotFoundError(f"Customers file not found: {path}")
    with open(path) as f:
        records = json.load(f)
    df = pd.json_normalize(records, sep="_")
    df["_source_file"] = path.name
    df["_ingested_at"] = pd.Timestamp.utcnow().isoformat()
    return df
