"""Schema validation: required columns, type casting, drift detection."""
import pandas as pd
import yaml
from pathlib import Path
from typing import NamedTuple


class ValidationResult(NamedTuple):
    valid: pd.DataFrame
    quarantine: pd.DataFrame  # bad rows with _rejection_reason column


def load_schema(config_path: Path, source: str) -> dict:
    with open(config_path) as f:
        return yaml.safe_load(f)["sources"][source]


def validate_columns(df: pd.DataFrame, schema: dict, logger) -> pd.DataFrame:
    """
    Check for missing required columns (raises) and unexpected extra columns (warns).
    Returns df unchanged if columns are acceptable.
    """
    required = set(schema.get("required_columns", []))
    present = set(df.columns)
    missing = required - present
    if missing:
        raise ValueError(f"Missing required columns: {missing}")
    extra = present - required - set(schema.get("optional_columns", [])) - {"_source_file", "_ingested_at"}
    if extra:
        logger.warning(f"Unexpected columns detected (schema drift): {extra}")
    return df


def validate_rows(df: pd.DataFrame, source: str) -> ValidationResult:
    """
    Row-level validation. Bad rows are quarantined with a reason; good rows are returned.
    """
    reasons = pd.Series([""] * len(df), index=df.index)

    if source == "orders":
        qty = pd.to_numeric(df.get("quantity", pd.Series(dtype=str)), errors="coerce")
        reasons[qty.isna() | (qty <= 0)] += "invalid_quantity;"
        price = pd.to_numeric(df.get("unit_price", pd.Series(dtype=str)), errors="coerce")
        reasons[price.isna() | (price < 0)] += "invalid_unit_price;"
        valid_statuses = {"pending", "shipped", "delivered", "refunded", "cancelled"}
        reasons[~df["status"].str.lower().isin(valid_statuses)] += "unknown_status;"

    if source == "customers":
        missing_email = df.get("email", pd.Series(dtype=str)).str.strip() == ""
        reasons[missing_email | df["email"].isna()] += "missing_email;"
        malformed = ~df["email"].str.contains(r"^[^@]+@[^@]+\.[^@]+$", na=False)
        reasons[malformed & ~missing_email] += "malformed_email;"

    bad_mask = reasons.str.len() > 0
    quarantine = df[bad_mask].copy()
    quarantine["_rejection_reason"] = reasons[bad_mask].str.rstrip(";")
    valid = df[~bad_mask].copy()
    return ValidationResult(valid=valid, quarantine=quarantine)
