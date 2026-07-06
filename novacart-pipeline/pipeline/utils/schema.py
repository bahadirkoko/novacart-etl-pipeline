"""Schema validation: required columns, type casting, drift detection."""
import pandas as pd
import yaml
from pathlib import Path
from typing import NamedTuple


# NamedTuple gives us a clean return type with named fields instead of a plain tuple.
# Callers write: result.valid and result.quarantine — readable and self-documenting.
class ValidationResult(NamedTuple):
    valid: pd.DataFrame
    quarantine: pd.DataFrame  # bad rows with _rejection_reason column added


def load_schema(config_path: Path, source: str) -> dict:
    # Read schemas.yaml at runtime (not at import time) so changes to the file
    # take effect without restarting the process
    with open(config_path) as f:
        return yaml.safe_load(f)["sources"][source]  # e.g. sources → orders → {required_columns: [...]}


def validate_columns(df: pd.DataFrame, schema: dict, logger) -> pd.DataFrame:
    """
    Check for missing required columns (raises) and unexpected extra columns (warns).
    Returns df unchanged if columns are acceptable.
    """
    required = set(schema.get("required_columns", []))   # columns that MUST be present
    present = set(df.columns)                             # columns that ARE present

    missing = required - present                          # required but absent → hard failure
    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    # Strip out required, optional, and our own metadata columns to find truly unexpected ones
    extra = present - required - set(schema.get("optional_columns", [])) - {"_source_file", "_ingested_at", "_run_id"}
    if extra:
        # Warn but don't fail — this is additive schema drift (new column added upstream)
        # The pipeline continues; the extra column flows through untouched
        logger.warning(f"Unexpected columns detected (schema drift): {extra}")

    return df


def validate_rows(df: pd.DataFrame, source: str) -> ValidationResult:
    """
    Row-level validation. Bad rows are quarantined with a reason; good rows are returned.
    """
    # One reason string per row — starts empty, gets appended to if a rule fails
    # Using a Series indexed the same as df so boolean masks align correctly
    reasons = pd.Series([""] * len(df), index=df.index)

    if source == "orders":
        # Convert quantity to numeric; non-parseable strings become NaN via errors="coerce"
        qty = pd.to_numeric(df.get("quantity", pd.Series(dtype=str)), errors="coerce")
        # Flag rows where quantity is missing OR zero or negative (can't ship 0 items)
        reasons[qty.isna() | (qty <= 0)] += "invalid_quantity;"

        price = pd.to_numeric(df.get("unit_price", pd.Series(dtype=str)), errors="coerce")
        # Negative price is a data error; zero price is allowed (free items / promotions)
        reasons[price.isna() | (price < 0)] += "invalid_unit_price;"

        valid_statuses = {"pending", "shipped", "delivered", "refunded", "cancelled"}
        # Lowercase before checking so "Shipped" and "shipped" are treated the same
        reasons[~df["status"].str.lower().isin(valid_statuses)] += "unknown_status;"

    if source == "customers":
        # Detect blank strings separately from NaN so both paths get the same reason label
        missing_email = df.get("email", pd.Series(dtype=str)).str.strip() == ""
        reasons[missing_email | df["email"].isna()] += "missing_email;"

        # Stricter regex: local part allows common chars, TLD must be at least 2 letters.
        # Rejects "a@b.c", "user@localhost", and anything with spaces or missing dots.
        malformed = ~df["email"].str.contains(
            r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$", na=False
        )
        # Only flag malformed if the email wasn't already flagged as missing — avoid duplicate reasons
        reasons[malformed & ~missing_email] += "malformed_email;"

    if source == "products":
        # unit_cost must be a positive number — free or negative cost is a data entry error
        cost = pd.to_numeric(df.get("unit_cost", pd.Series(dtype=str)), errors="coerce")
        # NaN means the value couldn't be parsed (e.g. blank, "N/A", text) — treat as bad
        reasons[cost.isna() | (cost <= 0)] += "invalid_unit_cost;"

        # These four identity/grouping columns must be non-null and non-blank
        for col in ("product_id", "name", "category", "supplier_id"):
            col_series = df.get(col, pd.Series(dtype=str))
            null_or_blank = col_series.isna() | (col_series.astype(str).str.strip() == "")
            reasons[null_or_blank] += f"missing_{col};"

        # updated_at must be parseable — it's the watermark column for incremental loads.
        # A NULL or unparseable value here would silently break the next run's incremental query.
        updated = pd.to_datetime(df.get("updated_at", pd.Series(dtype=str)), errors="coerce")
        reasons[updated.isna()] += "invalid_updated_at;"

    # A row is bad if its reason string is non-empty after all checks
    bad_mask = reasons.str.len() > 0

    quarantine = df[bad_mask].copy()
    # Attach the reason string, stripping the trailing semicolons used as separators
    quarantine["_rejection_reason"] = reasons[bad_mask].str.rstrip(";")

    valid = df[~bad_mask].copy()  # everything that passed all checks

    return ValidationResult(valid=valid, quarantine=quarantine)
