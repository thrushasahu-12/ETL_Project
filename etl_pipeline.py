"""
============================================================
PROJECT 2: Change Management ETL Pipeline
File: etl_pipeline.py

Pipeline stages:
  EXTRACT  → Read raw CSV from source folder
  TRANSFORM → Clean, normalize, validate, derive columns
  LOAD      → Write to SQLite warehouse + log quality issues

Tools: Python (Pandas), SQLite3
Author: Thrusha Sahu | ServiceNow ITSM Portfolio
============================================================
"""

import pandas as pd
import sqlite3
import logging
import os
import sys
from datetime import datetime

# ─────────────────────────────────────────────────────────
# CONFIG — edit paths here if needed
# ─────────────────────────────────────────────────────────
RAW_CSV          = "raw_data/change_raw.csv"
DB_PATH          = "outputs/change_warehouse.db"
WAREHOUSE_TABLE  = "change_requests_clean"
LOG_FILE         = "outputs/data_quality.log"
REPORT_CSV       = "outputs/quality_report.csv"

os.makedirs("outputs", exist_ok=True)
os.makedirs("raw_data", exist_ok=True)

# ─────────────────────────────────────────────────────────
# LOGGING SETUP
# Writes to both console and data_quality.log
# ─────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, mode="w"),
        logging.StreamHandler(sys.stdout)
    ]
)
log = logging.getLogger(__name__)


# ============================================================
# STAGE 1: EXTRACT
# Read raw CSV into a Pandas DataFrame — no changes yet
# ============================================================
def extract(filepath: str) -> pd.DataFrame:
    log.info("=" * 60)
    log.info("STAGE 1: EXTRACT")
    log.info(f"Reading source file: {filepath}")

    if not os.path.exists(filepath):
        log.error(f"File not found: {filepath}")
        raise FileNotFoundError(filepath)

    # Read everything as string to avoid Pandas auto-casting hiding issues
    df = pd.read_csv(filepath, dtype=str, keep_default_na=False)

    log.info(f"Rows extracted    : {len(df):,}")
    log.info(f"Columns extracted : {len(df.columns)}")
    log.info(f"Columns: {list(df.columns)}")
    return df


# ============================================================
# STAGE 2: TRANSFORM
# All cleaning, normalization, deduplication, derivation
# ============================================================
def transform(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Returns:
        clean_df   — transformed records ready for warehouse
        issues_df  — quality issue log (one row per problem found)
    """
    log.info("=" * 60)
    log.info("STAGE 2: TRANSFORM")

    issues = []   # collect quality issues as dicts for the report
    original_count = len(df)

    # ── Helper: strip whitespace from all string cells ──────
    df = df.apply(lambda col: col.str.strip() if col.dtype == object else col)

    # ── Helper: replace common placeholder strings with NaN ─
    PLACEHOLDERS = {"", "NULL", "null", "N/A", "n/a", "NA", "na",
                    "None", "TBD", "tbd", "Pending", "pending", "PENDING"}

    def blank_to_nan(series: pd.Series) -> pd.Series:
        return series.apply(lambda x: pd.NA if x in PLACEHOLDERS else x)

    for col in df.columns:
        df[col] = blank_to_nan(df[col])


    # ── 2.1 DEDUPLICATE on change_id ────────────────────────
    before_dedup = len(df)
    df = df.drop_duplicates(subset=["change_id"], keep="first")
    dupes_removed = before_dedup - len(df)
    log.info(f"Duplicates removed: {dupes_removed:,} (same change_id)")
    if dupes_removed > 0:
        issues.append({
            "check": "Duplicate change_id",
            "severity": "HIGH",
            "rows_affected": dupes_removed,
            "detail": f"Kept first occurrence; dropped {dupes_removed} duplicates"
        })


    # ── 2.2 NORMALIZE: change_type ──────────────────────────
    TYPE_MAP = {
        "normal": "Normal", "NORMAL": "Normal",
        "standard": "Standard", "STANDARD": "Standard",
        "emergency": "Emergency", "EMERGENCY": "Emergency",
    }
    null_type = df["change_type"].isna().sum()
    df["change_type"] = df["change_type"].map(
        lambda x: TYPE_MAP.get(str(x), x) if pd.notna(x) else pd.NA
    )
    # Capitalize any remaining valid values
    df["change_type"] = df["change_type"].str.capitalize()
    if null_type > 0:
        issues.append({
            "check": "Null change_type",
            "severity": "MEDIUM",
            "rows_affected": int(null_type),
            "detail": "change_type was blank or placeholder — set to NA"
        })


    # ── 2.3 NORMALIZE: state ────────────────────────────────
    STATE_MAP = {
        "new": "New", "NEW": "New",
        "assess": "Assess", "ASSESS": "Assess",
        "authorize": "Authorize", "AUTHORIZE": "Authorize",
        "scheduled": "Scheduled", "SCHEDULED": "Scheduled",
        "implement": "Implement", "IMPLEMENT": "Implement",
        "review": "Review", "REVIEW": "Review",
        "closed": "Closed", "CLOSED": "Closed",
    }
    null_state = df["state"].isna().sum()
    df["state"] = df["state"].map(
        lambda x: STATE_MAP.get(str(x).lower().strip(), x) if pd.notna(x) else pd.NA
    )
    if null_state > 0:
        issues.append({
            "check": "Null/unknown state",
            "severity": "HIGH",
            "rows_affected": int(null_state),
            "detail": "state field was blank or unrecognized"
        })


    # ── 2.4 NORMALIZE: risk_level ───────────────────────────
    RISK_MAP = {
        "low": "Low", "LOW": "Low",
        "medium": "Medium", "MEDIUM": "Medium",
        "high": "High", "HIGH": "High",
    }
    null_risk = df["risk_level"].isna().sum()
    df["risk_level"] = df["risk_level"].map(
        lambda x: RISK_MAP.get(str(x).lower().strip(), "Unknown") if pd.notna(x) else "Unknown"
    )
    if null_risk > 0:
        issues.append({
            "check": "Null/unknown risk_level",
            "severity": "MEDIUM",
            "rows_affected": int(null_risk),
            "detail": "risk_level was blank or placeholder — mapped to 'Unknown'"
        })


    # ── 2.5 NORMALIZE: category, environment ────────────────
    for col in ["category", "environment", "assignment_group"]:
        null_count = df[col].isna().sum()
        df[col] = df[col].str.title()   # title-case normalizes most variance
        if null_count > 0:
            issues.append({
                "check": f"Null {col}",
                "severity": "MEDIUM",
                "rows_affected": int(null_count),
                "detail": f"{col} had blanks/placeholders"
            })


    # ── 2.6 NORMALIZE: assignment_group (handle abbreviations)
    GROUP_MAP = {
        "Infra": "Infrastructure",
        "App Support": "Application Support",
        "Servicedesk": "Service Desk",
        "Db Admin": "Database Admin",
    }
    df["assignment_group"] = df["assignment_group"].replace(GROUP_MAP)


    # ── 2.7 NORMALIZE: approved flag → boolean-style ────────
    APPROVED_MAP = {
        "yes": "Yes", "YES": "Yes", "1": "Yes",
        "no": "No", "NO": "No", "0": "No",
    }
    null_approved = df["approved"].isna().sum()
    df["approved"] = df["approved"].map(
        lambda x: APPROVED_MAP.get(str(x), pd.NA) if pd.notna(x) else pd.NA
    )
    if null_approved > 0:
        issues.append({
            "check": "Null/invalid approved flag",
            "severity": "MEDIUM",
            "rows_affected": int(null_approved),
            "detail": "approved field had blanks, 'Pending', or invalid values"
        })


    # ── 2.8 NORMALIZE: backout_plan ─────────────────────────
    df["backout_plan"] = df["backout_plan"].map(
        lambda x: APPROVED_MAP.get(str(x), pd.NA) if pd.notna(x) else pd.NA
    )


    # ── 2.9 NORMALIZE: SOW number format ────────────────────
    # Accepted format: SOW-XXXX (uppercase, with dash)
    def clean_sow(val):
        if pd.isna(val):
            return pd.NA
        val = str(val).upper().strip()
        # Fix: 'SOW1234' or 'sow-123' → standardize to SOW-XXXX
        val = val.replace("SOW-", "").replace("SOW", "")
        if val.isdigit():
            return f"SOW-{val}"
        return pd.NA   # unrecognizable format → null

    malformed_sow = df["sow_number"].apply(
        lambda x: pd.notna(x) and not str(x).upper().startswith("SOW-")
    ).sum()
    df["sow_number"] = df["sow_number"].apply(clean_sow)
    if malformed_sow > 0:
        issues.append({
            "check": "Malformed SOW number",
            "severity": "LOW",
            "rows_affected": int(malformed_sow),
            "detail": "SOW values missing dash or in wrong case — reformatted to SOW-XXXX"
        })


    # ── 2.10 PARSE & STANDARDIZE DATES ──────────────────────
    DATE_FORMATS = [
        "%Y-%m-%d %H:%M:%S",   # standard
        "%d/%m/%Y %H:%M",       # DD/MM/YYYY HH:MM
        "%m-%d-%Y",             # US format MM-DD-YYYY
        "%Y/%m/%d %H:%M",       # YYYY/MM/DD HH:MM
        "%Y-%m-%d",             # date only
        "%d/%m/%Y",             # date only DD/MM
    ]

    def parse_date(val) -> pd.Timestamp | None:
        if pd.isna(val):
            return pd.NaT
        for fmt in DATE_FORMATS:
            try:
                return datetime.strptime(str(val).strip(), fmt)
            except ValueError:
                continue
        return pd.NaT   # completely unrecognizable

    for date_col in ["opened_at", "planned_start", "planned_end", "closed_at"]:
        before_na = df[date_col].isna().sum()
        df[date_col] = df[date_col].apply(parse_date)
        after_na = df[date_col].isna().sum()
        newly_failed = after_na - before_na
        if newly_failed > 0:
            issues.append({
                "check": f"Unparseable date in {date_col}",
                "severity": "HIGH" if date_col in ["opened_at", "closed_at"] else "MEDIUM",
                "rows_affected": int(newly_failed),
                "detail": f"{newly_failed} rows in {date_col} had unrecognizable date formats → set to NaT"
            })
        log.info(f"Date parsed [{date_col}]: {after_na} still null after parsing")


    # ── 2.11 DERIVE: duration_days (recalculate from clean dates) ──
    has_both = df["opened_at"].notna() & df["closed_at"].notna()
    df["duration_days_calc"] = pd.NA
    df.loc[has_both, "duration_days_calc"] = (
        (df.loc[has_both, "closed_at"] - df.loc[has_both, "opened_at"])
        .dt.total_seconds() / 86400
    ).round(2)


    # ── 2.12 DERIVE: is_emergency flag ──────────────────────
    df["is_emergency"] = df["change_type"].str.lower() == "emergency"


    # ── 2.13 DERIVE: missing_approver flag ──────────────────
    df["missing_approver"] = df["approver"].isna()
    missing_approver_count = df["missing_approver"].sum()
    if missing_approver_count > 0:
        issues.append({
            "check": "Missing approver",
            "severity": "HIGH",
            "rows_affected": int(missing_approver_count),
            "detail": "Change requests with no approver — compliance risk"
        })


    # ── 2.14 DERIVE: closed_without_date (data quality flag) ─
    closed_states = ["Closed", "Review"]
    df["closed_missing_date"] = (
        df["state"].isin(closed_states) & df["closed_at"].isna()
    )
    closed_missing = df["closed_missing_date"].sum()
    if closed_missing > 0:
        issues.append({
            "check": "Closed record missing closed_at",
            "severity": "HIGH",
            "rows_affected": int(closed_missing),
            "detail": "State is Closed/Review but closed_at is null — SLA calculation impossible"
        })


    # ── 2.15 DERIVE: approved_without_approver ──────────────
    bad_approval = (df["approved"] == "Yes") & df["approver"].isna()
    bad_approval_count = bad_approval.sum()
    if bad_approval_count > 0:
        issues.append({
            "check": "Approved=Yes but no approver name",
            "severity": "HIGH",
            "rows_affected": int(bad_approval_count),
            "detail": "Business rule violation: cannot be approved without an approver"
        })


    # ── 2.16 ADD ETL METADATA COLUMNS ───────────────────────
    df["etl_load_timestamp"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    df["etl_source_file"] = RAW_CSV


    # ── Final clean column ordering ─────────────────────────
    col_order = [
        "change_id", "number", "change_type", "state", "category",
        "risk_level", "impact", "environment", "assignment_group",
        "requested_by", "approver", "approved", "sow_number",
        "opened_at", "planned_start", "planned_end", "closed_at",
        "duration_days_calc", "short_description", "implementation_notes",
        "backout_plan", "is_emergency", "missing_approver", "closed_missing_date",
        "etl_load_timestamp", "etl_source_file"
    ]
    df = df[[c for c in col_order if c in df.columns]]

    log.info(f"Rows after transform: {len(df):,} (from {original_count:,})")
    log.info(f"Quality issues found: {len(issues)}")

    issues_df = pd.DataFrame(issues)
    return df, issues_df


# ============================================================
# STAGE 3: LOAD
# Write clean DataFrame to SQLite warehouse
# Write quality issues to CSV report
# ============================================================
def load(df: pd.DataFrame, issues_df: pd.DataFrame):
    log.info("=" * 60)
    log.info("STAGE 3: LOAD")

    # ── Load clean data to SQLite ───────────────────────────
    conn = sqlite3.connect(DB_PATH)
    df.to_sql(
        WAREHOUSE_TABLE,
        conn,
        if_exists="replace",   # replace on re-run (use 'append' for incremental)
        index=False
    )
    count = conn.execute(f"SELECT COUNT(*) FROM {WAREHOUSE_TABLE}").fetchone()[0]
    conn.close()

    log.info(f"Warehouse table   : {WAREHOUSE_TABLE}")
    log.info(f"Rows loaded       : {count:,}")
    log.info(f"Database file     : {DB_PATH}")

    # ── Write quality report to CSV ─────────────────────────
    if not issues_df.empty:
        issues_df["generated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        issues_df.to_csv(REPORT_CSV, index=False)
        log.info(f"Quality report    : {REPORT_CSV} ({len(issues_df)} issues logged)")
    else:
        log.info("No quality issues found — quality report not written")

    log.info("=" * 60)
    log.info("ETL PIPELINE COMPLETE")
    log.info("=" * 60)


# ============================================================
# MAIN: wire the three stages together
# ============================================================
def run_pipeline():
    log.info("=" * 60)
    log.info("CHANGE MANAGEMENT ETL PIPELINE — START")
    log.info(f"Run timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    log.info("=" * 60)

    raw_df              = extract(RAW_CSV)
    clean_df, issues_df = transform(raw_df)
    load(clean_df, issues_df)


if __name__ == "__main__":
    run_pipeline()
