# Project 2: Change Management ETL Pipeline
**ServiceNow ITSM | Python ETL Portfolio Project**
**Author:** Thrusha Sahu | Data Analyst | Hyderabad, India

---

## Problem Statement
ServiceNow exports change request data daily as a CSV to a shared drive. The raw export contains inconsistent date formats, mixed-case state/type values, missing approver fields, malformed SOW numbers, and ~300 duplicate records — making direct reporting unreliable.

**My role:** Build an end-to-end ETL pipeline in Python that extracts the raw CSV, transforms it into clean, analytics-ready data, loads it into a SQLite warehouse, and auto-generates a data quality report — replacing a manual 3-hour monthly review process.

---

## Tools & Technologies
| Tool | Stage | Purpose |
|------|-------|---------|
| Python (Pandas) | Extract + Transform | Read CSV, all cleaning & normalization |
| SQLite3 | Load | Lightweight warehouse target |
| Python logging | All | Pipeline audit trail → data_quality.log |
| SQL (DBeaver) | Verify | Post-load validation queries |

---

## ETL Architecture

```
[Raw CSV]
    ↓  EXTRACT (read_csv, dtype=str)
[Pandas DataFrame — raw]
    ↓  TRANSFORM
       ├─ Strip whitespace + replace placeholders
       ├─ Deduplicate on change_id
       ├─ Normalize: change_type, state, risk_level, category
       ├─ Normalize: assignment_group abbreviations
       ├─ Normalize: approved flag → Yes/No
       ├─ Fix malformed SOW numbers → SOW-XXXX
       ├─ Parse 5 mixed date formats → datetime
       ├─ Derive: duration_days_calc, is_emergency
       ├─ Derive: missing_approver, closed_missing_date (DQ flags)
       └─ Add ETL metadata columns
[Pandas DataFrame — clean]
    ↓  LOAD
       ├─ → SQLite: change_requests_clean table
       └─ → outputs/quality_report.csv (11 issue types flagged)
```

---

## Dataset
- **File:** `raw_data/change_raw.csv`
- **Rows:** ~5,600 (includes ~300 duplicate change_ids)
- **Columns:** 21 fields including change_id, state, change_type, approver, sow_number, dates
- **Key data quality issues:**
  - Duplicate change_ids (300+)
  - Mixed case: `normal`, `NORMAL`, `Normal`
  - Mixed date formats: `YYYY-MM-DD HH:MM:SS`, `DD/MM/YYYY HH:MM`, `MM-DD-YYYY`, `YYYY/MM/DD HH:MM`
  - Placeholder values: `N/A`, `TBD`, `Pending`, `NULL`, empty strings
  - Malformed SOW: `SOW1234`, `sow-999` instead of `SOW-XXXX`
  - ~2,674 records missing approver (compliance risk)
  - ~163 closed records with no closed_at date

---

## Quality Report Output (auto-generated)

| Check | Severity | Rows Affected |
|-------|----------|---------------|
| Duplicate change_id | HIGH | 301 |
| Null/unknown state | HIGH | 500 |
| Missing approver | HIGH | 2,674 |
| Closed record missing closed_at | HIGH | 163 |
| Null change_type | MEDIUM | 982 |
| Null/invalid approved flag | MEDIUM | 3,277 |
| Malformed SOW number | LOW | 264 |

---

## How to Run

```bash
# 1. Install dependencies
pip install pandas

# 2. Place the raw CSV
cp change_raw.csv raw_data/

# 3. Run the pipeline
python etl_pipeline.py

# 4. Outputs generated:
#    outputs/change_warehouse.db  ← SQLite warehouse
#    outputs/data_quality.log     ← Full pipeline audit log
#    outputs/quality_report.csv   ← Issue summary
```

---

## Repository Structure
```
project-02-change-management-etl/
├── raw_data/
│   └── change_raw.csv
├── scripts/
│   ├── etl_pipeline.py        ← Main pipeline (E → T → L)
│   └── verify_load.sql        ← Post-load validation queries
├── outputs/
│   ├── change_warehouse.db    ← SQLite target (generated)
│   ├── data_quality.log       ← Full audit log (generated)
│   └── quality_report.csv     ← Issue summary (generated)
└── README.md
```

---

## Key Concepts Demonstrated
- **Extract:** Read raw CSV with `dtype=str` to prevent Pandas hiding data quality issues
- **Transform:** Multi-format date parsing, map-based normalization, business rule validation
- **Load:** `to_sql()` with `if_exists='replace'` for idempotent re-runs
- **Logging:** Dual handler (file + console) for pipeline observability
- **Data Quality:** Auto-generated issue report with severity tiers (HIGH / MEDIUM / LOW)

---

## Connect
[LinkedIn](https://linkedin.com) | [GitHub](https://github.com)
