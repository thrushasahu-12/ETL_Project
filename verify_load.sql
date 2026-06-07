-- ============================================================
-- PROJECT 2: Change Management ETL Pipeline
-- File: verify_load.sql
-- Purpose: Post-load validation queries to confirm data
--          landed correctly in the SQLite warehouse
-- Run: Open change_warehouse.db in DBeaver → run these
-- ============================================================

-- ── 1. Row count check ───────────────────────────────────────
SELECT COUNT(*) AS total_loaded FROM change_requests_clean;

-- ── 2. State distribution (all should be title-case now) ─────
SELECT state, COUNT(*) AS count
FROM change_requests_clean
GROUP BY state
ORDER BY count DESC;

-- ── 3. Change type distribution ──────────────────────────────
SELECT change_type, COUNT(*) AS count
FROM change_requests_clean
GROUP BY change_type
ORDER BY count DESC;

-- ── 4. Risk level distribution ───────────────────────────────
SELECT risk_level, COUNT(*) AS count
FROM change_requests_clean
GROUP BY risk_level
ORDER BY count DESC;

-- ── 5. Emergency changes — how many? ─────────────────────────
SELECT is_emergency, COUNT(*) AS count
FROM change_requests_clean
GROUP BY is_emergency;

-- ── 6. Missing approver by team — compliance check ───────────
SELECT
    assignment_group,
    COUNT(*) AS total,
    SUM(CASE WHEN missing_approver = 1 THEN 1 ELSE 0 END) AS missing_approver_count,
    ROUND(
        100.0 * SUM(CASE WHEN missing_approver = 1 THEN 1 ELSE 0 END) / COUNT(*),
        1
    ) AS missing_pct
FROM change_requests_clean
GROUP BY assignment_group
ORDER BY missing_pct DESC;

-- ── 7. Average change duration by type ───────────────────────
SELECT
    change_type,
    COUNT(*) AS closed_changes,
    ROUND(AVG(duration_days_calc), 2) AS avg_duration_days,
    ROUND(MIN(duration_days_calc), 2) AS min_days,
    ROUND(MAX(duration_days_calc), 2) AS max_days
FROM change_requests_clean
WHERE duration_days_calc IS NOT NULL
GROUP BY change_type
ORDER BY avg_duration_days DESC;

-- ── 8. Emergency changes by month ────────────────────────────
SELECT
    STRFTIME('%Y-%m', opened_at) AS month,
    COUNT(*) AS emergency_count
FROM change_requests_clean
WHERE is_emergency = 1
GROUP BY 1
ORDER BY 1;

-- ── 9. Closed with missing date (lingering quality issue) ─────
SELECT COUNT(*) AS closed_missing_date
FROM change_requests_clean
WHERE closed_missing_date = 1;

-- ── 10. SOW coverage ─────────────────────────────────────────
SELECT
    CASE WHEN sow_number IS NOT NULL THEN 'Has SOW' ELSE 'No SOW' END AS sow_status,
    COUNT(*) AS count
FROM change_requests_clean
GROUP BY 1;
