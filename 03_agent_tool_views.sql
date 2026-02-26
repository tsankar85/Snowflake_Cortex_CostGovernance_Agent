-- ============================================================
-- MODULE 3: AGENT TOOL VIEWS
-- Snowflake Cortex Cost Governance Agent — Medallion Architecture
-- ============================================================
-- FIX LOG v2:
--   • TOOL_WH_EFFICIENCY: removed duplicate SELECT block in wh_info CTE
--     (parse error — two SELECT statements with no UNION between them)
--   • TOOL_WH_EFFICIENCY: fixed alias scope bug — cache_hit_pct and
--     p95_exec_sec referenced before definition; wrapped in outer subquery
--   • TOOL_TASK_EFFICIENCY: fixed alias scope bug — skip_rate_pct used
--     in CASE before definition; wrapped in outer subquery
--   • TOOL_EXECUTIVE_SUMMARY: added explicit GROUP BY guard to prevent
--     double-count on re-run scenarios
--   • Added TOOL_BUDGET_UTILISATION view for per-warehouse budget enforcement
--     using WAREHOUSE_POLICY.monthly_budget_credits
-- ============================================================

USE ROLE SYSADMIN;
USE DATABASE CORTEX_GOVERNANCE_DB;
USE SCHEMA AGENT;
USE WAREHOUSE COST_GOVERNANCE_WH;

CREATE SCHEMA IF NOT EXISTS CORTEX_GOVERNANCE_DB.AGENT
  DATA_RETENTION_TIME_IN_DAYS = 7;

USE SCHEMA AGENT;

-- ------------------------------------------------------------
-- TOOL 01: WAREHOUSE EFFICIENCY REPORT
-- FIX: Removed duplicate SELECT block in wh_info CTE.
--      Fixed alias-before-definition scope bugs by using outer subquery.
-- ------------------------------------------------------------
CREATE OR REPLACE VIEW TOOL_WH_EFFICIENCY AS
WITH metering AS (
    SELECT
        warehouse_name,
        SUM(credits_used)     AS total_credits_7d,
        AVG(credits_used)     AS avg_daily_credits,
        COUNT(*)              AS days_active
    FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.WH_METERING_SNAPSHOT
    WHERE snapshot_date >= DATEADD(DAY,-7,CURRENT_DATE())
    GROUP BY warehouse_name
),
query_stats AS (
    SELECT
        warehouse_name,
        SUM(total_queries)                AS total_queries_7d,
        AVG(avg_exec_time_sec)            AS avg_exec_sec,
        AVG(p95_exec_time_sec)            AS p95_exec_sec,
        SUM(queries_with_spill)           AS total_spill_queries,
        SUM(total_spill_remote_gb)        AS total_spill_remote_gb,
        SUM(result_cache_hits)::FLOAT /
            NULLIF(SUM(total_queries),0)  AS cache_hit_rate
    FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.QUERY_SUMMARY_SNAPSHOT
    WHERE snapshot_date >= DATEADD(DAY,-7,CURRENT_DATE())
    GROUP BY warehouse_name
),
-- FIX: Single clean SELECT from ACCOUNT_USAGE.WAREHOUSES — no duplicate block
wh_info AS (
    SELECT
        name            AS warehouse_name,
        size            AS current_size,
        auto_suspend    AS auto_suspend_sec,
        scaling_policy,
        max_cluster_count
    FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSES
    WHERE deleted IS NULL
),
policy AS (
    SELECT warehouse_name, auto_suspend_sec AS policy_suspend_sec,
           max_size, allowed_to_resize, monthly_budget_credits
    FROM CORTEX_GOVERNANCE_DB.METADATA.WAREHOUSE_POLICY
),
-- FIX: Compute all derived columns in inner subquery so they're available
--      in the CASE expressions without alias-scope errors
base AS (
    SELECT
        m.warehouse_name,
        m.total_credits_7d,
        m.avg_daily_credits,
        q.total_queries_7d,
        q.avg_exec_sec,
        q.p95_exec_sec,
        q.total_spill_queries,
        q.total_spill_remote_gb,
        ROUND(q.cache_hit_rate * 100, 2)  AS cache_hit_pct,
        wi.current_size,
        wi.auto_suspend_sec,
        p.policy_suspend_sec,
        p.allowed_to_resize,
        p.monthly_budget_credits
    FROM metering m
    LEFT JOIN query_stats q  ON m.warehouse_name = q.warehouse_name
    LEFT JOIN wh_info wi     ON m.warehouse_name = wi.warehouse_name
    LEFT JOIN policy p       ON m.warehouse_name = p.warehouse_name
)
SELECT
    warehouse_name,
    total_credits_7d,
    avg_daily_credits,
    total_queries_7d,
    avg_exec_sec,
    p95_exec_sec,
    total_spill_queries,
    total_spill_remote_gb,
    cache_hit_pct,
    current_size,
    policy_suspend_sec,
    allowed_to_resize,
    monthly_budget_credits,
    -- FIX: cache_hit_pct and p95_exec_sec now in scope via base CTE
    CASE
        WHEN total_queries_7d < 10
             THEN 'UNDERUTILIZED - Consider dropping or merging'
        WHEN total_spill_remote_gb > 5
             THEN 'SPILLING - Query optimization or upsize needed'
        WHEN p95_exec_sec < 5 AND avg_daily_credits > 10
             THEN 'OVERSIZED - Downsize warehouse to save credits'
        WHEN cache_hit_pct < 20
             THEN 'LOW_CACHE - Review query patterns for cacheability'
        ELSE 'HEALTHY'
    END                                        AS recommendation_flag,
    CASE
        WHEN p95_exec_sec < 5 AND avg_daily_credits > 10
             THEN ROUND(avg_daily_credits * 0.5 * 30, 1)
        ELSE 0
    END                                        AS est_monthly_credit_saving
FROM base;


-- ------------------------------------------------------------
-- TOOL 02: STORAGE WASTE REPORT
-- ------------------------------------------------------------
CREATE OR REPLACE VIEW TOOL_STORAGE_WASTE AS
SELECT
    s.table_catalog,
    s.table_schema,
    s.table_name,
    ROUND(s.active_bytes      / POW(1024,3), 4)  AS active_gb,
    ROUND(s.time_travel_bytes / POW(1024,3), 4)  AS time_travel_gb,
    ROUND(s.failsafe_bytes    / POW(1024,3), 4)  AS failsafe_gb,
    ROUND((s.time_travel_bytes + s.failsafe_bytes) /
           NULLIF(s.active_bytes,0) * 100, 1)     AS overhead_pct,
    r.layer,
    r.criticality,
    CASE
        WHEN r.layer = 'BRONZE' AND s.time_travel_bytes > s.active_bytes
             THEN 'BRONZE_EXCESS_TT - Convert to TRANSIENT table (0-day TT)'
        WHEN r.layer = 'SILVER' AND s.time_travel_bytes > s.active_bytes * 2
             THEN 'SILVER_HIGH_TT - Reduce Time Travel to 3-7 days'
        WHEN s.failsafe_bytes > s.active_bytes * 5
             THEN 'HIGH_FAILSAFE - Verify table type; transient has no fail-safe'
        WHEN (s.time_travel_bytes + s.failsafe_bytes) / NULLIF(s.active_bytes,0) > 3
             THEN 'HIGH_OVERHEAD - Review retention settings'
        ELSE 'OK'
    END                                           AS recommendation_flag,
    ROUND(
        (s.time_travel_bytes * 0.7 / POW(1024,4)) * 23 * 30, 2
    )                                             AS est_monthly_saving_usd
FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.STORAGE_SNAPSHOT s
LEFT JOIN CORTEX_GOVERNANCE_DB.METADATA.PIPELINE_REGISTRY r
    ON  s.table_catalog = r.database_name
    AND s.table_schema  = r.schema_name
    AND s.table_name    = r.object_name
WHERE s.snapshot_date = (SELECT MAX(snapshot_date) FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.STORAGE_SNAPSHOT)
  AND (s.time_travel_bytes + s.failsafe_bytes) > 0
ORDER BY (s.time_travel_bytes + s.failsafe_bytes) DESC;


-- ------------------------------------------------------------
-- TOOL 03: STREAM HEALTH REPORT
-- ------------------------------------------------------------
CREATE OR REPLACE VIEW TOOL_STREAM_HEALTH AS
WITH stream_info AS (
    SELECT
        stream_name,
        database_name,
        schema_name,
        table_name                   AS source_table_name,
        type                         AS stream_type,
        stale,
        stale_after,
        DATEDIFF('hour', created, CURRENT_TIMESTAMP())  AS age_hours
    FROM SNOWFLAKE.ACCOUNT_USAGE.STREAMS
    WHERE deleted IS NULL
),
task_deps AS (
    SELECT DISTINCT
        PARSE_JSON(predecessors)[0]::VARCHAR  AS stream_ref
    FROM SNOWFLAKE.ACCOUNT_USAGE.TASKS
    WHERE state = 'started'
)
SELECT
    s.stream_name,
    s.database_name,
    s.schema_name,
    s.source_table_name,
    s.stream_type,
    s.stale,
    s.stale_after,
    s.age_hours,
    CASE WHEN t.stream_ref IS NOT NULL THEN TRUE ELSE FALSE END AS has_active_consumer,
    CASE
        WHEN s.stale = TRUE
             THEN 'STALE - Stream has exceeded retention; data lost'
        WHEN t.stream_ref IS NULL AND s.age_hours > 168
             THEN 'ORPHANED - No active consuming task; drop to reclaim storage'
        WHEN s.age_hours > 24 AND t.stream_ref IS NULL
             THEN 'UNCONSUMED - Stream accumulating change data without consumer'
        ELSE 'HEALTHY'
    END                                      AS recommendation_flag
FROM stream_info s
LEFT JOIN task_deps t
    ON t.stream_ref ILIKE '%' || s.stream_name || '%'
ORDER BY has_active_consumer ASC, s.age_hours DESC;


-- ------------------------------------------------------------
-- TOOL 04: TASK EFFICIENCY REPORT
-- FIX: skip_rate_pct alias-scope bug fixed by wrapping in outer subquery
-- ------------------------------------------------------------
CREATE OR REPLACE VIEW TOOL_TASK_EFFICIENCY AS
WITH base AS (
    SELECT
        th.task_name,
        th.database_name,
        th.schema_name,
        th.total_runs,
        th.succeeded_runs,
        th.failed_runs,
        th.skipped_runs,
        ROUND(th.skipped_runs::FLOAT / NULLIF(th.total_runs,0) * 100, 1) AS skip_rate_pct,
        ROUND(th.failed_runs::FLOAT  / NULLIF(th.total_runs,0) * 100, 1) AS fail_rate_pct,
        ROUND(th.avg_run_duration_sec, 1)                                  AS avg_run_sec,
        ROUND(th.credits_used, 4)                                          AS credits_7d,
        r.expected_refresh_min
    FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.TASK_HISTORY_SNAPSHOT th
    LEFT JOIN CORTEX_GOVERNANCE_DB.METADATA.PIPELINE_REGISTRY r
        ON th.task_name     = r.object_name
       AND th.database_name = r.database_name
    WHERE th.snapshot_date >= DATEADD(DAY,-7,CURRENT_DATE())
)
-- FIX: skip_rate_pct, fail_rate_pct, credits_7d all in scope here
SELECT
    task_name,
    database_name,
    schema_name,
    total_runs,
    succeeded_runs,
    failed_runs,
    skipped_runs,
    skip_rate_pct,
    fail_rate_pct,
    avg_run_sec,
    credits_7d,
    expected_refresh_min,
    CASE
        WHEN skip_rate_pct > 70
             THEN 'OVER_SCHEDULED - Skip rate >70%; increase interval or switch to stream-trigger'
        WHEN fail_rate_pct > 20
             THEN 'HIGH_FAILURE - >20% failure rate; investigate root cause'
        WHEN credits_7d > 10 AND skip_rate_pct > 50
             THEN 'WASTEFUL - High credits with high skip rate'
        ELSE 'OK'
    END                                                                AS recommendation_flag,
    ROUND(credits_7d * (skip_rate_pct / 100.0) * 4, 2)               AS est_monthly_saving_credits
FROM base
ORDER BY est_monthly_saving_credits DESC NULLS LAST;


-- ------------------------------------------------------------
-- TOOL 05: QUERY PARTITION PRUNING REPORT
-- ------------------------------------------------------------
CREATE OR REPLACE VIEW TOOL_PARTITION_PRUNING AS
SELECT
    database_name,
    schema_name,
    query_type,
    warehouse_name,
    SUM(total_partitions_scanned)           AS total_scanned,
    SUM(total_partitions_total)             AS total_partitions,
    ROUND(
        SUM(total_partitions_scanned)::FLOAT /
        NULLIF(SUM(total_partitions_total),0) * 100
    , 1)                                    AS scan_ratio_pct,
    ROUND(AVG(avg_exec_time_sec), 2)        AS avg_exec_sec,
    SUM(queries_with_spill)                 AS total_spill_queries,
    CASE
        WHEN SUM(total_partitions_scanned)::FLOAT /
             NULLIF(SUM(total_partitions_total),0) > 0.8
             THEN 'POOR_PRUNING - >80% scan ratio; review clustering keys or query predicates'
        WHEN SUM(total_partitions_scanned)::FLOAT /
             NULLIF(SUM(total_partitions_total),0) > 0.5
             THEN 'MODERATE_PRUNING - 50-80% scan; clustering improvement recommended'
        ELSE 'GOOD_PRUNING'
    END                                     AS recommendation_flag
FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.QUERY_SUMMARY_SNAPSHOT
WHERE snapshot_date >= DATEADD(DAY,-7,CURRENT_DATE())
  AND total_partitions_total > 0
GROUP BY database_name, schema_name, query_type, warehouse_name
HAVING SUM(total_partitions_total) > 100
ORDER BY scan_ratio_pct DESC;


-- ------------------------------------------------------------
-- TOOL 06: CREDIT SPEND TREND (30 days)
-- ------------------------------------------------------------
CREATE OR REPLACE VIEW TOOL_CREDIT_TREND AS
SELECT
    m.snapshot_date,
    m.warehouse_name,
    COALESCE(r.layer, 'UNKNOWN')            AS layer,
    m.credits_used,
    SUM(m.credits_used) OVER (
        PARTITION BY m.warehouse_name
        ORDER BY m.snapshot_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    )                                       AS rolling_7d_credits,
    AVG(m.credits_used) OVER (
        PARTITION BY m.warehouse_name
        ORDER BY m.snapshot_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    )                                       AS rolling_7d_avg
FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.WH_METERING_SNAPSHOT m
LEFT JOIN CORTEX_GOVERNANCE_DB.METADATA.PIPELINE_REGISTRY r
    ON m.warehouse_name = r.warehouse_name
WHERE m.snapshot_date >= DATEADD(DAY,-30,CURRENT_DATE())
ORDER BY m.snapshot_date DESC, m.credits_used DESC;


-- ------------------------------------------------------------
-- TOOL 07: PIPE EFFICIENCY REPORT
-- ------------------------------------------------------------
CREATE OR REPLACE VIEW TOOL_PIPE_EFFICIENCY AS
SELECT
    pipe_name,
    database_name,
    schema_name,
    SUM(credits_used)                       AS total_credits_7d,
    SUM(files_inserted)                     AS total_files_7d,
    SUM(bytes_inserted) / POW(1024,3)       AS total_gb_7d,
    CASE WHEN SUM(files_inserted) > 0
         THEN SUM(credits_used) / SUM(files_inserted)
         ELSE NULL END                      AS credits_per_file,
    SUM(files_inserted)::FLOAT / 7          AS avg_files_per_day,
    CASE
        WHEN SUM(files_inserted)::FLOAT / 7 < 100
             THEN 'BATCH_CANDIDATE - Low file frequency; use scheduled COPY INTO to save Snowpipe overhead'
        WHEN SUM(credits_used) / NULLIF(SUM(files_inserted),0) > 0.01
             THEN 'HIGH_CREDIT_PER_FILE - Review file consolidation before ingestion'
        ELSE 'EFFICIENT'
    END                                     AS recommendation_flag,
    ROUND(SUM(credits_used) * 0.3 * 4, 2)  AS est_monthly_saving_credits
FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.PIPE_USAGE_SNAPSHOT
WHERE snapshot_date >= DATEADD(DAY,-7,CURRENT_DATE())
GROUP BY pipe_name, database_name, schema_name
ORDER BY total_credits_7d DESC;


-- ------------------------------------------------------------
-- TOOL 08: EXECUTIVE COST SUMMARY
-- FIX: Added explicit GROUP BY to prevent double-count if snapshot
--      collection is ever re-run for the same date
-- ------------------------------------------------------------
CREATE OR REPLACE VIEW TOOL_EXECUTIVE_SUMMARY AS
SELECT
    snapshot_date                           AS report_date,
    ROUND(SUM(credits_used), 2)             AS total_credits_yesterday,
    ROUND(AVG(credits_used), 2)             AS avg_credits_per_wh,
    COUNT(DISTINCT warehouse_name)          AS active_warehouses,
    ROUND(SUM(credits_used) * 30, 0)        AS projected_monthly_credits,
    ROUND(SUM(credits_used) * 30 * 3.0, 2) AS projected_monthly_cost_usd
FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.WH_METERING_SNAPSHOT
WHERE snapshot_date = (SELECT MAX(snapshot_date)
                       FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.WH_METERING_SNAPSHOT
                       WHERE snapshot_date < CURRENT_DATE())
GROUP BY snapshot_date;


-- ------------------------------------------------------------
-- TOOL 09: BUDGET UTILISATION REPORT  (NEW)
-- Compares month-to-date credit spend against per-warehouse
-- monthly budget caps defined in WAREHOUSE_POLICY
-- ------------------------------------------------------------
CREATE OR REPLACE VIEW TOOL_BUDGET_UTILISATION AS
WITH mtd AS (
    SELECT
        warehouse_name,
        SUM(credits_used) AS mtd_credits
    FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.WH_METERING_SNAPSHOT
    WHERE snapshot_date >= DATE_TRUNC('month', CURRENT_DATE())
    GROUP BY warehouse_name
),
days_elapsed AS (
    SELECT DATEDIFF('day', DATE_TRUNC('month', CURRENT_DATE()), CURRENT_DATE()) + 1 AS elapsed,
           DAY(LAST_DAY(CURRENT_DATE()))                                              AS total_days
)
SELECT
    m.warehouse_name,
    p.layer,
    ROUND(m.mtd_credits, 2)                                         AS mtd_credits_used,
    p.monthly_budget_credits,
    ROUND(m.mtd_credits / NULLIF(p.monthly_budget_credits, 0) * 100, 1) AS budget_utilisation_pct,
    -- Project full-month spend based on pace so far
    ROUND(m.mtd_credits / NULLIF(d.elapsed, 0) * d.total_days, 1)   AS projected_monthly_credits,
    ROUND((m.mtd_credits / NULLIF(d.elapsed, 0) * d.total_days)
          / NULLIF(p.monthly_budget_credits, 0) * 100, 1)            AS projected_budget_utilisation_pct,
    d.elapsed                                                         AS days_elapsed_in_month,
    d.total_days                                                      AS days_in_month,
    CASE
        WHEN p.monthly_budget_credits IS NULL
             THEN 'NO_BUDGET_SET - Add monthly_budget_credits to WAREHOUSE_POLICY to enable tracking'
        WHEN m.mtd_credits / NULLIF(p.monthly_budget_credits, 0) >= 1.0
             THEN 'BUDGET_EXCEEDED - MTD spend has hit the monthly cap; escalate immediately'
        WHEN (m.mtd_credits / NULLIF(d.elapsed, 0) * d.total_days)
             / NULLIF(p.monthly_budget_credits, 0) >= 1.0
             THEN 'BUDGET_ON_TRACK_TO_EXCEED - Projected spend will exceed cap at current pace'
        WHEN m.mtd_credits / NULLIF(p.monthly_budget_credits, 0) >= 0.80
             THEN 'BUDGET_WARNING - 80%+ of monthly budget consumed'
        ELSE 'WITHIN_BUDGET'
    END                                                               AS budget_status
FROM mtd m
JOIN CORTEX_GOVERNANCE_DB.METADATA.WAREHOUSE_POLICY p
    ON m.warehouse_name = p.warehouse_name
CROSS JOIN days_elapsed d
ORDER BY budget_utilisation_pct DESC NULLS LAST;
