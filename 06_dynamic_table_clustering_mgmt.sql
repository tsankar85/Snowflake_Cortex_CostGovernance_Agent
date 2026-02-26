-- ============================================================
-- MODULE 6: DYNAMIC TABLE & CLUSTERING MANAGEMENT
-- Snowflake Cortex Cost Governance Agent — Medallion Architecture
-- ============================================================
-- FIX LOG v2:
--   • DB name unified to CORTEX_GOVERNANCE_DB
--   • PIPELINE_REGISTRY references corrected to METADATA schema
--   • TASK chain: AFTER CORTEX_GOVERNANCE_DB.SNAPSHOTS.TASK_DAILY_SNAPSHOT
--   • SP_RECOMMEND procedures: CALL path uses CORTEX_GOVERNANCE_DB
--   • Added CREATE SCHEMA guards for SNAPSHOTS, AGENT, RECOMMENDATIONS
--   • Added SP_COLLECT_DT_DEFINITION procedure (table existed, proc was missing)
--   • AGENT_CONFIG MERGE: tool defs now consolidated in Module 5 TOOL_DEFINITIONS
--   • TOOL_DEFINITIONS_MODULE6 key retained for backward compatibility only
-- ============================================================

USE ROLE SYSADMIN;
USE DATABASE CORTEX_GOVERNANCE_DB;
USE WAREHOUSE COST_GOVERNANCE_WH;

CREATE SCHEMA IF NOT EXISTS CORTEX_GOVERNANCE_DB.SNAPSHOTS      DATA_RETENTION_TIME_IN_DAYS = 30;
CREATE SCHEMA IF NOT EXISTS CORTEX_GOVERNANCE_DB.AGENT           DATA_RETENTION_TIME_IN_DAYS = 7;
CREATE SCHEMA IF NOT EXISTS CORTEX_GOVERNANCE_DB.RECOMMENDATIONS DATA_RETENTION_TIME_IN_DAYS = 90;

-- ============================================================
-- MODULE 6: DYNAMIC TABLE & CLUSTERING MANAGEMENT
-- Snowflake Cortex Cost Agent - Medallion Architecture
-- ============================================================
-- Description: End-to-end monitoring, analysis, and optimization
-- of Dynamic Tables and Clustering across all medallion layers.
-- Covers:
--   6.1  Dynamic Table registry and refresh history snapshots
--   6.2  Clustering state snapshots
--   6.3  Analytical views (TOOL_DYNAMIC_TABLE, TOOL_CLUSTERING)
--   6.4  Recommendation stored procedures for both domains
--   6.5  Autonomous remediation procedures (safe-gated)
--   6.6  Agent tool integration — registers new tools in AGENT_CONFIG
--   6.7  Scheduled maintenance tasks
-- ============================================================


-- ============================================================
-- SECTION 6.1 — DYNAMIC TABLE SNAPSHOT TABLES
-- ============================================================

-- ------------------------------------------------------------
-- 6.1.1  Dynamic Table refresh history (daily aggregated)
-- ------------------------------------------------------------
CREATE OR REPLACE TABLE DT_REFRESH_SNAPSHOT (
    snapshot_date                DATE          NOT NULL,
    database_name                VARCHAR(255)  NOT NULL,
    schema_name                  VARCHAR(255)  NOT NULL,
    table_name                   VARCHAR(255)  NOT NULL,

    -- Refresh volume
    total_refreshes              NUMBER,
    successful_refreshes         NUMBER,
    failed_refreshes             NUMBER,
    skipped_refreshes            NUMBER,

    -- Timing
    avg_refresh_duration_sec     FLOAT,
    p95_refresh_duration_sec     FLOAT,
    min_refresh_duration_sec     FLOAT,
    max_refresh_duration_sec     FLOAT,

    -- Cost
    credits_used                 FLOAT,
    avg_credits_per_refresh      FLOAT,

    -- Lag metrics (seconds)
    avg_lag_behind_target_sec    FLOAT,        -- actual lag vs configured target lag
    max_lag_behind_target_sec    FLOAT,
    configured_target_lag_sec    NUMBER,

    -- Data volume
    avg_rows_produced            NUMBER,
    avg_bytes_produced           NUMBER,

    PRIMARY KEY (snapshot_date, database_name, schema_name, table_name)
);

-- ------------------------------------------------------------
-- 6.1.2  Dynamic Table definition snapshot
-- Point-in-time config snapshot (refresh frequency, dependencies)
-- ------------------------------------------------------------
CREATE OR REPLACE TABLE DT_DEFINITION_SNAPSHOT (
    snapshot_date                DATE          NOT NULL,
    database_name                VARCHAR(255)  NOT NULL,
    schema_name                  VARCHAR(255)  NOT NULL,
    table_name                   VARCHAR(255)  NOT NULL,
    target_lag_sec               NUMBER,
    warehouse_name               VARCHAR(255),
    refresh_mode                 VARCHAR(50),  -- INCREMENTAL | FULL
    scheduling_state             VARCHAR(50),  -- RUNNING | SUSPENDED | FAILED
    data_timestamp               TIMESTAMP_NTZ,
    rows                         NUMBER,
    bytes                        NUMBER,
    upstream_tables              VARIANT,      -- JSON array of upstream dependencies
    downstream_tables            VARIANT,      -- JSON array of downstream dependents
    PRIMARY KEY (snapshot_date, database_name, schema_name, table_name)
);

-- ============================================================
-- SECTION 6.2 — CLUSTERING STATE SNAPSHOT TABLES
-- ============================================================

-- ------------------------------------------------------------
-- 6.2.1  Clustering information snapshot
-- Captures SYSTEM$CLUSTERING_INFORMATION output per table
-- ------------------------------------------------------------
CREATE OR REPLACE TABLE CLUSTERING_STATE_SNAPSHOT (
    snapshot_date                DATE          NOT NULL,
    database_name                VARCHAR(255)  NOT NULL,
    schema_name                  VARCHAR(255)  NOT NULL,
    table_name                   VARCHAR(255)  NOT NULL,

    -- Clustering keys
    cluster_by_keys              VARCHAR(1000),
    is_auto_clustered            BOOLEAN,

    -- Health metrics from SYSTEM$CLUSTERING_INFORMATION
    average_overlaps             FLOAT,
    average_depth                FLOAT,
    total_partition_count        NUMBER,
    total_constant_partition_count NUMBER,    -- partitions fully pruned by key
    clustering_score             FLOAT,       -- 0-1, higher is better

    -- Cost
    auto_clustering_credits_7d   FLOAT,

    -- Table size context
    active_bytes                 NUMBER,
    row_count                    NUMBER,
    dml_ops_7d                   NUMBER,      -- estimated DML volume in last 7 days

    PRIMARY KEY (snapshot_date, database_name, schema_name, table_name)
);

-- ------------------------------------------------------------
-- 6.2.2  Auto-clustering credit history
-- Already partially in 02_snapshot but extended here for detail
-- ------------------------------------------------------------
CREATE OR REPLACE TABLE AUTO_CLUSTERING_DETAIL_SNAPSHOT (
    snapshot_date                DATE          NOT NULL,
    database_name                VARCHAR(255)  NOT NULL,
    schema_name                  VARCHAR(255)  NOT NULL,
    table_name                   VARCHAR(255)  NOT NULL,
    credits_used                 FLOAT,
    num_bytes_reclustered        NUMBER,
    num_rows_reclustered         NUMBER,
    num_files_reclustered        NUMBER,
    credit_per_gb_reclustered    FLOAT,
    PRIMARY KEY (snapshot_date, database_name, schema_name, table_name)
);

-- ============================================================
-- SECTION 6.3 — COLLECTION STORED PROCEDURES
-- ============================================================

-- ------------------------------------------------------------
-- 6.3.1  Collect Dynamic Table refresh history
-- ------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_COLLECT_DT_REFRESH(snap_date DATE)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
BEGIN
    MERGE INTO CORTEX_GOVERNANCE_DB.SNAPSHOTS.DT_REFRESH_SNAPSHOT t
    USING (
        SELECT
            :snap_date                                                  AS snapshot_date,
            database_name,
            schema_name,
            name                                                        AS table_name,
            COUNT(*)                                                    AS total_refreshes,
            SUM(CASE WHEN state = 'SUCCEEDED' THEN 1 ELSE 0 END)       AS successful_refreshes,
            SUM(CASE WHEN state = 'FAILED'    THEN 1 ELSE 0 END)       AS failed_refreshes,
            SUM(CASE WHEN state = 'SKIPPED'   THEN 1 ELSE 0 END)       AS skipped_refreshes,
            AVG(DATEDIFF('second', refresh_start_time, refresh_end_time))
                                                                        AS avg_refresh_duration_sec,
            PERCENTILE_CONT(0.95) WITHIN GROUP
                (ORDER BY DATEDIFF('second', refresh_start_time, refresh_end_time))
                                                                        AS p95_refresh_duration_sec,
            MIN(DATEDIFF('second', refresh_start_time, refresh_end_time))
                                                                        AS min_refresh_duration_sec,
            MAX(DATEDIFF('second', refresh_start_time, refresh_end_time))
                                                                        AS max_refresh_duration_sec,
            SUM(credits_used)                                           AS credits_used,
            AVG(credits_used)                                           AS avg_credits_per_refresh,
            -- Lag: difference between data_timestamp and refresh completion
            AVG(DATEDIFF('second', data_timestamp, refresh_end_time))  AS avg_lag_behind_target_sec,
            MAX(DATEDIFF('second', data_timestamp, refresh_end_time))  AS max_lag_behind_target_sec,
            NULL::NUMBER                                                AS configured_target_lag_sec,  -- joined from DYNAMIC_TABLES
            AVG(rows_produced)                                          AS avg_rows_produced,
            AVG(bytes_produced)                                         AS avg_bytes_produced
        FROM SNOWFLAKE.ACCOUNT_USAGE.DYNAMIC_TABLE_REFRESH_HISTORY
        WHERE DATE(refresh_start_time) = :snap_date
        GROUP BY database_name, schema_name, name
    ) s
    ON  t.snapshot_date   = s.snapshot_date
    AND t.database_name   = s.database_name
    AND t.schema_name     = s.schema_name
    AND t.table_name      = s.table_name
    WHEN MATCHED THEN UPDATE SET
        total_refreshes           = s.total_refreshes,
        successful_refreshes      = s.successful_refreshes,
        failed_refreshes          = s.failed_refreshes,
        skipped_refreshes         = s.skipped_refreshes,
        avg_refresh_duration_sec  = s.avg_refresh_duration_sec,
        p95_refresh_duration_sec  = s.p95_refresh_duration_sec,
        credits_used              = s.credits_used,
        avg_credits_per_refresh   = s.avg_credits_per_refresh,
        avg_lag_behind_target_sec = s.avg_lag_behind_target_sec,
        max_lag_behind_target_sec = s.max_lag_behind_target_sec,
        avg_rows_produced         = s.avg_rows_produced,
        avg_bytes_produced        = s.avg_bytes_produced
    WHEN NOT MATCHED THEN INSERT VALUES (
        s.snapshot_date, s.database_name, s.schema_name, s.table_name,
        s.total_refreshes, s.successful_refreshes, s.failed_refreshes, s.skipped_refreshes,
        s.avg_refresh_duration_sec, s.p95_refresh_duration_sec,
        s.min_refresh_duration_sec, s.max_refresh_duration_sec,
        s.credits_used, s.avg_credits_per_refresh,
        s.avg_lag_behind_target_sec, s.max_lag_behind_target_sec,
        s.configured_target_lag_sec,
        s.avg_rows_produced, s.avg_bytes_produced
    );
    RETURN 'DT_REFRESH snapshot complete for ' || :snap_date::VARCHAR;
END;
$$;

-- ------------------------------------------------------------
-- 6.3.2  Collect Auto-Clustering detail
-- ------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_COLLECT_CLUSTERING_DETAIL(snap_date DATE)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
BEGIN
    MERGE INTO CORTEX_GOVERNANCE_DB.SNAPSHOTS.AUTO_CLUSTERING_DETAIL_SNAPSHOT t
    USING (
        SELECT
            :snap_date                                                  AS snapshot_date,
            database_name,
            schema_name,
            table_name,
            SUM(credits_used)                                           AS credits_used,
            SUM(num_bytes_reclustered)                                  AS num_bytes_reclustered,
            SUM(num_rows_reclustered)                                   AS num_rows_reclustered,
            SUM(num_files_reclustered)                                  AS num_files_reclustered,
            CASE WHEN SUM(num_bytes_reclustered) > 0
                 THEN SUM(credits_used) / (SUM(num_bytes_reclustered) / POW(1024,3))
                 ELSE NULL END                                          AS credit_per_gb_reclustered
        FROM SNOWFLAKE.ACCOUNT_USAGE.AUTOMATIC_CLUSTERING_HISTORY
        WHERE DATE(start_time) = :snap_date
        GROUP BY database_name, schema_name, table_name
    ) s
    ON  t.snapshot_date = s.snapshot_date
    AND t.database_name = s.database_name
    AND t.schema_name   = s.schema_name
    AND t.table_name    = s.table_name
    WHEN MATCHED THEN UPDATE SET
        credits_used             = s.credits_used,
        num_bytes_reclustered    = s.num_bytes_reclustered,
        num_rows_reclustered     = s.num_rows_reclustered,
        num_files_reclustered    = s.num_files_reclustered,
        credit_per_gb_reclustered = s.credit_per_gb_reclustered
    WHEN NOT MATCHED THEN INSERT VALUES (
        s.snapshot_date, s.database_name, s.schema_name, s.table_name,
        s.credits_used, s.num_bytes_reclustered, s.num_rows_reclustered,
        s.num_files_reclustered, s.credit_per_gb_reclustered
    );
    RETURN 'CLUSTERING_DETAIL snapshot complete for ' || :snap_date::VARCHAR;
END;
$$;

-- ------------------------------------------------------------
-- 6.3.3  Collect Dynamic Table definition snapshot  (NEW - was missing)
-- Captures current DT config: target_lag, refresh_mode, scheduling_state
-- ------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_COLLECT_DT_DEFINITION(snap_date DATE)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
BEGIN
    ALTER SESSION SET QUERY_TAG = 'CORTEX_GOVERNANCE_AGENT:SP_COLLECT_DT_DEFINITION';
    MERGE INTO CORTEX_GOVERNANCE_DB.SNAPSHOTS.DT_DEFINITION_SNAPSHOT t
    USING (
        SELECT
            :snap_date                                                  AS snapshot_date,
            database_name,
            schema_name,
            name                                                        AS table_name,
            -- target_lag is a string like '1 minute' or 'DOWNSTREAM'
            CASE
                WHEN target_lag = 'DOWNSTREAM' THEN NULL
                ELSE TRY_TO_NUMBER(SPLIT_PART(target_lag, ' ', 1))
                     * CASE SPLIT_PART(LOWER(target_lag), ' ', 2)
                           WHEN 'second'  THEN 1
                           WHEN 'seconds' THEN 1
                           WHEN 'minute'  THEN 60
                           WHEN 'minutes' THEN 60
                           WHEN 'hour'    THEN 3600
                           WHEN 'hours'   THEN 3600
                           ELSE 60 END
            END                                                         AS target_lag_sec,
            warehouse_name,
            refresh_mode,
            scheduling_state,
            data_timestamp,
            rows,
            bytes,
            NULL::VARIANT                                               AS upstream_tables,
            NULL::VARIANT                                               AS downstream_tables
        FROM SNOWFLAKE.ACCOUNT_USAGE.DYNAMIC_TABLES
        WHERE deleted IS NULL
    ) s
    ON  t.snapshot_date = s.snapshot_date
    AND t.database_name = s.database_name
    AND t.schema_name   = s.schema_name
    AND t.table_name    = s.table_name
    WHEN MATCHED THEN UPDATE SET
        target_lag_sec   = s.target_lag_sec,
        refresh_mode     = s.refresh_mode,
        scheduling_state = s.scheduling_state,
        data_timestamp   = s.data_timestamp,
        rows             = s.rows,
        bytes            = s.bytes
    WHEN NOT MATCHED THEN INSERT VALUES (
        s.snapshot_date, s.database_name, s.schema_name, s.table_name,
        s.target_lag_sec, s.warehouse_name, s.refresh_mode, s.scheduling_state,
        s.data_timestamp, s.rows, s.bytes,
        s.upstream_tables, s.downstream_tables
    );
    RETURN 'DT_DEFINITION snapshot complete for ' || :snap_date::VARCHAR;
END;
$$;


-- ============================================================
-- SECTION 6.4 — ANALYTICAL TOOL VIEWS
-- ============================================================

-- ------------------------------------------------------------
-- TOOL 09: DYNAMIC TABLE EFFICIENCY REPORT
-- Identifies over-refreshed, high-cost, or consistently
-- failing dynamic tables
-- ------------------------------------------------------------
CREATE OR REPLACE VIEW TOOL_DYNAMIC_TABLE_EFFICIENCY AS
WITH refresh_7d AS (
    SELECT
        database_name,
        schema_name,
        table_name,
        SUM(total_refreshes)                                        AS total_refreshes_7d,
        SUM(successful_refreshes)                                   AS successful_7d,
        SUM(failed_refreshes)                                       AS failed_7d,
        SUM(skipped_refreshes)                                      AS skipped_7d,
        AVG(avg_refresh_duration_sec)                               AS avg_duration_sec,
        AVG(p95_refresh_duration_sec)                               AS p95_duration_sec,
        SUM(credits_used)                                           AS total_credits_7d,
        AVG(avg_credits_per_refresh)                                AS avg_credits_per_refresh,
        AVG(avg_lag_behind_target_sec)                              AS avg_lag_sec,
        MAX(max_lag_behind_target_sec)                              AS max_lag_sec,
        SUM(avg_rows_produced)                                      AS total_rows_7d
    FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.DT_REFRESH_SNAPSHOT
    WHERE snapshot_date >= DATEADD(DAY, -7, CURRENT_DATE())
    GROUP BY database_name, schema_name, table_name
),
registry AS (
    SELECT database_name, schema_name, object_name AS table_name, layer, criticality, expected_refresh_min
    FROM CORTEX_GOVERNANCE_DB.METADATA.PIPELINE_REGISTRY
    WHERE object_type = 'DYNAMIC_TABLE'
)
SELECT
    r7.database_name,
    r7.schema_name,
    r7.table_name,
    COALESCE(reg.layer, 'UNKNOWN')                                  AS layer,
    COALESCE(reg.criticality, 'MEDIUM')                             AS criticality,
    r7.total_refreshes_7d,
    r7.successful_7d,
    r7.failed_7d,
    r7.skipped_7d,
    ROUND(r7.failed_7d::FLOAT   / NULLIF(r7.total_refreshes_7d,0) * 100, 1) AS fail_rate_pct,
    ROUND(r7.skipped_7d::FLOAT  / NULLIF(r7.total_refreshes_7d,0) * 100, 1) AS skip_rate_pct,
    ROUND(r7.avg_duration_sec, 1)                                   AS avg_duration_sec,
    ROUND(r7.p95_duration_sec, 1)                                   AS p95_duration_sec,
    ROUND(r7.total_credits_7d, 4)                                   AS total_credits_7d,
    ROUND(r7.avg_credits_per_refresh, 6)                            AS avg_credits_per_refresh,
    ROUND(r7.avg_lag_sec / 60.0, 1)                                 AS avg_lag_min,
    ROUND(r7.max_lag_sec / 60.0, 1)                                 AS max_lag_min,
    reg.expected_refresh_min,

    -- Recommendation logic
    CASE
        WHEN r7.fail_rate_pct > 30
             THEN 'HIGH_FAILURE - >30% refresh failures; investigate definition or upstream dependency'
        WHEN r7.skip_rate_pct > 60
             THEN 'OVER_REFRESHED - >60% skips; increase target lag to match actual query latency needs'
        WHEN r7.total_credits_7d > 20 AND r7.avg_rows_produced < 1000
             THEN 'LOW_ROI - High credit cost but low row output; consider converting to a scheduled Task'
        WHEN r7.avg_lag_sec > COALESCE(reg.expected_refresh_min, 60) * 60 * 2
             THEN 'LAG_BREACH - Consistently exceeding target lag; upsize warehouse or simplify definition'
        WHEN r7.total_credits_7d > 50
             THEN 'HIGH_COST - Top credit consumer; review refresh frequency and downstream consumption'
        ELSE 'HEALTHY'
    END                                                             AS recommendation_flag,

    -- Conservative savings estimate: 30% reduction via target lag tuning
    ROUND(r7.total_credits_7d * 0.3 * 4, 2)                       AS est_monthly_saving_credits,

    -- Remediation hint
    CASE
        WHEN r7.skip_rate_pct > 60
             THEN 'ALTER DYNAMIC TABLE ' || r7.database_name || '.' || r7.schema_name || '.' || r7.table_name
                  || ' SET TARGET LAG = ''' || CEIL(r7.avg_lag_sec * 2)::VARCHAR || ' seconds'';'
        WHEN r7.fail_rate_pct > 30
             THEN 'SHOW DYNAMIC TABLES LIKE ''' || r7.table_name || '''; -- then inspect REFRESH_MODE and upstream objects'
        ELSE NULL
    END                                                             AS remediation_sql_hint

FROM refresh_7d r7
LEFT JOIN registry reg
    ON  r7.database_name = reg.database_name
    AND r7.schema_name   = reg.schema_name
    AND r7.table_name    = reg.table_name
ORDER BY r7.total_credits_7d DESC NULLS LAST;


-- ------------------------------------------------------------
-- TOOL 10: CLUSTERING EFFECTIVENESS REPORT
-- Identifies tables where auto-clustering spend is unjustified,
-- clustering keys are suboptimal, or clustering is absent but needed
-- ------------------------------------------------------------
CREATE OR REPLACE VIEW TOOL_CLUSTERING_EFFECTIVENESS AS
WITH cluster_7d AS (
    SELECT
        database_name,
        schema_name,
        table_name,
        SUM(credits_used)                                           AS clustering_credits_7d,
        SUM(num_bytes_reclustered) / POW(1024,3)                   AS gb_reclustered_7d,
        SUM(num_rows_reclustered)                                   AS rows_reclustered_7d,
        AVG(credit_per_gb_reclustered)                             AS avg_credit_per_gb
    FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.AUTO_CLUSTERING_DETAIL_SNAPSHOT
    WHERE snapshot_date >= DATEADD(DAY, -7, CURRENT_DATE())
    GROUP BY database_name, schema_name, table_name
),
storage AS (
    SELECT table_catalog AS database_name, table_schema AS schema_name, table_name,
           active_bytes / POW(1024,3)  AS active_gb,
           active_bytes / POW(1024,3) * 23 AS monthly_storage_usd  -- ~$23/TB/mo
    FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.STORAGE_SNAPSHOT
    WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.STORAGE_SNAPSHOT)
),
scan AS (
    SELECT database_name, schema_name,
           AVG(avg_scan_ratio)         AS avg_scan_ratio,
           SUM(total_queries)          AS total_queries_7d,
           SUM(queries_with_spill)     AS total_spill_queries
    FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.QUERY_SUMMARY_SNAPSHOT
    WHERE snapshot_date >= DATEADD(DAY, -7, CURRENT_DATE())
    GROUP BY database_name, schema_name
),
registry AS (
    SELECT database_name, schema_name, object_name AS table_name, layer
    FROM CORTEX_GOVERNANCE_DB.METADATA.PIPELINE_REGISTRY
)
SELECT
    c.database_name,
    c.schema_name,
    c.table_name,
    COALESCE(reg.layer, 'UNKNOWN')                                  AS layer,
    ROUND(c.clustering_credits_7d, 3)                               AS clustering_credits_7d,
    ROUND(c.gb_reclustered_7d, 2)                                   AS gb_reclustered_7d,
    ROUND(c.rows_reclustered_7d, 0)                                 AS rows_reclustered_7d,
    ROUND(c.avg_credit_per_gb, 4)                                   AS avg_credit_per_gb,
    ROUND(s.active_gb, 2)                                           AS table_active_gb,
    ROUND(sc.avg_scan_ratio * 100, 1)                               AS schema_avg_scan_pct,
    sc.total_queries_7d,

    -- Efficiency ratio: clustering spend vs. table size
    ROUND(c.clustering_credits_7d / NULLIF(s.active_gb, 0), 4)    AS credits_per_active_gb,

    -- Recommendation logic
    CASE
        WHEN c.clustering_credits_7d > 10
             AND sc.avg_scan_ratio < 0.3
             THEN 'CLUSTERING_WASTE - High clustering credits but good pruning already achieved; consider disabling auto-cluster'
        WHEN c.clustering_credits_7d > 20
             AND c.gb_reclustered_7d > s.active_gb * 0.5
             THEN 'VOLATILE_TABLE - DML reclustering >50% of table weekly; clustering key may not match DML pattern'
        WHEN c.avg_credit_per_gb > 2.0
             THEN 'INEFFICIENT_KEY - High credit/GB ratio; review clustering key column selectivity and ordering'
        WHEN c.clustering_credits_7d > 5
             AND reg.layer = 'BRONZE'
             THEN 'BRONZE_CLUSTERING - Auto-clustering on raw Bronze table is rarely justified; disable and cluster Silver instead'
        WHEN sc.avg_scan_ratio > 0.7
             AND c.clustering_credits_7d = 0
             AND s.active_gb > 5
             THEN 'MISSING_CLUSTERING - High scan ratio on large table with no clustering; evaluate clustering key candidates'
        ELSE 'OPTIMAL'
    END                                                             AS recommendation_flag,

    -- Estimated monthly saving if auto-clustering disabled or key fixed
    ROUND(
        CASE
            WHEN c.clustering_credits_7d > 10 AND sc.avg_scan_ratio < 0.3
                 THEN c.clustering_credits_7d * 4                  -- full saving: disable clustering
            WHEN c.avg_credit_per_gb > 2.0
                 THEN c.clustering_credits_7d * 0.5 * 4            -- 50% saving: better key
            ELSE 0
        END
    , 2)                                                            AS est_monthly_saving_credits,

    -- Remediation SQL hint
    CASE
        WHEN c.clustering_credits_7d > 10 AND sc.avg_scan_ratio < 0.3
             THEN 'ALTER TABLE ' || c.database_name || '.' || c.schema_name || '.' || c.table_name
                  || ' SUSPEND RECLUSTER;'
        WHEN c.clustering_credits_7d > 5 AND reg.layer = 'BRONZE'
             THEN 'ALTER TABLE ' || c.database_name || '.' || c.schema_name || '.' || c.table_name
                  || ' SUSPEND RECLUSTER;  -- Re-evaluate at Silver layer'
        ELSE NULL
    END                                                             AS remediation_sql_hint

FROM cluster_7d c
LEFT JOIN storage  s   ON c.database_name = s.database_name AND c.schema_name = s.schema_name AND c.table_name = s.table_name
LEFT JOIN scan     sc  ON c.database_name = sc.database_name AND c.schema_name = sc.schema_name
LEFT JOIN registry reg ON c.database_name = reg.database_name AND c.schema_name = reg.schema_name AND c.table_name = reg.table_name
ORDER BY c.clustering_credits_7d DESC NULLS LAST;


-- ------------------------------------------------------------
-- TOOL 11: DYNAMIC TABLE DEPENDENCY CHAIN COST MAP
-- Surfaces expensive multi-hop DT chains where intermediate
-- nodes could be collapsed or eliminated
-- ------------------------------------------------------------
CREATE OR REPLACE VIEW TOOL_DT_DEPENDENCY_COST AS
WITH dt_costs AS (
    SELECT
        d.database_name,
        d.schema_name,
        d.table_name,
        SUM(d.credits_used)                                         AS total_credits_7d,
        COUNT(DISTINCT d.snapshot_date)                             AS days_active,
        MIN(d.avg_refresh_duration_sec)                             AS min_refresh_sec,
        MAX(d.avg_refresh_duration_sec)                             AS max_refresh_sec
    FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.DT_REFRESH_SNAPSHOT d
    WHERE d.snapshot_date >= DATEADD(DAY, -7, CURRENT_DATE())
    GROUP BY d.database_name, d.schema_name, d.table_name
),
reg AS (
    SELECT database_name, schema_name, object_name AS table_name, layer, criticality
    FROM CORTEX_GOVERNANCE_DB.METADATA.PIPELINE_REGISTRY
    WHERE object_type = 'DYNAMIC_TABLE'
)
SELECT
    c.database_name,
    c.schema_name,
    c.table_name,
    COALESCE(r.layer, 'UNKNOWN')                                    AS layer,
    COALESCE(r.criticality, 'MEDIUM')                               AS criticality,
    ROUND(c.total_credits_7d, 4)                                    AS credits_7d,
    ROUND(c.total_credits_7d * 4, 2)                               AS projected_monthly_credits,
    c.days_active                                                   AS days_refreshed_of_7,
    ROUND(c.min_refresh_sec, 1)                                     AS min_refresh_sec,
    ROUND(c.max_refresh_sec, 1)                                     AS max_refresh_sec,
    -- Flag tables that refresh but produce little downstream value
    CASE
        WHEN c.days_active < 3
             THEN 'INTERMITTENT - Refreshing fewer than 3 days in past week; check scheduling_state'
        WHEN c.total_credits_7d > 30
             THEN 'EXPENSIVE_NODE - Top cost node; review whether downstream consumers justify frequency'
        ELSE 'NORMAL'
    END                                                             AS cost_flag
FROM dt_costs c
LEFT JOIN reg r
    ON c.database_name = r.database_name
    AND c.schema_name   = r.schema_name
    AND c.table_name    = r.table_name
ORDER BY c.total_credits_7d DESC NULLS LAST;


-- ============================================================
-- SECTION 6.5 — RECOMMENDATION STORED PROCEDURES
-- ============================================================

-- ------------------------------------------------------------
-- 6.5.1  Generate Dynamic Table recommendations
-- Reads TOOL_DYNAMIC_TABLE_EFFICIENCY and writes to
-- COST_RECOMMENDATIONS via SP_UPSERT_RECOMMENDATION
-- ------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_RECOMMEND_DYNAMIC_TABLES(p_agent_run_id VARCHAR)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    rec_count  NUMBER DEFAULT 0;
    result     VARIANT;
BEGIN
    -- Iterate over all non-healthy dynamic tables
    FOR rec IN (
        SELECT
            database_name,
            schema_name,
            table_name,
            layer,
            recommendation_flag,
            fail_rate_pct,
            skip_rate_pct,
            total_credits_7d,
            avg_lag_min,
            est_monthly_saving_credits,
            remediation_sql_hint
        FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_DYNAMIC_TABLE_EFFICIENCY
        WHERE recommendation_flag != 'HEALTHY'
          AND est_monthly_saving_credits > 0
        ORDER BY est_monthly_saving_credits DESC
        LIMIT 25
    ) DO
        LET severity VARCHAR := CASE
            WHEN rec.est_monthly_saving_credits > 50 THEN 'HIGH'
            WHEN rec.est_monthly_saving_credits > 20 THEN 'MEDIUM'
            ELSE 'LOW'
        END;

        LET title VARCHAR := 'Dynamic Table: ' || rec.recommendation_flag;
        LET obj   VARCHAR := rec.database_name || '.' || rec.schema_name || '.' || rec.table_name;

        LET desc  VARCHAR :=
            'Dynamic table ' || :obj || ' (layer: ' || rec.layer || ') '
            || 'consumed ' || rec.total_credits_7d::VARCHAR || ' credits over 7 days. '
            || 'Fail rate: ' || rec.fail_rate_pct::VARCHAR || '%. '
            || 'Skip rate: ' || rec.skip_rate_pct::VARCHAR || '%. '
            || 'Average lag: ' || rec.avg_lag_min::VARCHAR || ' min. '
            || 'Finding: ' || rec.recommendation_flag;

        LET action VARCHAR := COALESCE(rec.remediation_sql_hint,
            'Review dynamic table definition and adjust TARGET LAG parameter to match '
            || 'actual downstream query latency requirements.');

        LET is_auto BOOLEAN := (
            rec.recommendation_flag ILIKE '%OVER_REFRESHED%'
            AND rec.est_monthly_saving_credits < 30
        );

        CALL CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.SP_UPSERT_RECOMMENDATION(
            rec.layer,
            'DYNAMIC_TABLE',
            :severity,
            'DYNAMIC_TABLE',
            rec.database_name,
            rec.schema_name,
            rec.table_name,
            :title,
            :desc,
            :action,
            PARSE_JSON('{"tool":"TOOL_DYNAMIC_TABLE_EFFICIENCY","skip_rate":' || rec.skip_rate_pct::VARCHAR || ',"fail_rate":' || rec.fail_rate_pct::VARCHAR || '}'),
            rec.est_monthly_saving_credits,
            rec.est_monthly_saving_credits * 3.0,   -- $3/credit estimate
            'LOW',
            CASE WHEN rec.fail_rate_pct > 30 THEN 'MEDIUM' ELSE 'LOW' END,
            :is_auto,
            :p_agent_run_id
        );
        rec_count := rec_count + 1;
    END FOR;

    SELECT OBJECT_CONSTRUCT('recommendations_created', :rec_count, 'domain', 'DYNAMIC_TABLE') INTO :result;
    RETURN result;
END;
$$;

-- ------------------------------------------------------------
-- 6.5.2  Generate Clustering recommendations
-- ------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_RECOMMEND_CLUSTERING(p_agent_run_id VARCHAR)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    rec_count NUMBER DEFAULT 0;
    result    VARIANT;
BEGIN
    FOR rec IN (
        SELECT
            database_name,
            schema_name,
            table_name,
            layer,
            recommendation_flag,
            clustering_credits_7d,
            gb_reclustered_7d,
            avg_credit_per_gb,
            schema_avg_scan_pct,
            est_monthly_saving_credits,
            remediation_sql_hint
        FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CLUSTERING_EFFECTIVENESS
        WHERE recommendation_flag != 'OPTIMAL'
          AND est_monthly_saving_credits > 0
        ORDER BY est_monthly_saving_credits DESC
        LIMIT 25
    ) DO
        LET severity VARCHAR := CASE
            WHEN rec.est_monthly_saving_credits > 40 THEN 'HIGH'
            WHEN rec.est_monthly_saving_credits > 15 THEN 'MEDIUM'
            ELSE 'LOW'
        END;

        LET obj VARCHAR := rec.database_name || '.' || rec.schema_name || '.' || rec.table_name;

        LET desc VARCHAR :=
            'Table ' || :obj || ' (layer: ' || rec.layer || ') '
            || 'spent ' || rec.clustering_credits_7d::VARCHAR || ' credits on auto-clustering in 7 days, '
            || 'reclustering ' || rec.gb_reclustered_7d::VARCHAR || ' GB at '
            || rec.avg_credit_per_gb::VARCHAR || ' credits/GB. '
            || 'Schema average scan ratio: ' || rec.schema_avg_scan_pct::VARCHAR || '%. '
            || 'Finding: ' || rec.recommendation_flag;

        LET action VARCHAR := COALESCE(rec.remediation_sql_hint,
            'Run SYSTEM$CLUSTERING_INFORMATION(''' || :obj || ''') to assess depth and overlap. '
            || 'Review clustering key column selection based on most common WHERE clause predicates.');

        -- Only auto-apply SUSPEND RECLUSTER on Bronze tables (lowest risk)
        LET is_auto BOOLEAN := (
            rec.recommendation_flag ILIKE '%BRONZE_CLUSTERING%'
            AND rec.est_monthly_saving_credits < 20
        );

        CALL CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.SP_UPSERT_RECOMMENDATION(
            rec.layer,
            'CLUSTERING',
            :severity,
            'TABLE',
            rec.database_name,
            rec.schema_name,
            rec.table_name,
            'Clustering: ' || rec.recommendation_flag,
            :desc,
            :action,
            PARSE_JSON('{"tool":"TOOL_CLUSTERING_EFFECTIVENESS","credits_7d":' || rec.clustering_credits_7d::VARCHAR || ',"avg_credit_per_gb":' || rec.avg_credit_per_gb::VARCHAR || '}'),
            rec.est_monthly_saving_credits,
            rec.est_monthly_saving_credits * 3.0,
            'LOW',
            CASE WHEN rec.recommendation_flag ILIKE '%VOLATILE%' THEN 'MEDIUM' ELSE 'LOW' END,
            :is_auto,
            :p_agent_run_id
        );
        rec_count := rec_count + 1;
    END FOR;

    SELECT OBJECT_CONSTRUCT('recommendations_created', :rec_count, 'domain', 'CLUSTERING') INTO :result;
    RETURN result;
END;
$$;


-- ============================================================
-- SECTION 6.6 — AUTONOMOUS REMEDIATION HELPERS
-- ============================================================

-- ------------------------------------------------------------
-- 6.6.1  Suspend auto-clustering on a single table (reversible)
-- Called by SP_APPLY_ACTION; logged in AGENT_AUDIT_LOG
-- ------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_SUSPEND_CLUSTERING(
    p_database   VARCHAR,
    p_schema     VARCHAR,
    p_table      VARCHAR,
    p_agent_run_id VARCHAR
)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    action_sql VARCHAR;
    result     VARIANT;
BEGIN
    action_sql := 'ALTER TABLE ' || :p_database || '.' || :p_schema || '.' || :p_table
                  || ' SUSPEND RECLUSTER';

    EXECUTE IMMEDIATE :action_sql;

    INSERT INTO CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.AGENT_AUDIT_LOG
        (agent_run_id, event_type, tool_name, action_sql, actor, is_autonomous, action_result)
    VALUES (:p_agent_run_id, 'ACTION_APPLIED', 'SP_SUSPEND_CLUSTERING',
            :action_sql, 'CORTEX_AGENT', TRUE, 'SUCCESS');

    SELECT OBJECT_CONSTRUCT('success', TRUE, 'action', :action_sql) INTO :result;
    RETURN result;
EXCEPTION WHEN OTHER THEN
    INSERT INTO CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.AGENT_AUDIT_LOG
        (agent_run_id, event_type, tool_name, action_sql, actor, is_autonomous, action_result, error_message)
    VALUES (:p_agent_run_id, 'ACTION_FAILED', 'SP_SUSPEND_CLUSTERING',
            :action_sql, 'CORTEX_AGENT', TRUE, 'FAILED', SQLERRM);
    SELECT OBJECT_CONSTRUCT('success', FALSE, 'error', SQLERRM) INTO :result;
    RETURN result;
END;
$$;

-- ------------------------------------------------------------
-- 6.6.2  Alter Dynamic Table target lag (reversible)
-- ------------------------------------------------------------
CREATE OR REPLACE PROCEDURE SP_ALTER_DT_TARGET_LAG(
    p_database      VARCHAR,
    p_schema        VARCHAR,
    p_table         VARCHAR,
    p_new_lag_sec   NUMBER,
    p_agent_run_id  VARCHAR
)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    action_sql VARCHAR;
    result     VARIANT;
    old_lag    VARCHAR;
BEGIN
    -- Capture current lag for before_state
    old_lag := (
        SELECT target_lag
        FROM SNOWFLAKE.ACCOUNT_USAGE.DYNAMIC_TABLES
        WHERE database_name = :p_database
          AND schema_name   = :p_schema
          AND name          = :p_table
        LIMIT 1
    );

    action_sql := 'ALTER DYNAMIC TABLE '
                  || :p_database || '.' || :p_schema || '.' || :p_table
                  || ' SET TARGET LAG = ''' || :p_new_lag_sec::VARCHAR || ' seconds''';

    EXECUTE IMMEDIATE :action_sql;

    INSERT INTO CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.AGENT_AUDIT_LOG
        (agent_run_id, event_type, tool_name, action_sql, actor, is_autonomous,
         before_state, action_result)
    VALUES (:p_agent_run_id, 'ACTION_APPLIED', 'SP_ALTER_DT_TARGET_LAG',
            :action_sql, 'CORTEX_AGENT', TRUE,
            PARSE_JSON('{"old_target_lag":"' || COALESCE(:old_lag,'unknown') || '"}'),
            'SUCCESS');

    SELECT OBJECT_CONSTRUCT('success', TRUE, 'action', :action_sql,
                             'old_lag', :old_lag) INTO :result;
    RETURN result;
EXCEPTION WHEN OTHER THEN
    INSERT INTO CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.AGENT_AUDIT_LOG
        (agent_run_id, event_type, tool_name, action_sql, actor, is_autonomous,
         action_result, error_message)
    VALUES (:p_agent_run_id, 'ACTION_FAILED', 'SP_ALTER_DT_TARGET_LAG',
            :action_sql, 'CORTEX_AGENT', TRUE, 'FAILED', SQLERRM);
    SELECT OBJECT_CONSTRUCT('success', FALSE, 'error', SQLERRM) INTO :result;
    RETURN result;
END;
$$;


-- ============================================================
-- SECTION 6.7 — REGISTER NEW TOOLS IN AGENT_CONFIG
-- Extends the tool definitions from Module 5 with tools 09–11
-- ============================================================

-- Append new tools to existing TOOL_DEFINITIONS config
-- (In practice, retrieve the existing JSON, append, and replace)
MERGE INTO CORTEX_GOVERNANCE_DB.AGENT.AGENT_CONFIG t
USING (SELECT 'TOOL_DEFINITIONS_MODULE6' AS config_key,
$$
[
  {
    "tool_spec": {
      "type": "function",
      "function": {
        "name": "get_dynamic_table_efficiency",
        "description": "Returns Dynamic Table refresh efficiency metrics including fail rates, skip rates, credit spend, and lag vs. target for all dynamic tables in the past 7 days. Identifies over-refreshed or high-cost dynamic tables.",
        "parameters": {
          "type": "object",
          "properties": {
            "layer_filter": {
              "type": "string",
              "description": "Optional medallion layer filter: BRONZE, SILVER, or GOLD."
            }
          },
          "required": []
        }
      }
    },
    "tool_logic": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_DYNAMIC_TABLE_EFFICIENCY WHERE (%(layer_filter)s IS NULL OR layer = %(layer_filter)s) AND recommendation_flag != 'HEALTHY' ORDER BY total_credits_7d DESC LIMIT 30"
  },
  {
    "tool_spec": {
      "type": "function",
      "function": {
        "name": "get_clustering_effectiveness",
        "description": "Returns auto-clustering efficiency analysis for all clustered tables. Identifies wasted clustering spend, volatile tables where keys are misaligned with DML patterns, and large un-clustered tables with high scan ratios.",
        "parameters": {
          "type": "object",
          "properties": {
            "min_credits": {
              "type": "number",
              "description": "Minimum clustering credits in the past 7 days to include in results (default 0.1)."
            }
          },
          "required": []
        }
      }
    },
    "tool_logic": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CLUSTERING_EFFECTIVENESS WHERE recommendation_flag != 'OPTIMAL' AND clustering_credits_7d >= COALESCE(%(min_credits)s, 0.1) ORDER BY est_monthly_saving_credits DESC LIMIT 30"
  },
  {
    "tool_spec": {
      "type": "function",
      "function": {
        "name": "get_dt_dependency_cost_map",
        "description": "Returns a cost map of the dynamic table DAG, showing credit spend per node. Useful for identifying expensive intermediate tables in multi-hop transformation chains that could be collapsed or eliminated.",
        "parameters": {
          "type": "object",
          "properties": {}
        }
      }
    },
    "tool_logic": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_DT_DEPENDENCY_COST WHERE cost_flag != 'NORMAL' ORDER BY credits_7d DESC LIMIT 20"
  }
]
$$ AS config_value) s
ON t.config_key = s.config_key
WHEN MATCHED THEN UPDATE SET config_value = s.config_value, updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (config_key, config_value) VALUES (s.config_key, s.config_value);


-- ============================================================
-- SECTION 6.8 — SCHEDULED TASKS
-- ============================================================

-- Daily Dynamic Table refresh collection (runs after main snapshot)
CREATE OR REPLACE TASK SNAPSHOTS.TASK_COLLECT_DT_REFRESH
    WAREHOUSE  = COST_GOVERNANCE_WH
    AFTER      CORTEX_GOVERNANCE_DB.SNAPSHOTS.TASK_DAILY_SNAPSHOT          -- chained to main snapshot task
    COMMENT    = 'Collects Dynamic Table refresh history after main snapshot'
AS
    CALL CORTEX_GOVERNANCE_DB.SNAPSHOTS.SP_COLLECT_DT_REFRESH(DATEADD(DAY,-1,CURRENT_DATE()));
    CALL CORTEX_GOVERNANCE_DB.SNAPSHOTS.SP_COLLECT_DT_DEFINITION(DATEADD(DAY,-1,CURRENT_DATE()));

ALTER TASK SNAPSHOTS.TASK_COLLECT_DT_REFRESH RESUME;

-- Daily clustering detail collection
CREATE OR REPLACE TASK SNAPSHOTS.TASK_COLLECT_CLUSTERING
    WAREHOUSE  = COST_GOVERNANCE_WH
    AFTER      CORTEX_GOVERNANCE_DB.SNAPSHOTS.TASK_DAILY_SNAPSHOT
    COMMENT    = 'Collects auto-clustering detail after main snapshot'
AS
    CALL CORTEX_GOVERNANCE_DB.SNAPSHOTS.SP_COLLECT_CLUSTERING_DETAIL(DATEADD(DAY,-1,CURRENT_DATE()));

ALTER TASK SNAPSHOTS.TASK_COLLECT_CLUSTERING RESUME;

-- Weekly deep clustering state scan
-- Uses SYSTEM$CLUSTERING_INFORMATION which is slightly expensive — run weekly
CREATE OR REPLACE TASK SNAPSHOTS.TASK_WEEKLY_CLUSTERING_SCAN
    WAREHOUSE  = COST_GOVERNANCE_WH
    SCHEDULE   = 'USING CRON 0 4 * * 0 America/Chicago'  -- Every Sunday 4 AM
    COMMENT    = 'Weekly deep scan of clustering depth using SYSTEM$CLUSTERING_INFORMATION'
AS
DECLARE
    snap_date DATE DEFAULT CURRENT_DATE();
BEGIN
    -- For each registered clustered table, capture SYSTEM$CLUSTERING_INFORMATION
    FOR tbl IN (
        SELECT database_name, schema_name, object_name AS table_name
        FROM CORTEX_GOVERNANCE_DB.METADATA.PIPELINE_REGISTRY
        WHERE object_type = 'TABLE'
          AND layer IN ('SILVER','GOLD')   -- Focus clustering analysis on Silver/Gold
    ) DO
        BEGIN
            LET cluster_info VARIANT;
            LET sql VARCHAR := 'SELECT SYSTEM$CLUSTERING_INFORMATION('''
                               || tbl.database_name || '.' || tbl.schema_name || '.' || tbl.table_name
                               || ''') AS ci';
            EXECUTE IMMEDIATE :sql INTO cluster_info;

            INSERT INTO CORTEX_GOVERNANCE_DB.SNAPSHOTS.CLUSTERING_STATE_SNAPSHOT (
                snapshot_date, database_name, schema_name, table_name,
                average_overlaps, average_depth, total_partition_count,
                total_constant_partition_count, clustering_score
            )
            SELECT
                :snap_date,
                tbl.database_name,
                tbl.schema_name,
                tbl.table_name,
                cluster_info:average_overlaps::FLOAT,
                cluster_info:average_depth::FLOAT,
                cluster_info:total_partition_count::NUMBER,
                cluster_info:total_constant_partition_count::NUMBER,
                1.0 - (cluster_info:average_depth::FLOAT / NULLIF(cluster_info:total_partition_count::NUMBER, 0))
            ;
        EXCEPTION WHEN OTHER THEN
            -- Table may not be clustered; skip silently
            NULL;
        END;
    END FOR;
END;

ALTER TASK SNAPSHOTS.TASK_WEEKLY_CLUSTERING_SCAN RESUME;


-- ============================================================
-- SECTION 6.9 — VALIDATION QUERIES
-- Run after deployment to verify module 6 is healthy
-- ============================================================

-- Verify snapshot tables exist and are empty (expected on first run)
SELECT 'DT_REFRESH_SNAPSHOT'            AS table_name, COUNT(*) AS rows FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.DT_REFRESH_SNAPSHOT
UNION ALL
SELECT 'DT_DEFINITION_SNAPSHOT',         COUNT(*) FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.DT_DEFINITION_SNAPSHOT
UNION ALL
SELECT 'CLUSTERING_STATE_SNAPSHOT',      COUNT(*) FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.CLUSTERING_STATE_SNAPSHOT
UNION ALL
SELECT 'AUTO_CLUSTERING_DETAIL_SNAPSHOT',COUNT(*) FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.AUTO_CLUSTERING_DETAIL_SNAPSHOT;

-- Verify tool views compile without error
SELECT COUNT(*) AS dt_findings         FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_DYNAMIC_TABLE_EFFICIENCY;
SELECT COUNT(*) AS cluster_findings    FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CLUSTERING_EFFECTIVENESS;
SELECT COUNT(*) AS dt_cost_map         FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_DT_DEPENDENCY_COST;

-- Verify new tools registered in agent config
SELECT config_key, LEFT(config_value, 100) AS preview
FROM CORTEX_GOVERNANCE_DB.AGENT.AGENT_CONFIG
WHERE config_key = 'TOOL_DEFINITIONS_MODULE6';

-- Show full task chain
SHOW TASKS IN SCHEMA CORTEX_GOVERNANCE_DB.SNAPSHOTS;
