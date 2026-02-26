-- ============================================================
-- MODULE 2: SNAPSHOT COLLECTION LAYER
-- Snowflake Cortex Cost Governance Agent — Medallion Architecture
-- ============================================================
-- FIX LOG v2:
--   • SP_COLLECT_ALL now calls all 6 collectors including
--     SP_COLLECT_STREAM_LAG and SP_COLLECT_TASK_HISTORY
--   • Added SP_COLLECT_STREAM_LAG procedure (was missing, table existed)
--   • Added SP_COLLECT_TASK_HISTORY procedure (was missing, table existed)
--   • TASK_DAILY_SNAPSHOT pushed to 2:00 AM to give 4-hr ACCOUNT_USAGE
--     latency buffer before the 6:00 AM agent cycle (was 3:30 AM / 5:00 AM)
--   • Added ALTER SESSION SET QUERY_TAG at start of each SP for cost tracking
-- ============================================================

USE ROLE SYSADMIN;
USE DATABASE CORTEX_GOVERNANCE_DB;
USE WAREHOUSE COST_GOVERNANCE_WH;

CREATE SCHEMA IF NOT EXISTS CORTEX_GOVERNANCE_DB.SNAPSHOTS
  DATA_RETENTION_TIME_IN_DAYS = 30;

USE SCHEMA SNAPSHOTS;

-- ============================================================
-- 2.1  SNAPSHOT TABLES
-- ============================================================

CREATE OR REPLACE TABLE WH_METERING_SNAPSHOT (
    snapshot_date          DATE          NOT NULL,
    warehouse_name         VARCHAR(255)  NOT NULL,
    credits_used           FLOAT,
    credits_used_compute   FLOAT,
    credits_used_cloud_svc FLOAT,
    PRIMARY KEY (snapshot_date, warehouse_name)
);

CREATE OR REPLACE TABLE QUERY_SUMMARY_SNAPSHOT (
    snapshot_date            DATE          NOT NULL,
    warehouse_name           VARCHAR(255),
    query_type               VARCHAR(50),
    database_name            VARCHAR(255),
    schema_name              VARCHAR(255),
    total_queries            NUMBER,
    avg_exec_time_sec        FLOAT,
    p95_exec_time_sec        FLOAT,
    total_partitions_scanned NUMBER,
    total_partitions_total   NUMBER,
    avg_scan_ratio           FLOAT,
    queries_with_spill       NUMBER,
    total_spill_local_gb     FLOAT,
    total_spill_remote_gb    FLOAT,
    result_cache_hits        NUMBER,
    PRIMARY KEY (snapshot_date, warehouse_name, query_type, database_name, schema_name)
);

CREATE OR REPLACE TABLE PIPE_USAGE_SNAPSHOT (
    snapshot_date          DATE          NOT NULL,
    pipe_name              VARCHAR(255)  NOT NULL,
    database_name          VARCHAR(255),
    schema_name            VARCHAR(255),
    credits_used           FLOAT,
    bytes_inserted         NUMBER,
    files_inserted         NUMBER,
    PRIMARY KEY (snapshot_date, pipe_name)
);

CREATE OR REPLACE TABLE STORAGE_SNAPSHOT (
    snapshot_date          DATE          NOT NULL,
    table_catalog          VARCHAR(255),
    table_schema           VARCHAR(255),
    table_name             VARCHAR(255)  NOT NULL,
    active_bytes           NUMBER,
    time_travel_bytes      NUMBER,
    failsafe_bytes         NUMBER,
    retained_bytes         NUMBER,
    clustering_depth       FLOAT,
    clustering_ratio       FLOAT,
    PRIMARY KEY (snapshot_date, table_catalog, table_schema, table_name)
);

CREATE OR REPLACE TABLE TASK_HISTORY_SNAPSHOT (
    snapshot_date            DATE          NOT NULL,
    task_name                VARCHAR(255)  NOT NULL,
    database_name            VARCHAR(255),
    schema_name              VARCHAR(255),
    state                    VARCHAR(50),
    total_runs               NUMBER,
    succeeded_runs           NUMBER,
    failed_runs              NUMBER,
    skipped_runs             NUMBER,
    avg_run_duration_sec     FLOAT,
    credits_used             FLOAT,
    PRIMARY KEY (snapshot_date, task_name)
);

CREATE OR REPLACE TABLE DYNAMIC_TABLE_SNAPSHOT (
    snapshot_date            DATE          NOT NULL,
    table_name               VARCHAR(255)  NOT NULL,
    database_name            VARCHAR(255),
    schema_name              VARCHAR(255),
    total_refreshes          NUMBER,
    successful_refreshes     NUMBER,
    failed_refreshes         NUMBER,
    avg_refresh_duration_sec FLOAT,
    credits_used             FLOAT,
    PRIMARY KEY (snapshot_date, table_name)
);

CREATE OR REPLACE TABLE STREAM_LAG_SNAPSHOT (
    snapshot_date            DATE          NOT NULL,
    stream_name              VARCHAR(255)  NOT NULL,
    database_name            VARCHAR(255),
    schema_name              VARCHAR(255),
    source_table             VARCHAR(255),
    stream_type              VARCHAR(50),
    stale                    BOOLEAN,
    lag_hours                FLOAT,
    PRIMARY KEY (snapshot_date, stream_name)
);

CREATE OR REPLACE TABLE CLUSTERING_SNAPSHOT (
    snapshot_date            DATE          NOT NULL,
    table_name               VARCHAR(255)  NOT NULL,
    database_name            VARCHAR(255),
    schema_name              VARCHAR(255),
    credits_used             FLOAT,
    num_bytes_reclustered    NUMBER,
    num_rows_reclustered     NUMBER,
    PRIMARY KEY (snapshot_date, table_name)
);

-- ============================================================
-- 2.2  STORED PROCEDURES: DAILY SNAPSHOT COLLECTION
-- ============================================================

CREATE OR REPLACE PROCEDURE SNAPSHOTS.SP_COLLECT_WH_METERING(snap_date DATE)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
BEGIN
    ALTER SESSION SET QUERY_TAG = 'CORTEX_GOVERNANCE_AGENT:SP_COLLECT_WH_METERING';
    MERGE INTO CORTEX_GOVERNANCE_DB.SNAPSHOTS.WH_METERING_SNAPSHOT t
    USING (
        SELECT
            :snap_date                  AS snapshot_date,
            warehouse_name,
            SUM(credits_used)           AS credits_used,
            SUM(credits_used_compute)   AS credits_used_compute,
            SUM(credits_used_cloud_services) AS credits_used_cloud_svc
        FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
        WHERE DATE(start_time) = :snap_date
        GROUP BY warehouse_name
    ) s
    ON t.snapshot_date = s.snapshot_date AND t.warehouse_name = s.warehouse_name
    WHEN MATCHED THEN UPDATE SET
        credits_used           = s.credits_used,
        credits_used_compute   = s.credits_used_compute,
        credits_used_cloud_svc = s.credits_used_cloud_svc
    WHEN NOT MATCHED THEN INSERT VALUES (
        s.snapshot_date, s.warehouse_name,
        s.credits_used, s.credits_used_compute, s.credits_used_cloud_svc
    );
    RETURN 'WH_METERING snapshot complete for ' || :snap_date::VARCHAR;
END;
$$;

CREATE OR REPLACE PROCEDURE SNAPSHOTS.SP_COLLECT_QUERY_SUMMARY(snap_date DATE)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
BEGIN
    ALTER SESSION SET QUERY_TAG = 'CORTEX_GOVERNANCE_AGENT:SP_COLLECT_QUERY_SUMMARY';
    MERGE INTO CORTEX_GOVERNANCE_DB.SNAPSHOTS.QUERY_SUMMARY_SNAPSHOT t
    USING (
        SELECT
            :snap_date                                              AS snapshot_date,
            COALESCE(warehouse_name, 'NO_WAREHOUSE')               AS warehouse_name,
            COALESCE(query_type, 'UNKNOWN')                        AS query_type,
            COALESCE(database_name, 'UNKNOWN')                     AS database_name,
            COALESCE(schema_name, 'UNKNOWN')                       AS schema_name,
            COUNT(*)                                               AS total_queries,
            AVG(execution_time / 1000.0)                           AS avg_exec_time_sec,
            PERCENTILE_CONT(0.95) WITHIN GROUP
                (ORDER BY execution_time / 1000.0)                 AS p95_exec_time_sec,
            SUM(partitions_scanned)                                AS total_partitions_scanned,
            SUM(partitions_total)                                  AS total_partitions_total,
            CASE WHEN SUM(partitions_total) > 0
                 THEN SUM(partitions_scanned)::FLOAT / SUM(partitions_total)
                 ELSE 0 END                                        AS avg_scan_ratio,
            SUM(CASE WHEN bytes_spilled_to_local_storage > 0 THEN 1 ELSE 0 END) AS queries_with_spill,
            SUM(bytes_spilled_to_local_storage)  / POW(1024,3)    AS total_spill_local_gb,
            SUM(bytes_spilled_to_remote_storage) / POW(1024,3)    AS total_spill_remote_gb,
            -- Corrected cache hit proxy: queries with no execution (served from result cache)
            SUM(CASE WHEN execution_time = 0 AND query_type = 'SELECT' THEN 1 ELSE 0 END) AS result_cache_hits
        FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
        WHERE DATE(start_time) = :snap_date
          AND execution_status = 'SUCCESS'
        GROUP BY 1,2,3,4,5
    ) s
    ON  t.snapshot_date  = s.snapshot_date
    AND t.warehouse_name = s.warehouse_name
    AND t.query_type     = s.query_type
    AND t.database_name  = s.database_name
    AND t.schema_name    = s.schema_name
    WHEN MATCHED THEN UPDATE SET
        total_queries            = s.total_queries,
        avg_exec_time_sec        = s.avg_exec_time_sec,
        p95_exec_time_sec        = s.p95_exec_time_sec,
        total_partitions_scanned = s.total_partitions_scanned,
        total_partitions_total   = s.total_partitions_total,
        avg_scan_ratio           = s.avg_scan_ratio,
        queries_with_spill       = s.queries_with_spill,
        total_spill_local_gb     = s.total_spill_local_gb,
        total_spill_remote_gb    = s.total_spill_remote_gb,
        result_cache_hits        = s.result_cache_hits
    WHEN NOT MATCHED THEN INSERT VALUES (
        s.snapshot_date, s.warehouse_name, s.query_type,
        s.database_name, s.schema_name,
        s.total_queries, s.avg_exec_time_sec, s.p95_exec_time_sec,
        s.total_partitions_scanned, s.total_partitions_total, s.avg_scan_ratio,
        s.queries_with_spill, s.total_spill_local_gb, s.total_spill_remote_gb,
        s.result_cache_hits
    );
    RETURN 'QUERY_SUMMARY snapshot complete for ' || :snap_date::VARCHAR;
END;
$$;

CREATE OR REPLACE PROCEDURE SNAPSHOTS.SP_COLLECT_PIPE_USAGE(snap_date DATE)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
BEGIN
    ALTER SESSION SET QUERY_TAG = 'CORTEX_GOVERNANCE_AGENT:SP_COLLECT_PIPE_USAGE';
    MERGE INTO CORTEX_GOVERNANCE_DB.SNAPSHOTS.PIPE_USAGE_SNAPSHOT t
    USING (
        SELECT
            :snap_date              AS snapshot_date,
            pipe_name,
            SPLIT_PART(pipe_name, '.', 1) AS database_name,
            SPLIT_PART(pipe_name, '.', 2) AS schema_name,
            SUM(credits_used)       AS credits_used,
            SUM(bytes_inserted)     AS bytes_inserted,
            SUM(files_inserted)     AS files_inserted
        FROM SNOWFLAKE.ACCOUNT_USAGE.PIPE_USAGE_HISTORY
        WHERE DATE(start_time) = :snap_date
        GROUP BY pipe_name
    ) s
    ON t.snapshot_date = s.snapshot_date AND t.pipe_name = s.pipe_name
    WHEN MATCHED THEN UPDATE SET
        credits_used = s.credits_used, bytes_inserted = s.bytes_inserted,
        files_inserted = s.files_inserted
    WHEN NOT MATCHED THEN INSERT VALUES (
        s.snapshot_date, s.pipe_name, s.database_name, s.schema_name,
        s.credits_used, s.bytes_inserted, s.files_inserted
    );
    RETURN 'PIPE_USAGE snapshot complete for ' || :snap_date::VARCHAR;
END;
$$;

CREATE OR REPLACE PROCEDURE SNAPSHOTS.SP_COLLECT_STORAGE(snap_date DATE)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
BEGIN
    ALTER SESSION SET QUERY_TAG = 'CORTEX_GOVERNANCE_AGENT:SP_COLLECT_STORAGE';
    MERGE INTO CORTEX_GOVERNANCE_DB.SNAPSHOTS.STORAGE_SNAPSHOT t
    USING (
        SELECT
            :snap_date               AS snapshot_date,
            table_catalog,
            table_schema,
            table_name,
            active_bytes,
            time_travel_bytes,
            failsafe_bytes,
            retained_for_clone_bytes AS retained_bytes,
            NULL::FLOAT              AS clustering_depth,
            NULL::FLOAT              AS clustering_ratio
        FROM SNOWFLAKE.ACCOUNT_USAGE.TABLE_STORAGE_METRICS
        WHERE deleted = FALSE
    ) s
    ON  t.snapshot_date  = s.snapshot_date
    AND t.table_catalog  = s.table_catalog
    AND t.table_schema   = s.table_schema
    AND t.table_name     = s.table_name
    WHEN MATCHED THEN UPDATE SET
        active_bytes = s.active_bytes, time_travel_bytes = s.time_travel_bytes,
        failsafe_bytes = s.failsafe_bytes, retained_bytes = s.retained_bytes
    WHEN NOT MATCHED THEN INSERT VALUES (
        s.snapshot_date, s.table_catalog, s.table_schema, s.table_name,
        s.active_bytes, s.time_travel_bytes, s.failsafe_bytes, s.retained_bytes,
        s.clustering_depth, s.clustering_ratio
    );
    RETURN 'STORAGE snapshot complete for ' || :snap_date::VARCHAR;
END;
$$;

-- FIX: Added missing SP_COLLECT_TASK_HISTORY — table existed, procedure did not
CREATE OR REPLACE PROCEDURE SNAPSHOTS.SP_COLLECT_TASK_HISTORY(snap_date DATE)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
BEGIN
    ALTER SESSION SET QUERY_TAG = 'CORTEX_GOVERNANCE_AGENT:SP_COLLECT_TASK_HISTORY';
    MERGE INTO CORTEX_GOVERNANCE_DB.SNAPSHOTS.TASK_HISTORY_SNAPSHOT t
    USING (
        SELECT
            :snap_date                                              AS snapshot_date,
            name                                                    AS task_name,
            database_name,
            schema_name,
            state,
            COUNT(*)                                               AS total_runs,
            SUM(CASE WHEN state = 'SUCCEEDED' THEN 1 ELSE 0 END)  AS succeeded_runs,
            SUM(CASE WHEN state = 'FAILED'    THEN 1 ELSE 0 END)  AS failed_runs,
            SUM(CASE WHEN state = 'SKIPPED'   THEN 1 ELSE 0 END)  AS skipped_runs,
            AVG(DATEDIFF('second', scheduled_time, completed_time)) AS avg_run_duration_sec,
            SUM(COALESCE(credits_used, 0))                         AS credits_used
        FROM SNOWFLAKE.ACCOUNT_USAGE.TASK_HISTORY
        WHERE DATE(scheduled_time) = :snap_date
        GROUP BY name, database_name, schema_name, state
    ) s
    ON  t.snapshot_date  = s.snapshot_date
    AND t.task_name      = s.task_name
    WHEN MATCHED THEN UPDATE SET
        state                = s.state,
        total_runs           = s.total_runs,
        succeeded_runs       = s.succeeded_runs,
        failed_runs          = s.failed_runs,
        skipped_runs         = s.skipped_runs,
        avg_run_duration_sec = s.avg_run_duration_sec,
        credits_used         = s.credits_used
    WHEN NOT MATCHED THEN INSERT VALUES (
        s.snapshot_date, s.task_name, s.database_name, s.schema_name,
        s.state, s.total_runs, s.succeeded_runs, s.failed_runs, s.skipped_runs,
        s.avg_run_duration_sec, s.credits_used
    );
    RETURN 'TASK_HISTORY snapshot complete for ' || :snap_date::VARCHAR;
END;
$$;

-- FIX: Added missing SP_COLLECT_STREAM_LAG — table existed, procedure did not
CREATE OR REPLACE PROCEDURE SNAPSHOTS.SP_COLLECT_STREAM_LAG(snap_date DATE)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
BEGIN
    ALTER SESSION SET QUERY_TAG = 'CORTEX_GOVERNANCE_AGENT:SP_COLLECT_STREAM_LAG';
    MERGE INTO CORTEX_GOVERNANCE_DB.SNAPSHOTS.STREAM_LAG_SNAPSHOT t
    USING (
        SELECT
            :snap_date                                              AS snapshot_date,
            stream_name,
            database_name,
            schema_name,
            table_name                                             AS source_table,
            type                                                   AS stream_type,
            stale,
            -- Lag in hours: time since stale_after relative to snap_date
            CASE
                WHEN stale = TRUE
                THEN DATEDIFF('hour', stale_after, :snap_date::TIMESTAMP_NTZ)
                ELSE 0
            END                                                    AS lag_hours
        FROM SNOWFLAKE.ACCOUNT_USAGE.STREAMS
        WHERE deleted IS NULL
    ) s
    ON  t.snapshot_date = s.snapshot_date
    AND t.stream_name   = s.stream_name
    WHEN MATCHED THEN UPDATE SET
        stale     = s.stale,
        lag_hours = s.lag_hours
    WHEN NOT MATCHED THEN INSERT VALUES (
        s.snapshot_date, s.stream_name, s.database_name, s.schema_name,
        s.source_table, s.stream_type, s.stale, s.lag_hours
    );
    RETURN 'STREAM_LAG snapshot complete for ' || :snap_date::VARCHAR;
END;
$$;

-- FIX: SP_COLLECT_ALL now calls ALL 6 collectors
CREATE OR REPLACE PROCEDURE SNAPSHOTS.SP_COLLECT_ALL(snap_date DATE DEFAULT DATEADD(DAY,-1,CURRENT_DATE()))
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    results VARIANT;
BEGIN
    ALTER SESSION SET QUERY_TAG = 'CORTEX_GOVERNANCE_AGENT:SP_COLLECT_ALL';
    CALL SNAPSHOTS.SP_COLLECT_WH_METERING(:snap_date);
    CALL SNAPSHOTS.SP_COLLECT_QUERY_SUMMARY(:snap_date);
    CALL SNAPSHOTS.SP_COLLECT_PIPE_USAGE(:snap_date);
    CALL SNAPSHOTS.SP_COLLECT_STORAGE(:snap_date);
    CALL SNAPSHOTS.SP_COLLECT_TASK_HISTORY(:snap_date);
    CALL SNAPSHOTS.SP_COLLECT_STREAM_LAG(:snap_date);
    SELECT OBJECT_CONSTRUCT(
        'snap_date',    :snap_date::VARCHAR,
        'status',       'SUCCESS',
        'completed_at', CURRENT_TIMESTAMP()::VARCHAR
    ) INTO :results;
    RETURN results;
END;
$$;

-- ============================================================
-- 2.3  DAILY TASK SCHEDULER
-- FIX: Pushed to 2:00 AM (was 3:30 AM) to provide a reliable
--      4-hour buffer for ACCOUNT_USAGE latency before the
--      6:00 AM agent cycle (was 5:00 AM).
-- ============================================================
CREATE OR REPLACE TASK SNAPSHOTS.TASK_DAILY_SNAPSHOT
    WAREHOUSE  = COST_GOVERNANCE_WH
    SCHEDULE   = 'USING CRON 0 2 * * * America/Chicago'  -- 2:00 AM daily
    COMMENT    = 'Nightly collection of all ACCOUNT_USAGE snapshots'
AS
    CALL CORTEX_GOVERNANCE_DB.SNAPSHOTS.SP_COLLECT_ALL(DATEADD(DAY,-1,CURRENT_DATE()));

ALTER TASK SNAPSHOTS.TASK_DAILY_SNAPSHOT RESUME;
