-- ============================================================
-- MODULE 7: SNOWSIGHT DASHBOARD QUERIES
-- Snowflake Cortex Cost Governance Agent — Medallion Architecture
-- ============================================================
-- FIX LOG v2:
--   • Role: CORTEX_GOVERNANCE_READER_ROLE
--   • TILE 13: references CORTEX_GOVERNANCE_DB.AGENT.TOOL_DYNAMIC_TABLE_EFFICIENCY
--   • TILE 14: references CORTEX_GOVERNANCE_DB.AGENT.TOOL_CLUSTERING_EFFECTIVENESS
--   • TILE 15: Confidence Distribution (from Mod 08)
--   • TILE 16: Full Confidence Scorecard (from Mod 08)
--   • TILE 17: Budget Utilisation (new — from TOOL_BUDGET_UTILISATION)
--   • TILE 18: Rollback-Eligible Actions (new — applied recs still reversible)
--   • TOOL_CONFIDENCE_DASHBOARD moved to AGENT schema for consistency
--     (all TOOL_* views live in AGENT schema)
-- ============================================================

USE ROLE CORTEX_GOVERNANCE_READER_ROLE;
USE DATABASE CORTEX_GOVERNANCE_DB;
USE WAREHOUSE COST_GOVERNANCE_WH;

-- ============================================================
-- TILE 1: KPI HEADLINE
-- Chart type: Scorecard
-- ============================================================
SELECT
    es.total_credits_yesterday                              AS "Credits Yesterday",
    es.projected_monthly_credits                            AS "Projected Monthly Credits",
    es.projected_monthly_cost_usd                          AS "Projected Monthly Cost ($)",
    COALESCE(SUM(r.est_monthly_saving_credits), 0)         AS "Savings Potential (Credits)",
    COALESCE(SUM(r.est_monthly_saving_usd), 0)             AS "Savings Potential ($)",
    COUNT(DISTINCT r.rec_id)                               AS "Open Recommendations"
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_EXECUTIVE_SUMMARY es
CROSS JOIN CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS r
WHERE r.status IN ('OPEN', 'APPROVED')
GROUP BY 1,2,3;


-- ============================================================
-- TILE 2: DAILY CREDIT TREND BY LAYER (30 days)
-- Chart type: Line chart — X: snapshot_date, Y: credits_used, Series: layer
-- ============================================================
SELECT
    snapshot_date                       AS "Date",
    COALESCE(layer, 'UNREGISTERED')     AS "Layer",
    SUM(credits_used)                   AS "Credits Used",
    AVG(rolling_7d_avg)                 AS "7-Day Rolling Avg"
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CREDIT_TREND
GROUP BY snapshot_date, COALESCE(layer, 'UNREGISTERED')
ORDER BY snapshot_date;


-- ============================================================
-- TILE 3: RECOMMENDATIONS BY SEVERITY (Donut)
-- ============================================================
SELECT
    severity                            AS "Severity",
    COUNT(*)                            AS "Count",
    ROUND(SUM(est_monthly_saving_credits),1) AS "Monthly Credits at Stake",
    ROUND(SUM(est_monthly_saving_usd), 0)    AS "Monthly USD at Stake"
FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
WHERE status IN ('OPEN','APPROVED')
GROUP BY severity
ORDER BY CASE severity WHEN 'CRITICAL' THEN 1 WHEN 'HIGH' THEN 2 WHEN 'MEDIUM' THEN 3 ELSE 4 END;


-- ============================================================
-- TILE 4: RECOMMENDATIONS BY CATEGORY (Bar)
-- ============================================================
SELECT
    category                            AS "Category",
    layer                               AS "Layer",
    COUNT(*)                            AS "Open Count",
    ROUND(SUM(est_monthly_saving_credits),1) AS "Credits Savings/Mo"
FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
WHERE status IN ('OPEN','APPROVED')
GROUP BY category, layer
ORDER BY SUM(est_monthly_saving_credits) DESC NULLS LAST;


-- ============================================================
-- TILE 5: WAREHOUSE EFFICIENCY TABLE
-- ============================================================
SELECT
    warehouse_name                      AS "Warehouse",
    ROUND(total_credits_7d, 2)          AS "Credits (7d)",
    total_queries_7d                    AS "Queries (7d)",
    ROUND(avg_exec_sec, 1)              AS "Avg Exec (sec)",
    ROUND(p95_exec_sec, 1)              AS "P95 Exec (sec)",
    total_spill_queries                 AS "Spill Queries",
    ROUND(total_spill_remote_gb, 2)     AS "Remote Spill (GB)",
    cache_hit_pct || '%'                AS "Cache Hit %",
    recommendation_flag                 AS "Status",
    ROUND(est_monthly_credit_saving,1)  AS "Est. Save/Mo"
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_WH_EFFICIENCY
ORDER BY total_credits_7d DESC;


-- ============================================================
-- TILE 6: TOP 10 STORAGE WASTE TABLES
-- ============================================================
SELECT
    table_catalog || '.' || table_schema || '.' || table_name AS "Table",
    layer                               AS "Layer",
    active_gb                           AS "Active (GB)",
    time_travel_gb                      AS "Time Travel (GB)",
    failsafe_gb                         AS "Fail-safe (GB)",
    overhead_pct || '%'                 AS "Overhead %",
    recommendation_flag                 AS "Finding",
    '$' || est_monthly_saving_usd       AS "Est. Monthly Saving"
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_STORAGE_WASTE
WHERE recommendation_flag != 'OK'
ORDER BY (time_travel_gb + failsafe_gb) DESC
LIMIT 10;


-- ============================================================
-- TILE 7: STREAM HEALTH SUMMARY
-- ============================================================
SELECT
    database_name || '.' || schema_name || '.' || stream_name AS "Stream",
    source_table_name                   AS "Source Table",
    stream_type                         AS "Type",
    stale                               AS "Stale?",
    ROUND(age_hours / 24.0, 1)          AS "Age (days)",
    has_active_consumer                 AS "Has Consumer?",
    recommendation_flag                 AS "Finding"
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_STREAM_HEALTH
WHERE recommendation_flag != 'HEALTHY'
ORDER BY stale DESC, age_hours DESC;


-- ============================================================
-- TILE 8: TASK SCHEDULING EFFICIENCY
-- ============================================================
SELECT
    database_name || '.' || schema_name || '.' || task_name AS "Task",
    total_runs                          AS "Runs (7d)",
    skip_rate_pct || '%'                AS "Skip Rate",
    fail_rate_pct || '%'                AS "Fail Rate",
    ROUND(avg_run_sec, 0) || 's'        AS "Avg Duration",
    ROUND(credits_7d, 3)                AS "Credits (7d)",
    recommendation_flag                 AS "Finding",
    ROUND(est_monthly_saving_credits,1) AS "Est. Save/Mo"
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_TASK_EFFICIENCY
ORDER BY est_monthly_saving_credits DESC NULLS LAST
LIMIT 20;


-- ============================================================
-- TILE 9: QUERY PARTITION PRUNING BY SCHEMA
-- ============================================================
SELECT
    database_name                       AS "Database",
    schema_name                         AS "Schema",
    warehouse_name                      AS "Warehouse",
    scan_ratio_pct || '%'               AS "Scan Ratio",
    ROUND(avg_exec_sec, 1)              AS "Avg Query (sec)",
    total_spill_queries                 AS "Spill Queries",
    recommendation_flag                 AS "Pruning Status"
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_PARTITION_PRUNING
ORDER BY scan_ratio_pct DESC;


-- ============================================================
-- TILE 10: AUTONOMOUS ACTIONS LOG (Recent 30 days)
-- ============================================================
SELECT
    event_time::DATE                    AS "Date",
    event_type                          AS "Event",
    tool_name                           AS "Tool/Action",
    rec_id                              AS "Rec ID",
    is_autonomous                       AS "Autonomous?",
    actor                               AS "Actor",
    COALESCE(action_result, '-')        AS "Result",
    COALESCE(error_message, '-')        AS "Error"
FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.AGENT_AUDIT_LOG
WHERE event_time >= DATEADD(DAY, -30, CURRENT_TIMESTAMP())
ORDER BY event_time DESC
LIMIT 100;


-- ============================================================
-- TILE 11: RECOMMENDATION LIFECYCLE FUNNEL
-- ============================================================
SELECT
    status                              AS "Status",
    COUNT(*)                            AS "Count",
    ROUND(SUM(est_monthly_saving_credits),1) AS "Credits at Stake",
    AVG(DATEDIFF('day', created_at, COALESCE(applied_at, CURRENT_TIMESTAMP()))) AS "Avg Days to Close"
FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
WHERE created_at >= DATEADD(DAY, -90, CURRENT_TIMESTAMP())
GROUP BY status
ORDER BY CASE status
    WHEN 'OPEN'        THEN 1
    WHEN 'APPROVED'    THEN 2
    WHEN 'IN_PROGRESS' THEN 3
    WHEN 'APPLIED'     THEN 4
    WHEN 'DISMISSED'   THEN 5
    WHEN 'ROLLED_BACK' THEN 6
    ELSE 7
END;


-- ============================================================
-- TILE 12: PIPE EFFICIENCY TABLE
-- ============================================================
SELECT
    database_name || '.' || schema_name || '.' || pipe_name AS "Pipe",
    ROUND(total_credits_7d, 3)          AS "Credits (7d)",
    total_files_7d                      AS "Files (7d)",
    ROUND(total_gb_7d, 3)               AS "GB (7d)",
    ROUND(avg_files_per_day, 0)         AS "Files/Day",
    recommendation_flag                 AS "Finding",
    ROUND(est_monthly_saving_credits,1) AS "Est. Save/Mo"
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_PIPE_EFFICIENCY
ORDER BY total_credits_7d DESC;


-- ============================================================
-- TILE 13: DYNAMIC TABLE EFFICIENCY (Module 06)
-- ============================================================
SELECT
    database_name || '.' || schema_name || '.' || table_name AS "Dynamic Table",
    layer                               AS "Layer",
    total_refreshes_7d                  AS "Refreshes (7d)",
    fail_rate_pct || '%'                AS "Fail Rate",
    skip_rate_pct || '%'                AS "Skip Rate",
    ROUND(avg_duration_sec, 0) || 's'   AS "Avg Duration",
    ROUND(total_credits_7d, 3)          AS "Credits (7d)",
    avg_lag_min || ' min'               AS "Avg Lag",
    recommendation_flag                 AS "Finding",
    ROUND(est_monthly_saving_credits,1) AS "Est. Save/Mo"
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_DYNAMIC_TABLE_EFFICIENCY
WHERE recommendation_flag != 'HEALTHY'
ORDER BY total_credits_7d DESC
LIMIT 20;


-- ============================================================
-- TILE 14: CLUSTERING EFFECTIVENESS (Module 06)
-- ============================================================
SELECT
    database_name || '.' || schema_name || '.' || table_name AS "Table",
    layer                               AS "Layer",
    ROUND(clustering_credits_7d, 3)     AS "Cluster Credits (7d)",
    ROUND(gb_reclustered_7d, 2)         AS "GB Reclustered (7d)",
    ROUND(avg_credit_per_gb, 4)         AS "Credits/GB",
    schema_avg_scan_pct || '%'          AS "Schema Scan %",
    recommendation_flag                 AS "Finding",
    ROUND(est_monthly_saving_credits,1) AS "Est. Save/Mo",
    remediation_sql_hint                AS "Suggested SQL"
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CLUSTERING_EFFECTIVENESS
WHERE recommendation_flag != 'OPTIMAL'
ORDER BY est_monthly_saving_credits DESC NULLS LAST
LIMIT 20;


-- ============================================================
-- TILE 15: CONFIDENCE SCORE DISTRIBUTION (Donut / Bar)
-- ============================================================
SELECT
    confidence_band                          AS "Confidence Band",
    COUNT(*)                                 AS "Recommendations",
    ROUND(AVG(confidence_score), 1)          AS "Avg Score",
    ROUND(SUM(est_monthly_saving_credits),1) AS "Credits at Stake",
    ROUND(SUM(est_monthly_saving_usd), 0)    AS "USD at Stake"
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CONFIDENCE_DASHBOARD
GROUP BY confidence_band
ORDER BY CASE confidence_band
    WHEN 'VERY_HIGH' THEN 1 WHEN 'HIGH' THEN 2
    WHEN 'MEDIUM' THEN 3    WHEN 'LOW'  THEN 4 ELSE 5
END;


-- ============================================================
-- TILE 16: FULL CONFIDENCE SCORECARD
-- Chart type: Table
-- ============================================================
SELECT
    object_fqdn                              AS "Object",
    layer                                    AS "Layer",
    category                                 AS "Category",
    severity                                 AS "Severity",
    confidence_score                         AS "Score /100",
    confidence_band                          AS "Band",
    d1_evidence_depth                        AS "D1 Evidence",
    d2_signal_consistency                    AS "D2 Consistency",
    d3_magnitude                             AS "D3 Magnitude",
    d4_historical_accuracy                   AS "D4 History",
    d5_data_freshness                        AS "D5 Freshness",
    limiting_dimension                       AS "Limiting Factor",
    ROUND(est_monthly_saving_credits, 1)     AS "Save/Mo (cr)",
    score_trend                              AS "Trend",
    recommended_action_hint                  AS "Action Hint"
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CONFIDENCE_DASHBOARD
ORDER BY confidence_score DESC, est_monthly_saving_credits DESC NULLS LAST;


-- ============================================================
-- TILE 17: BUDGET UTILISATION (NEW)
-- Chart type: Table — highlights warehouses at/over budget
-- ============================================================
SELECT
    warehouse_name                               AS "Warehouse",
    layer                                        AS "Layer",
    mtd_credits_used                             AS "MTD Credits",
    monthly_budget_credits                       AS "Monthly Budget",
    budget_utilisation_pct || '%'                AS "MTD Used %",
    projected_monthly_credits                    AS "Projected Credits",
    projected_budget_utilisation_pct || '%'      AS "Projected %",
    days_elapsed_in_month || '/' || days_in_month AS "Days Elapsed",
    budget_status                                AS "Status"
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_BUDGET_UTILISATION
ORDER BY projected_budget_utilisation_pct DESC NULLS LAST;


-- ============================================================
-- TILE 18: ROLLBACK-ELIGIBLE APPLIED ACTIONS (NEW)
-- Chart type: Table — shows applied autonomous actions still reversible
-- ============================================================
SELECT
    cr.rec_id                            AS "Rec ID",
    cr.applied_at::DATE                  AS "Applied Date",
    cr.layer                             AS "Layer",
    cr.category                          AS "Category",
    cr.affected_database || '.' || cr.affected_schema || '.' || cr.affected_object AS "Object",
    cr.title                             AS "Title",
    al.action_sql                        AS "Applied SQL",
    CASE
        WHEN UPPER(al.action_sql) LIKE '%SUSPEND RECLUSTER%'
             THEN 'RESUME RECLUSTER available'
        WHEN UPPER(al.action_sql) LIKE '%SET TARGET LAG%'
             THEN 'TARGET LAG restore available'
        ELSE 'Manual rollback required'
    END                                  AS "Rollback Type",
    DATEDIFF('day', cr.applied_at, CURRENT_TIMESTAMP()) AS "Days Since Apply"
FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS cr
JOIN CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.AGENT_AUDIT_LOG al
    ON al.rec_id     = cr.rec_id
   AND al.event_type = 'ACTION_APPLIED'
WHERE cr.status        = 'APPLIED'
  AND cr.applied_by    = 'AGENT_AUTONOMOUS'
  AND cr.applied_at   >= DATEADD(DAY, -30, CURRENT_TIMESTAMP())
ORDER BY cr.applied_at DESC;
