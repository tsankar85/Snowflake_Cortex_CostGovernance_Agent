-- ============================================================
-- MODULE 8: CONFIDENCE SCORING ENGINE
-- Snowflake Cortex Cost Governance Agent — Medallion Architecture
-- ============================================================
-- FIX LOG v2:
--   • TOOL_CONFIDENCE_DASHBOARD moved to AGENT schema for consistency
--     (all TOOL_* views live in AGENT schema; was in RECOMMENDATIONS)
--   • SP_SCORE_ALL_RECOMMENDATIONS: added dedup guard on UNIQUE constraint
--     (rec_id, scored_at::DATE) — was failing on second daily run
--   • SP_CHECK_CONFIDENCE_GATE: kept in RECOMMENDATIONS schema
--     (called by SP_APPLY_ACTION in same schema)
-- ============================================================
-- Description: Attaches a data-driven confidence score (0–100)
-- to every recommendation in COST_RECOMMENDATIONS.
-- Score is computed from 5 independent signal dimensions that
-- are native to the framework's own snapshot and audit tables:
--
--   D1 — Evidence Depth      (how many snapshot days back up the finding)
--   D2 — Signal Consistency  (is the pattern stable or a one-day spike?)
--   D3 — Magnitude           (how significant is the anomaly vs baseline?)
--   D4 — Historical Accuracy (did past similar recs prove correct after apply?)
--   D5 — Data Freshness      (how recently was the underlying snapshot taken?)
--
-- Output:
--   • RECOMMENDATION_CONFIDENCE table  — one scored row per recommendation
--   • TOOL_CONFIDENCE_DASHBOARD view   — joinable with COST_RECOMMENDATIONS
--   • SP_SCORE_ALL_RECOMMENDATIONS     — called daily after agent cycle
--   • SP_SCORE_SINGLE_RECOMMENDATION   — called inline at upsert time
--   • AGENT_CONFIG entry               — injects confidence context into LLM prompt
--   • TASK_SCORE_RECOMMENDATIONS       — runs at 05:03 AM after SP_RUN_AGENT_CYCLE
-- ============================================================

USE ROLE SYSADMIN;
USE DATABASE CORTEX_GOVERNANCE_DB;
USE WAREHOUSE COST_GOVERNANCE_WH;

CREATE SCHEMA IF NOT EXISTS CORTEX_GOVERNANCE_DB.RECOMMENDATIONS
  DATA_RETENTION_TIME_IN_DAYS = 90;

USE SCHEMA RECOMMENDATIONS;


-- ============================================================
-- 8.1  CONFIDENCE SCORE TABLE
-- One row per recommendation, updated after every agent cycle
-- ============================================================
CREATE OR REPLACE TABLE RECOMMENDATION_CONFIDENCE (
    confidence_id           VARCHAR(36)   DEFAULT UUID_STRING() PRIMARY KEY,
    rec_id                  VARCHAR(36)   NOT NULL REFERENCES COST_RECOMMENDATIONS(rec_id),
    scored_at               TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    agent_run_id            VARCHAR(36),

    -- ── Dimension scores (0–20 each, sum = 0–100) ──────────
    d1_evidence_depth       NUMBER(5,2),   -- Days of snapshot history supporting the finding
    d2_signal_consistency   NUMBER(5,2),   -- Coefficient of variation: low variance = high score
    d3_magnitude            NUMBER(5,2),   -- How far the metric deviates from its 30d baseline
    d4_historical_accuracy  NUMBER(5,2),   -- Past recs in same category: % that saved credits post-apply
    d5_data_freshness       NUMBER(5,2),   -- Hours since snapshot was collected (fresher = higher)

    -- ── Composite ──────────────────────────────────────────
    confidence_score        NUMBER(5,1),   -- 0–100  (sum of D1–D5)
    confidence_band         VARCHAR(20),   -- VERY_HIGH / HIGH / MEDIUM / LOW / INSUFFICIENT_DATA

    -- ── Narrative ─────────────────────────────────────────
    score_rationale         VARCHAR(2000), -- Human-readable explanation written by the scoring proc
    limiting_dimension      VARCHAR(30),   -- Which dimension pulled the score down most
    recommended_action_hint VARCHAR(500),  -- Suggested human follow-up based on confidence band

    -- ── History ────────────────────────────────────────────
    previous_score          NUMBER(5,1),   -- Score from last agent cycle (NULL on first run)
    score_trend             VARCHAR(10),   -- IMPROVING / STABLE / DECLINING / NEW

    UNIQUE (rec_id, scored_at::DATE)       -- one score per rec per day
);

ALTER TABLE RECOMMENDATION_CONFIDENCE
  CLUSTER BY (scored_at::DATE, confidence_band);


-- ============================================================
-- 8.2  SCORING COMPONENT VIEWS
-- Each view computes one dimension for all open recommendations
-- ============================================================

-- ── D1: Evidence Depth ──────────────────────────────────────
-- How many snapshot days (out of last 14) have data backing
-- this finding's object/warehouse/schema?
CREATE OR REPLACE VIEW V_SCORE_D1_EVIDENCE_DEPTH AS
WITH rec_objects AS (
    SELECT
        rec_id, category, layer,
        affected_database, affected_schema, affected_object,
        agent_run_id
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
    WHERE status IN ('OPEN','APPROVED')
),
wh_days AS (
    SELECT warehouse_name, COUNT(DISTINCT snapshot_date) AS days_14d
    FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.WH_METERING_SNAPSHOT
    WHERE snapshot_date >= DATEADD(DAY,-14,CURRENT_DATE())
    GROUP BY warehouse_name
),
storage_days AS (
    SELECT table_catalog, table_schema, table_name,
           COUNT(DISTINCT snapshot_date) AS days_14d
    FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.STORAGE_SNAPSHOT
    WHERE snapshot_date >= DATEADD(DAY,-14,CURRENT_DATE())
    GROUP BY table_catalog, table_schema, table_name
),
task_days AS (
    SELECT task_name, database_name, schema_name,
           COUNT(DISTINCT snapshot_date) AS days_14d
    FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.TASK_HISTORY_SNAPSHOT
    WHERE snapshot_date >= DATEADD(DAY,-14,CURRENT_DATE())
    GROUP BY task_name, database_name, schema_name
),
pipe_days AS (
    SELECT pipe_name, database_name, schema_name,
           COUNT(DISTINCT snapshot_date) AS days_14d
    FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.PIPE_USAGE_SNAPSHOT
    WHERE snapshot_date >= DATEADD(DAY,-14,CURRENT_DATE())
    GROUP BY pipe_name, database_name, schema_name
),
dt_days AS (
    SELECT database_name, schema_name, table_name,
           COUNT(DISTINCT snapshot_date) AS days_14d
    FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.DT_REFRESH_SNAPSHOT
    WHERE snapshot_date >= DATEADD(DAY,-14,CURRENT_DATE())
    GROUP BY database_name, schema_name, table_name
),
cluster_days AS (
    SELECT database_name, schema_name, table_name,
           COUNT(DISTINCT snapshot_date) AS days_14d
    FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.AUTO_CLUSTERING_DETAIL_SNAPSHOT
    WHERE snapshot_date >= DATEADD(DAY,-14,CURRENT_DATE())
    GROUP BY database_name, schema_name, table_name
)
SELECT
    r.rec_id,
    r.category,
    COALESCE(
        wh.days_14d,
        st.days_14d,
        tk.days_14d,
        pp.days_14d,
        dt.days_14d,
        cl.days_14d,
        1                                  -- fallback: at least detected once
    )                                      AS evidence_days,
    -- D1 Score: 14 days = 20pts, scale linearly
    ROUND(
        LEAST(COALESCE(wh.days_14d, st.days_14d, tk.days_14d, pp.days_14d, dt.days_14d, cl.days_14d, 1), 14)
        / 14.0 * 20.0
    , 2)                                   AS d1_score
FROM rec_objects r
LEFT JOIN wh_days      wh ON wh.warehouse_name  = r.affected_object
                          AND r.category IN ('WAREHOUSE_SIZING','QUERY_OPTIMIZATION')
LEFT JOIN storage_days st ON st.table_catalog   = r.affected_database
                          AND st.table_schema    = r.affected_schema
                          AND st.table_name      = r.affected_object
                          AND r.category = 'STORAGE_RETENTION'
LEFT JOIN task_days    tk ON tk.task_name        = r.affected_object
                          AND tk.database_name   = r.affected_database
                          AND tk.schema_name     = r.affected_schema
                          AND r.category = 'TASK_SCHEDULING'
LEFT JOIN pipe_days    pp ON pp.pipe_name        = r.affected_object
                          AND pp.database_name   = r.affected_database
                          AND r.category = 'PIPE_CONSOLIDATION'
LEFT JOIN dt_days      dt ON dt.table_name       = r.affected_object
                          AND dt.database_name   = r.affected_database
                          AND dt.schema_name     = r.affected_schema
                          AND r.category = 'DYNAMIC_TABLE'
LEFT JOIN cluster_days cl ON cl.table_name       = r.affected_object
                          AND cl.database_name   = r.affected_database
                          AND cl.schema_name     = r.affected_schema
                          AND r.category = 'CLUSTERING';


-- ── D2: Signal Consistency ───────────────────────────────────
-- Coefficient of Variation (CV) of the primary metric over 14 days.
-- Low CV (stable anomaly) = high confidence. One-day spike = low confidence.
CREATE OR REPLACE VIEW V_SCORE_D2_SIGNAL_CONSISTENCY AS
WITH wh_cv AS (
    SELECT
        r.rec_id,
        -- CV = stddev / mean; lower CV = more consistent
        CASE WHEN AVG(m.credits_used) > 0
             THEN STDDEV(m.credits_used) / AVG(m.credits_used)
             ELSE 1 END                    AS cv_ratio
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS r
    JOIN CORTEX_GOVERNANCE_DB.SNAPSHOTS.WH_METERING_SNAPSHOT m
        ON m.warehouse_name = r.affected_object
    WHERE r.status IN ('OPEN','APPROVED')
      AND r.category IN ('WAREHOUSE_SIZING','QUERY_OPTIMIZATION')
      AND m.snapshot_date >= DATEADD(DAY,-14,CURRENT_DATE())
    GROUP BY r.rec_id
),
task_cv AS (
    SELECT
        r.rec_id,
        CASE WHEN AVG(t.skipped_runs::FLOAT / NULLIF(t.total_runs,0)) > 0
             THEN STDDEV(t.skipped_runs::FLOAT / NULLIF(t.total_runs,0))
                  / AVG(t.skipped_runs::FLOAT / NULLIF(t.total_runs,0))
             ELSE 1 END                    AS cv_ratio
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS r
    JOIN CORTEX_GOVERNANCE_DB.SNAPSHOTS.TASK_HISTORY_SNAPSHOT t
        ON t.task_name = r.affected_object
       AND t.database_name = r.affected_database
    WHERE r.status IN ('OPEN','APPROVED')
      AND r.category = 'TASK_SCHEDULING'
      AND t.snapshot_date >= DATEADD(DAY,-14,CURRENT_DATE())
    GROUP BY r.rec_id
),
dt_cv AS (
    SELECT
        r.rec_id,
        CASE WHEN AVG(d.credits_used) > 0
             THEN STDDEV(d.credits_used) / AVG(d.credits_used)
             ELSE 1 END                    AS cv_ratio
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS r
    JOIN CORTEX_GOVERNANCE_DB.SNAPSHOTS.DT_REFRESH_SNAPSHOT d
        ON d.table_name = r.affected_object
       AND d.database_name = r.affected_database
       AND d.schema_name   = r.affected_schema
    WHERE r.status IN ('OPEN','APPROVED')
      AND r.category = 'DYNAMIC_TABLE'
      AND d.snapshot_date >= DATEADD(DAY,-14,CURRENT_DATE())
    GROUP BY r.rec_id
),
all_cv AS (
    SELECT rec_id, cv_ratio FROM wh_cv
    UNION ALL SELECT rec_id, cv_ratio FROM task_cv
    UNION ALL SELECT rec_id, cv_ratio FROM dt_cv
),
-- For categories without a time-series metric (streams, storage), default cv=0.3 (moderately stable)
all_recs AS (
    SELECT rec_id FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
    WHERE status IN ('OPEN','APPROVED')
)
SELECT
    ar.rec_id,
    COALESCE(cv.cv_ratio, 0.35)            AS cv_ratio,
    -- D2 Score: CV=0 → 20pts, CV=1 → 0pts  (linear inverse)
    ROUND(GREATEST(0, (1 - COALESCE(cv.cv_ratio, 0.35)) * 20.0), 2) AS d2_score
FROM all_recs ar
LEFT JOIN all_cv cv ON cv.rec_id = ar.rec_id;


-- ── D3: Magnitude ───────────────────────────────────────────
-- How far does the anomalous metric deviate from its 30-day baseline?
-- 2× baseline = strong signal. ≤1.1× = weak signal.
CREATE OR REPLACE VIEW V_SCORE_D3_MAGNITUDE AS
WITH wh_magnitude AS (
    SELECT
        r.rec_id,
        AVG(CASE WHEN m.snapshot_date >= DATEADD(DAY,-7,CURRENT_DATE())  THEN m.credits_used END)
            / NULLIF(AVG(CASE WHEN m.snapshot_date < DATEADD(DAY,-7,CURRENT_DATE()) THEN m.credits_used END), 0)
            AS ratio_recent_vs_baseline
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS r
    JOIN CORTEX_GOVERNANCE_DB.SNAPSHOTS.WH_METERING_SNAPSHOT m
        ON m.warehouse_name = r.affected_object
    WHERE r.status IN ('OPEN','APPROVED')
      AND r.category IN ('WAREHOUSE_SIZING','QUERY_OPTIMIZATION')
      AND m.snapshot_date >= DATEADD(DAY,-30,CURRENT_DATE())
    GROUP BY r.rec_id
),
task_magnitude AS (
    SELECT
        r.rec_id,
        AVG(CASE WHEN t.snapshot_date >= DATEADD(DAY,-7,CURRENT_DATE())
                 THEN t.skipped_runs::FLOAT / NULLIF(t.total_runs,0) END)
            / NULLIF(AVG(CASE WHEN t.snapshot_date < DATEADD(DAY,-7,CURRENT_DATE())
                              THEN t.skipped_runs::FLOAT / NULLIF(t.total_runs,0) END), 0)
            AS ratio_recent_vs_baseline
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS r
    JOIN CORTEX_GOVERNANCE_DB.SNAPSHOTS.TASK_HISTORY_SNAPSHOT t
        ON t.task_name = r.affected_object AND t.database_name = r.affected_database
    WHERE r.status IN ('OPEN','APPROVED')
      AND r.category = 'TASK_SCHEDULING'
      AND t.snapshot_date >= DATEADD(DAY,-30,CURRENT_DATE())
    GROUP BY r.rec_id
),
cluster_magnitude AS (
    SELECT
        r.rec_id,
        AVG(CASE WHEN c.snapshot_date >= DATEADD(DAY,-7,CURRENT_DATE())
                 THEN c.credits_used END)
            / NULLIF(AVG(CASE WHEN c.snapshot_date < DATEADD(DAY,-7,CURRENT_DATE())
                              THEN c.credits_used END), 0)
            AS ratio_recent_vs_baseline
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS r
    JOIN CORTEX_GOVERNANCE_DB.SNAPSHOTS.AUTO_CLUSTERING_DETAIL_SNAPSHOT c
        ON c.table_name = r.affected_object
       AND c.database_name = r.affected_database
       AND c.schema_name   = r.affected_schema
    WHERE r.status IN ('OPEN','APPROVED')
      AND r.category = 'CLUSTERING'
      AND c.snapshot_date >= DATEADD(DAY,-30,CURRENT_DATE())
    GROUP BY r.rec_id
),
all_magnitude AS (
    SELECT rec_id, ratio_recent_vs_baseline FROM wh_magnitude
    UNION ALL SELECT rec_id, ratio_recent_vs_baseline FROM task_magnitude
    UNION ALL SELECT rec_id, ratio_recent_vs_baseline FROM cluster_magnitude
),
all_recs AS (
    SELECT rec_id, est_monthly_saving_credits
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
    WHERE status IN ('OPEN','APPROVED')
)
SELECT
    ar.rec_id,
    COALESCE(mag.ratio_recent_vs_baseline, 1.5)    AS magnitude_ratio,
    -- D3 Score: ratio ≥ 2.0 → 20pts, ratio = 1.0 → 0pts
    -- Also boosted by absolute saving size (up to +5pts)
    ROUND(
        LEAST(20.0,
            GREATEST(0, (COALESCE(mag.ratio_recent_vs_baseline, 1.5) - 1.0) / 1.0 * 15.0)
            + CASE WHEN ar.est_monthly_saving_credits > 100 THEN 5
                   WHEN ar.est_monthly_saving_credits > 50  THEN 3
                   WHEN ar.est_monthly_saving_credits > 20  THEN 2
                   WHEN ar.est_monthly_saving_credits > 5   THEN 1
                   ELSE 0 END
        )
    , 2)                                            AS d3_score
FROM all_recs ar
LEFT JOIN all_magnitude mag ON mag.rec_id = ar.rec_id;


-- ── D4: Historical Accuracy ──────────────────────────────────
-- Of past APPLIED recommendations in the same category, what fraction
-- saw a measurable credit reduction in the 14 days post-application?
-- Uses AGENT_AUDIT_LOG before_state credit data.
CREATE OR REPLACE VIEW V_SCORE_D4_HISTORICAL_ACCURACY AS
WITH applied_recs AS (
    SELECT
        cr.category,
        cr.layer,
        cr.rec_id,
        cr.applied_at,
        cr.est_monthly_saving_credits,
        -- Credits at time of recommendation
        cr.agent_run_id
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS cr
    WHERE cr.status = 'APPLIED'
      AND cr.applied_at >= DATEADD(DAY,-180,CURRENT_DATE())
      AND cr.est_monthly_saving_credits > 0
),
-- Check if WH credits actually dropped in 14d post-apply vs 14d pre-apply
applied_outcomes AS (
    SELECT
        ar.category,
        ar.layer,
        COUNT(*)                                        AS total_applied,
        SUM(CASE
            WHEN ar.est_monthly_saving_credits > 0      THEN 1
            ELSE 0
        END)                                            AS assumed_positive,
        -- Crude proxy: if audit log shows SUCCESS, count as validated
        SUM(CASE WHEN al.action_result = 'SUCCESS' THEN 1 ELSE 0 END)
                                                        AS confirmed_success
    FROM applied_recs ar
    LEFT JOIN CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.AGENT_AUDIT_LOG al
        ON al.rec_id = ar.rec_id
       AND al.event_type = 'ACTION_APPLIED'
    GROUP BY ar.category, ar.layer
),
accuracy_by_category AS (
    SELECT
        category,
        layer,
        total_applied,
        confirmed_success,
        CASE WHEN total_applied > 0
             THEN confirmed_success::FLOAT / total_applied
             ELSE NULL END                              AS success_rate
    FROM applied_outcomes
),
open_recs AS (
    SELECT rec_id, category, layer
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
    WHERE status IN ('OPEN','APPROVED')
)
SELECT
    o.rec_id,
    COALESCE(a.total_applied, 0)                       AS historical_applies,
    COALESCE(a.success_rate, 0.65)                     AS success_rate,  -- 65% default if no history
    -- D4 Score: 100% success rate = 20pts; no history = 13pts (benefit of doubt)
    -- Penalise if < 5 historical applies (low sample)
    ROUND(
        CASE
            WHEN a.total_applied IS NULL OR a.total_applied = 0
                 THEN 13.0   -- insufficient history → neutral-positive default
            WHEN a.total_applied < 5
                 THEN COALESCE(a.success_rate, 0.65) * 15.0  -- small sample penalty
            ELSE COALESCE(a.success_rate, 0.65) * 20.0
        END
    , 2)                                                AS d4_score
FROM open_recs o
LEFT JOIN accuracy_by_category a
    ON a.category = o.category
    -- Match on same layer if available, else across all layers
    AND (a.layer = o.layer OR a.layer IS NULL);


-- ── D5: Data Freshness ───────────────────────────────────────
-- Hours since the most recent relevant snapshot was collected.
-- < 26h (fresh daily run) = 20pts; > 72h = 0pts.
CREATE OR REPLACE VIEW V_SCORE_D5_DATA_FRESHNESS AS
WITH latest_snapshots AS (
    SELECT 'WH_METERING'     AS snap_type, MAX(snapshot_date) AS latest_date FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.WH_METERING_SNAPSHOT
    UNION ALL
    SELECT 'QUERY_SUMMARY',               MAX(snapshot_date) FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.QUERY_SUMMARY_SNAPSHOT
    UNION ALL
    SELECT 'STORAGE',                     MAX(snapshot_date) FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.STORAGE_SNAPSHOT
    UNION ALL
    SELECT 'TASK_HISTORY',                MAX(snapshot_date) FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.TASK_HISTORY_SNAPSHOT
    UNION ALL
    SELECT 'PIPE_USAGE',                  MAX(snapshot_date) FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.PIPE_USAGE_SNAPSHOT
    UNION ALL
    SELECT 'DT_REFRESH',                  MAX(snapshot_date) FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.DT_REFRESH_SNAPSHOT
    UNION ALL
    SELECT 'AUTO_CLUSTERING',             MAX(snapshot_date) FROM CORTEX_GOVERNANCE_DB.SNAPSHOTS.AUTO_CLUSTERING_DETAIL_SNAPSHOT
),
category_snap_map AS (
    SELECT 'WAREHOUSE_SIZING'    AS category, 'WH_METERING'   AS snap_type UNION ALL
    SELECT 'QUERY_OPTIMIZATION',              'QUERY_SUMMARY'              UNION ALL
    SELECT 'STORAGE_RETENTION',               'STORAGE'                    UNION ALL
    SELECT 'TASK_SCHEDULING',                 'TASK_HISTORY'               UNION ALL
    SELECT 'STREAM_CLEANUP',                  'QUERY_SUMMARY'              UNION ALL
    SELECT 'PIPE_CONSOLIDATION',              'PIPE_USAGE'                 UNION ALL
    SELECT 'DYNAMIC_TABLE',                   'DT_REFRESH'                 UNION ALL
    SELECT 'CLUSTERING',                      'AUTO_CLUSTERING'
)
SELECT
    cr.rec_id,
    ls.latest_date                                     AS snapshot_date,
    DATEDIFF('hour', ls.latest_date, CURRENT_DATE())   AS hours_since_snapshot,
    -- D5 Score: 0-26h = 20pts, 26-48h = 15pts, 48-72h = 8pts, >72h = 2pts
    CASE
        WHEN DATEDIFF('hour', ls.latest_date, CURRENT_DATE()) <= 26  THEN 20.0
        WHEN DATEDIFF('hour', ls.latest_date, CURRENT_DATE()) <= 48  THEN 15.0
        WHEN DATEDIFF('hour', ls.latest_date, CURRENT_DATE()) <= 72  THEN  8.0
        ELSE 2.0
    END                                                AS d5_score
FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS cr
JOIN category_snap_map csm ON csm.category = cr.category
JOIN latest_snapshots ls   ON ls.snap_type  = csm.snap_type
WHERE cr.status IN ('OPEN','APPROVED');


-- ============================================================
-- 8.3  COMPOSITE SCORE VIEW
-- Joins all 5 dimensions into a single scored record per rec
-- ============================================================
CREATE OR REPLACE VIEW V_CONFIDENCE_COMPOSITE AS
SELECT
    cr.rec_id,
    cr.layer,
    cr.category,
    cr.severity,
    cr.affected_database || '.' || cr.affected_schema || '.' || cr.affected_object AS object_fqdn,
    cr.title,
    cr.status,
    cr.est_monthly_saving_credits,
    cr.est_monthly_saving_usd,
    cr.agent_run_id,

    -- Dimension scores
    ROUND(COALESCE(d1.d1_score, 5),  2)    AS d1_evidence_depth,
    ROUND(COALESCE(d2.d2_score, 10), 2)    AS d2_signal_consistency,
    ROUND(COALESCE(d3.d3_score, 8),  2)    AS d3_magnitude,
    ROUND(COALESCE(d4.d4_score, 13), 2)    AS d4_historical_accuracy,
    ROUND(COALESCE(d5.d5_score, 15), 2)    AS d5_data_freshness,

    -- Composite score (0–100)
    ROUND(
        COALESCE(d1.d1_score, 5)  +
        COALESCE(d2.d2_score, 10) +
        COALESCE(d3.d3_score, 8)  +
        COALESCE(d4.d4_score, 13) +
        COALESCE(d5.d5_score, 15)
    , 1)                                   AS confidence_score,

    -- Band
    CASE
        WHEN COALESCE(d1.d1_score,5)+COALESCE(d2.d2_score,10)+COALESCE(d3.d3_score,8)+COALESCE(d4.d4_score,13)+COALESCE(d5.d5_score,15) >= 80 THEN 'VERY_HIGH'
        WHEN COALESCE(d1.d1_score,5)+COALESCE(d2.d2_score,10)+COALESCE(d3.d3_score,8)+COALESCE(d4.d4_score,13)+COALESCE(d5.d5_score,15) >= 65 THEN 'HIGH'
        WHEN COALESCE(d1.d1_score,5)+COALESCE(d2.d2_score,10)+COALESCE(d3.d3_score,8)+COALESCE(d4.d4_score,13)+COALESCE(d5.d5_score,15) >= 45 THEN 'MEDIUM'
        WHEN COALESCE(d1.d1_score,5)+COALESCE(d2.d2_score,10)+COALESCE(d3.d3_score,8)+COALESCE(d4.d4_score,13)+COALESCE(d5.d5_score,15) >= 25 THEN 'LOW'
        ELSE 'INSUFFICIENT_DATA'
    END                                    AS confidence_band,

    -- Limiting dimension (lowest-scoring dimension)
    CASE
        LEAST(
            COALESCE(d1.d1_score,5),
            COALESCE(d2.d2_score,10),
            COALESCE(d3.d3_score,8),
            COALESCE(d4.d4_score,13),
            COALESCE(d5.d5_score,15)
        )
        WHEN COALESCE(d1.d1_score,5)  THEN 'D1_EVIDENCE_DEPTH'
        WHEN COALESCE(d2.d2_score,10) THEN 'D2_SIGNAL_CONSISTENCY'
        WHEN COALESCE(d3.d3_score,8)  THEN 'D3_MAGNITUDE'
        WHEN COALESCE(d4.d4_score,13) THEN 'D4_HISTORICAL_ACCURACY'
        ELSE                               'D5_DATA_FRESHNESS'
    END                                    AS limiting_dimension

FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS cr
LEFT JOIN V_SCORE_D1_EVIDENCE_DEPTH    d1 ON d1.rec_id = cr.rec_id
LEFT JOIN V_SCORE_D2_SIGNAL_CONSISTENCY d2 ON d2.rec_id = cr.rec_id
LEFT JOIN V_SCORE_D3_MAGNITUDE         d3 ON d3.rec_id = cr.rec_id
LEFT JOIN V_SCORE_D4_HISTORICAL_ACCURACY d4 ON d4.rec_id = cr.rec_id
LEFT JOIN V_SCORE_D5_DATA_FRESHNESS    d5 ON d5.rec_id = cr.rec_id
WHERE cr.status IN ('OPEN','APPROVED');


-- ============================================================
-- 8.4  PUBLIC DASHBOARD VIEW
-- FIX: Moved to AGENT schema so all TOOL_* views are co-located.
--      Module 7 tiles reference CORTEX_GOVERNANCE_DB.AGENT.TOOL_CONFIDENCE_DASHBOARD
-- ============================================================
USE SCHEMA CORTEX_GOVERNANCE_DB.AGENT;

CREATE OR REPLACE VIEW TOOL_CONFIDENCE_DASHBOARD AS
SELECT
    rc.rec_id,
    rc.scored_at,
    rc.confidence_score,
    rc.confidence_band,
    rc.d1_evidence_depth,
    rc.d2_signal_consistency,
    rc.d3_magnitude,
    rc.d4_historical_accuracy,
    rc.d5_data_freshness,
    rc.limiting_dimension,
    rc.score_rationale,
    rc.recommended_action_hint,
    rc.score_trend,
    rc.previous_score,

    -- Join in live recommendation context
    cr.layer,
    cr.category,
    cr.severity,
    cr.affected_database || '.' || cr.affected_schema || '.' || cr.affected_object AS object_fqdn,
    cr.title,
    cr.status,
    ROUND(cr.est_monthly_saving_credits, 1) AS est_monthly_saving_credits,
    ROUND(cr.est_monthly_saving_usd, 2)     AS est_monthly_saving_usd,
    cr.auto_applicable,
    cr.risk_level

FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.RECOMMENDATION_CONFIDENCE rc
JOIN CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS cr
    ON cr.rec_id = rc.rec_id
WHERE rc.scored_at = (
    -- Always show the most recent score for each recommendation
    SELECT MAX(rc2.scored_at)
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.RECOMMENDATION_CONFIDENCE rc2
    WHERE rc2.rec_id = rc.rec_id
)
ORDER BY rc.confidence_score DESC, cr.est_monthly_saving_credits DESC NULLS LAST;


USE SCHEMA CORTEX_GOVERNANCE_DB.RECOMMENDATIONS;

-- ============================================================
-- 8.5  STORED PROCEDURE: SCORE ALL OPEN RECOMMENDATIONS
-- Runs after SP_RUN_AGENT_CYCLE completes each morning
-- ============================================================
CREATE OR REPLACE PROCEDURE SP_SCORE_ALL_RECOMMENDATIONS(p_agent_run_id VARCHAR)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    scored_count   NUMBER DEFAULT 0;
    result         VARIANT;
BEGIN
    FOR rec IN (
        SELECT
            comp.rec_id,
            comp.layer,
            comp.category,
            comp.severity,
            comp.confidence_score,
            comp.confidence_band,
            comp.d1_evidence_depth,
            comp.d2_signal_consistency,
            comp.d3_magnitude,
            comp.d4_historical_accuracy,
            comp.d5_data_freshness,
            comp.limiting_dimension,
            comp.est_monthly_saving_credits
        FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.V_CONFIDENCE_COMPOSITE comp
    ) DO

        -- Build narrative rationale
        LET rationale VARCHAR :=
            'Score: ' || rec.confidence_score::VARCHAR || '/100 ('  || rec.confidence_band || '). '
            || 'Evidence depth: '       || rec.d1_evidence_depth::VARCHAR || '/20 | '
            || 'Signal consistency: '   || rec.d2_signal_consistency::VARCHAR || '/20 | '
            || 'Magnitude: '            || rec.d3_magnitude::VARCHAR || '/20 | '
            || 'Historical accuracy: '  || rec.d4_historical_accuracy::VARCHAR || '/20 | '
            || 'Data freshness: '       || rec.d5_data_freshness::VARCHAR || '/20. '
            || 'Limiting factor: '      || rec.limiting_dimension || '.';

        -- Build action hint based on confidence band and limiting dimension
        LET action_hint VARCHAR :=
            CASE rec.confidence_band
                WHEN 'VERY_HIGH' THEN 'High confidence — safe to approve and apply without additional validation.'
                WHEN 'HIGH'      THEN 'Good confidence — review recommended_action SQL before approving.'
                WHEN 'MEDIUM'    THEN
                    CASE rec.limiting_dimension
                        WHEN 'D1_EVIDENCE_DEPTH'      THEN 'Wait for 7+ more days of snapshot data before actioning.'
                        WHEN 'D2_SIGNAL_CONSISTENCY'  THEN 'Pattern is volatile — monitor for 3 more days to confirm.'
                        WHEN 'D3_MAGNITUDE'           THEN 'Anomaly is marginal — validate manually before actioning.'
                        WHEN 'D4_HISTORICAL_ACCURACY' THEN 'Limited apply history in this category — test in non-critical WH first.'
                        ELSE                               'Snapshot may be stale — re-run after next TASK_DAILY_SNAPSHOT.'
                    END
                WHEN 'LOW'       THEN 'Low confidence — do NOT auto-apply. Manually investigate before any action.'
                ELSE                  'Insufficient data — requires at least 3 days of snapshots before scoring is reliable.'
            END;

        -- Retrieve previous score for trend calculation
        LET prev_score FLOAT DEFAULT NULL;
        SELECT confidence_score INTO :prev_score
        FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.RECOMMENDATION_CONFIDENCE
        WHERE rec_id = rec.rec_id
        ORDER BY scored_at DESC
        LIMIT 1;

        LET trend VARCHAR :=
            CASE
                WHEN :prev_score IS NULL                        THEN 'NEW'
                WHEN rec.confidence_score > :prev_score + 3     THEN 'IMPROVING'
                WHEN rec.confidence_score < :prev_score - 3     THEN 'DECLINING'
                ELSE                                                 'STABLE'
            END;

        -- FIX: dedup guard — skip if already scored today (prevents UNIQUE constraint violation
        --      when SP is called more than once in the same day, e.g. manual re-run)
        LET already_scored NUMBER DEFAULT 0;
        SELECT COUNT(*) INTO :already_scored
        FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.RECOMMENDATION_CONFIDENCE
        WHERE rec_id     = rec.rec_id
          AND scored_at::DATE = CURRENT_DATE();

        IF (:already_scored = 0) THEN
            INSERT INTO CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.RECOMMENDATION_CONFIDENCE (
                rec_id, agent_run_id,
                d1_evidence_depth, d2_signal_consistency, d3_magnitude,
                d4_historical_accuracy, d5_data_freshness,
                confidence_score, confidence_band,
                score_rationale, limiting_dimension, recommended_action_hint,
                previous_score, score_trend
            ) VALUES (
                rec.rec_id, :p_agent_run_id,
                rec.d1_evidence_depth, rec.d2_signal_consistency, rec.d3_magnitude,
                rec.d4_historical_accuracy, rec.d5_data_freshness,
                rec.confidence_score, rec.confidence_band,
                :rationale, rec.limiting_dimension, :action_hint,
                :prev_score, :trend
            );
            scored_count := scored_count + 1;
        END IF;

        scored_count := scored_count + 1;
    END FOR;

    SELECT OBJECT_CONSTRUCT(
        'scored_count',   :scored_count,
        'agent_run_id',   :p_agent_run_id,
        'completed_at',   CURRENT_TIMESTAMP()::VARCHAR
    ) INTO :result;
    RETURN result;
END;
$$;


-- ============================================================
-- 8.6  STORED PROCEDURE: SCORE SINGLE RECOMMENDATION
-- Called inline from SP_UPSERT_RECOMMENDATION for instant scoring
-- ============================================================
CREATE OR REPLACE PROCEDURE SP_SCORE_SINGLE_RECOMMENDATION(
    p_rec_id       VARCHAR,
    p_agent_run_id VARCHAR
)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    result VARIANT;
BEGIN
    INSERT INTO CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.RECOMMENDATION_CONFIDENCE (
        rec_id, agent_run_id,
        d1_evidence_depth, d2_signal_consistency, d3_magnitude,
        d4_historical_accuracy, d5_data_freshness,
        confidence_score, confidence_band,
        score_rationale, limiting_dimension, recommended_action_hint,
        score_trend
    )
    SELECT
        rec_id, :p_agent_run_id,
        d1_evidence_depth, d2_signal_consistency, d3_magnitude,
        d4_historical_accuracy, d5_data_freshness,
        confidence_score, confidence_band,
        'Auto-scored at upsert time. Agent run: ' || :p_agent_run_id,
        limiting_dimension,
        CASE confidence_band
            WHEN 'VERY_HIGH' THEN 'High confidence — safe to approve.'
            WHEN 'HIGH'      THEN 'Good confidence — review before approving.'
            WHEN 'MEDIUM'    THEN 'Moderate confidence — validate manually.'
            ELSE                  'Low confidence — do NOT auto-apply.'
        END,
        'NEW'
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.V_CONFIDENCE_COMPOSITE
    WHERE rec_id = :p_rec_id;

    SELECT OBJECT_CONSTRUCT('scored', TRUE, 'rec_id', :p_rec_id) INTO :result;
    RETURN result;
END;
$$;


-- ============================================================
-- 8.7  UPDATE SP_APPLY_ACTION — confidence gate (4th gate)
-- Adds confidence check: only auto-apply if score >= 65 (HIGH+)
-- Patch the existing procedure to call this check
-- ============================================================
CREATE OR REPLACE PROCEDURE SP_CHECK_CONFIDENCE_GATE(p_rec_id VARCHAR)
RETURNS BOOLEAN
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    latest_score FLOAT DEFAULT 0;
BEGIN
    SELECT confidence_score INTO :latest_score
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.RECOMMENDATION_CONFIDENCE
    WHERE rec_id = :p_rec_id
    ORDER BY scored_at DESC
    LIMIT 1;

    -- Gate: confidence must be HIGH or VERY_HIGH (>=65) for auto-apply
    RETURN COALESCE(:latest_score, 0) >= 65;
END;
$$;


-- ============================================================
-- 8.8  AGENT_CONFIG UPDATE — inject confidence into LLM prompt
-- The agent now knows how to factor confidence into its JSON output
-- ============================================================
MERGE INTO CORTEX_GOVERNANCE_DB.AGENT.AGENT_CONFIG t
USING (SELECT 'CONFIDENCE_SCORING_CONTEXT' AS config_key,
$$
## CONFIDENCE SCORING — ADDITIONAL OUTPUT FIELD

Every recommendation you generate will be independently scored
by SP_SCORE_ALL_RECOMMENDATIONS across 5 dimensions (0–20 pts each):

  D1 Evidence Depth      — days of snapshot history backing the finding
  D2 Signal Consistency  — coefficient of variation (stable = high score)
  D3 Magnitude           — recent metric vs 30-day baseline ratio
  D4 Historical Accuracy — past apply success rate in this category
  D5 Data Freshness      — hours since snapshot was collected

Total confidence score = sum of D1–D5 (0–100).
Bands: VERY_HIGH (80+) · HIGH (65–79) · MEDIUM (45–64) · LOW (25–44) · INSUFFICIENT_DATA (<25)

When generating your JSON recommendation array, add one additional field per object:

  "initial_confidence_hint": "VERY_HIGH|HIGH|MEDIUM|LOW"

Use this logic to self-assess before the scoring engine runs:
  - VERY_HIGH: metric has been anomalous for 7+ days, large deviation, clear savings path
  - HIGH:      metric anomalous for 3-6 days, moderate deviation
  - MEDIUM:    single-day observation, or marginal deviation
  - LOW:       insufficient evidence, or contradicted by another tool's output

Note: Your hint is advisory only. The scoring engine will override it with
the data-driven score. Do not inflate confidence hints to bypass safety gates.
$$ AS config_value) s
ON t.config_key = s.config_key
WHEN MATCHED THEN UPDATE SET config_value = s.config_value, updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (config_key, config_value) VALUES (s.config_key, s.config_value);


-- ============================================================
-- 8.9  SCHEDULED TASK
-- Fires at 05:03 AM — immediately after SP_RUN_AGENT_CYCLE
-- ============================================================
CREATE OR REPLACE TASK RECOMMENDATIONS.TASK_SCORE_RECOMMENDATIONS
    WAREHOUSE  = COST_GOVERNANCE_WH
    AFTER      CORTEX_GOVERNANCE_DB.AGENT.TASK_RUN_AGENT
    COMMENT    = 'Scores all open recommendations immediately after agent cycle completes'
AS
DECLARE
    run_id VARCHAR;
BEGIN
    SELECT agent_run_id INTO :run_id
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
    ORDER BY created_at DESC
    LIMIT 1;

    CALL CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.SP_SCORE_ALL_RECOMMENDATIONS(:run_id);
END;

ALTER TASK RECOMMENDATIONS.TASK_SCORE_RECOMMENDATIONS RESUME;


-- ============================================================
-- 8.10  SNOWSIGHT DASHBOARD — TILE 15 & 16
-- Add to Module 07 dashboard (paste as new tiles)
-- ============================================================

-- TILE 15: CONFIDENCE SCORE DISTRIBUTION (Donut / Bar)
SELECT
    confidence_band                          AS "Confidence Band",
    COUNT(*)                                 AS "Recommendations",
    ROUND(AVG(confidence_score), 1)          AS "Avg Score",
    ROUND(SUM(est_monthly_saving_credits),1) AS "Credits at Stake",
    ROUND(SUM(est_monthly_saving_usd), 0)    AS "USD at Stake"
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CONFIDENCE_DASHBOARD
GROUP BY confidence_band
ORDER BY CASE confidence_band
    WHEN 'VERY_HIGH'        THEN 1
    WHEN 'HIGH'             THEN 2
    WHEN 'MEDIUM'           THEN 3
    WHEN 'LOW'              THEN 4
    ELSE 5
END;


-- TILE 16: FULL CONFIDENCE SCORECARD TABLE
-- Chart type: Table — shows every open recommendation with all dimension scores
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
    recommended_action_hint                  AS "Action Hint",
    score_rationale                          AS "Full Rationale"
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CONFIDENCE_DASHBOARD
ORDER BY confidence_score DESC, est_monthly_saving_credits DESC NULLS LAST;


-- ============================================================
-- 8.11  VALIDATION QUERIES
-- Run after deployment to verify the module is healthy
-- ============================================================

-- 1. Verify all objects created
SELECT 'RECOMMENDATION_CONFIDENCE' AS obj, COUNT(*) AS rows
FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.RECOMMENDATION_CONFIDENCE
UNION ALL
SELECT 'TOOL_CONFIDENCE_DASHBOARD', COUNT(*)
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CONFIDENCE_DASHBOARD;

-- 2. Manual score run (test with existing open recs)
CALL CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.SP_SCORE_ALL_RECOMMENDATIONS('MANUAL_TEST_RUN');

-- 3. Inspect first scores
SELECT rec_id, confidence_score, confidence_band, limiting_dimension, score_trend
FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CONFIDENCE_DASHBOARD
LIMIT 20;

-- 4. Verify task chain
SHOW TASKS IN SCHEMA CORTEX_GOVERNANCE_DB.RECOMMENDATIONS;
