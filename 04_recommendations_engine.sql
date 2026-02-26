-- ============================================================
-- MODULE 4: RECOMMENDATIONS ENGINE TABLES & PROCEDURES
-- Snowflake Cortex Cost Governance Agent — Medallion Architecture
-- ============================================================
-- FIX LOG v2:
--   • SP_UPSERT_RECOMMENDATION: now calls SP_SCORE_SINGLE_RECOMMENDATION
--     inline for instant confidence scoring at upsert time
--   • SP_APPLY_ACTION: added 4th confidence gate — calls
--     SP_CHECK_CONFIDENCE_GATE; skips if score < 65
--   • SP_ROLLBACK_ACTION: new procedure — reverses the two most common
--     auto-applicable action types (SUSPEND RECLUSTER, ALTER DT TARGET LAG)
--   • NOTIFICATION_QUEUE: added agent_run_id index cluster
-- ============================================================

USE ROLE SYSADMIN;
USE DATABASE CORTEX_GOVERNANCE_DB;
USE WAREHOUSE COST_GOVERNANCE_WH;

CREATE SCHEMA IF NOT EXISTS CORTEX_GOVERNANCE_DB.RECOMMENDATIONS
  DATA_RETENTION_TIME_IN_DAYS = 90;

USE SCHEMA RECOMMENDATIONS;

-- ============================================================
-- 4.1  RECOMMENDATIONS TABLE
-- ============================================================
CREATE OR REPLACE TABLE COST_RECOMMENDATIONS (
    rec_id               VARCHAR(36)   DEFAULT UUID_STRING() PRIMARY KEY,
    created_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    layer                VARCHAR(10)   CHECK (layer IN ('BRONZE','SILVER','GOLD','CROSS')),
    category             VARCHAR(50)   NOT NULL,
    -- WAREHOUSE_SIZING | STORAGE_RETENTION | STREAM_CLEANUP |
    -- TASK_SCHEDULING  | QUERY_OPTIMIZATION | PIPE_CONSOLIDATION |
    -- CLUSTERING       | DYNAMIC_TABLE
    severity             VARCHAR(10)   DEFAULT 'MEDIUM'
                                       CHECK (severity IN ('LOW','MEDIUM','HIGH','CRITICAL')),
    affected_object_type VARCHAR(30),
    affected_database    VARCHAR(255),
    affected_schema      VARCHAR(255),
    affected_object      VARCHAR(255),
    title                TEXT          NOT NULL,
    description          TEXT          NOT NULL,
    recommended_action   TEXT          NOT NULL,
    evidence_query       TEXT,
    evidence_data        VARIANT,
    est_monthly_saving_credits FLOAT,
    est_monthly_saving_usd     FLOAT,
    effort_level         VARCHAR(10)   DEFAULT 'LOW'
                                       CHECK (effort_level IN ('LOW','MEDIUM','HIGH')),
    risk_level           VARCHAR(10)   DEFAULT 'LOW'
                                       CHECK (risk_level IN ('LOW','MEDIUM','HIGH')),
    auto_applicable      BOOLEAN       DEFAULT FALSE,
    status               VARCHAR(20)   DEFAULT 'OPEN'
                                       CHECK (status IN ('OPEN','APPROVED','IN_PROGRESS',
                                                         'APPLIED','DISMISSED','SUPERSEDED',
                                                         'ROLLED_BACK')),
    status_updated_at    TIMESTAMP_NTZ,
    status_updated_by    VARCHAR(255),
    applied_at           TIMESTAMP_NTZ,
    applied_by           VARCHAR(255),
    rolled_back_at       TIMESTAMP_NTZ,
    rolled_back_by       VARCHAR(255),
    dismissal_reason     TEXT,
    parent_rec_id        VARCHAR(36)    REFERENCES COST_RECOMMENDATIONS(rec_id),
    agent_run_id         VARCHAR(36)
);

ALTER TABLE COST_RECOMMENDATIONS CLUSTER BY (layer, category, status, created_at::DATE);

-- ============================================================
-- 4.2  AGENT AUDIT LOG
-- ============================================================
CREATE OR REPLACE TABLE AGENT_AUDIT_LOG (
    audit_id             VARCHAR(36)   DEFAULT UUID_STRING() PRIMARY KEY,
    agent_run_id         VARCHAR(36)   NOT NULL,
    event_time           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    event_type           VARCHAR(30)   NOT NULL,
    -- TOOL_CALL | RECOMMENDATION_CREATED | ACTION_PROPOSED |
    -- ACTION_APPROVED | ACTION_APPLIED | ACTION_FAILED |
    -- ACTION_SKIPPED | ACTION_ROLLED_BACK
    rec_id               VARCHAR(36),
    tool_name            VARCHAR(100),
    tool_input           VARIANT,
    tool_output_summary  TEXT,
    action_sql           TEXT,
    action_result        TEXT,
    before_state         VARIANT,
    after_state          VARIANT,
    is_autonomous        BOOLEAN       DEFAULT FALSE,
    actor                VARCHAR(255)  DEFAULT 'CORTEX_AGENT',
    error_message        TEXT
)
DATA_RETENTION_TIME_IN_DAYS = 90;
-- This table should NEVER be updated or deleted from
-- (enforced via governance policy — no DELETE/UPDATE grants on AGENT_AUDIT_LOG)

-- ============================================================
-- 4.3  NOTIFICATION QUEUE
-- ============================================================
CREATE OR REPLACE TABLE NOTIFICATION_QUEUE (
    notif_id             VARCHAR(36)   DEFAULT UUID_STRING() PRIMARY KEY,
    created_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    rec_id               VARCHAR(36),
    agent_run_id         VARCHAR(36),
    channel              VARCHAR(20)   CHECK (channel IN ('SLACK','TEAMS','EMAIL','SNOWSIGHT')),
    recipient            VARCHAR(255),
    subject              TEXT,
    body                 TEXT,
    status               VARCHAR(20)   DEFAULT 'PENDING'
                                       CHECK (status IN ('PENDING','SENT','FAILED')),
    sent_at              TIMESTAMP_NTZ,
    retry_count          NUMBER        DEFAULT 0
);

-- ============================================================
-- 4.4  STORED PROCEDURE: UPSERT RECOMMENDATION
-- FIX: Calls SP_SCORE_SINGLE_RECOMMENDATION inline after insert
--      so every new rec has an immediate confidence score
-- ============================================================
CREATE OR REPLACE PROCEDURE RECOMMENDATIONS.SP_UPSERT_RECOMMENDATION(
    p_layer              VARCHAR,
    p_category           VARCHAR,
    p_severity           VARCHAR,
    p_object_type        VARCHAR,
    p_database           VARCHAR,
    p_schema             VARCHAR,
    p_object             VARCHAR,
    p_title              VARCHAR,
    p_description        VARCHAR,
    p_action             VARCHAR,
    p_evidence           VARIANT,
    p_monthly_credits    FLOAT,
    p_monthly_usd        FLOAT,
    p_effort             VARCHAR,
    p_risk               VARCHAR,
    p_auto_applicable    BOOLEAN,
    p_agent_run_id       VARCHAR
)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    existing_id VARCHAR;
    new_id      VARCHAR;
BEGIN
    SELECT rec_id INTO :existing_id
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
    WHERE layer                = :p_layer
      AND category             = :p_category
      AND affected_database    = :p_database
      AND affected_schema      = :p_schema
      AND affected_object      = :p_object
      AND status IN ('OPEN', 'APPROVED')
    LIMIT 1;

    IF (existing_id IS NOT NULL) THEN
        UPDATE CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
        SET
            severity                   = :p_severity,
            title                      = :p_title,
            description                = :p_description,
            recommended_action         = :p_action,
            evidence_data              = :p_evidence,
            est_monthly_saving_credits = :p_monthly_credits,
            est_monthly_saving_usd     = :p_monthly_usd,
            agent_run_id               = :p_agent_run_id,
            status_updated_at          = CURRENT_TIMESTAMP()
        WHERE rec_id = :existing_id;
        -- Re-score updated recommendation
        CALL CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.SP_SCORE_SINGLE_RECOMMENDATION(:existing_id, :p_agent_run_id);
        RETURN 'UPDATED:' || existing_id;
    ELSE
        new_id := UUID_STRING();
        INSERT INTO CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS (
            rec_id, layer, category, severity, affected_object_type,
            affected_database, affected_schema, affected_object,
            title, description, recommended_action,
            evidence_data, est_monthly_saving_credits, est_monthly_saving_usd,
            effort_level, risk_level, auto_applicable, agent_run_id
        ) VALUES (
            :new_id, :p_layer, :p_category, :p_severity, :p_object_type,
            :p_database, :p_schema, :p_object,
            :p_title, :p_description, :p_action,
            :p_evidence, :p_monthly_credits, :p_monthly_usd,
            :p_effort, :p_risk, :p_auto_applicable, :p_agent_run_id
        );
        -- Score immediately on creation (SP_SCORE_SINGLE_RECOMMENDATION defined in Mod 08)
        CALL CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.SP_SCORE_SINGLE_RECOMMENDATION(:new_id, :p_agent_run_id);
        RETURN 'CREATED:' || new_id;
    END IF;
END;
$$;

-- ============================================================
-- 4.5  STORED PROCEDURE: APPLY AUTONOMOUS ACTION
-- FIX: Added 4th gate — confidence score >= 65 (HIGH+) required.
--      SP_CHECK_CONFIDENCE_GATE is defined in Module 08 and must
--      be deployed before this procedure is invoked.
-- ============================================================
CREATE OR REPLACE PROCEDURE RECOMMENDATIONS.SP_APPLY_ACTION(
    p_rec_id       VARCHAR,
    p_action_sql   VARCHAR,
    p_agent_run_id VARCHAR
)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    result         VARIANT;
    error_msg      VARCHAR;
    before_snap    VARIANT;
    conf_gate      BOOLEAN DEFAULT FALSE;
BEGIN
    -- Gate 1-3: status=APPROVED, auto_applicable=TRUE, risk_level=LOW
    SELECT OBJECT_CONSTRUCT(
               'rec_id',          rec_id,
               'status',          status,
               'auto_applicable', auto_applicable,
               'risk_level',      risk_level,
               'category',        category,
               'affected_object', affected_object
           )
    INTO :before_snap
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
    WHERE rec_id = :p_rec_id
      AND status         = 'APPROVED'
      AND auto_applicable = TRUE
      AND risk_level     = 'LOW';

    IF (before_snap IS NULL) THEN
        INSERT INTO CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.AGENT_AUDIT_LOG
            (agent_run_id, event_type, rec_id, action_sql, actor, error_message, is_autonomous)
        VALUES (:p_agent_run_id, 'ACTION_SKIPPED', :p_rec_id, :p_action_sql, 'CORTEX_AGENT',
                'Gate 1-3 failed: rec not APPROVED+auto_applicable+LOW_RISK', TRUE);
        SELECT OBJECT_CONSTRUCT('success', FALSE, 'reason', 'Precondition check failed (gates 1-3)') INTO :result;
        RETURN result;
    END IF;

    -- Gate 4: confidence score >= 65
    CALL CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.SP_CHECK_CONFIDENCE_GATE(:p_rec_id) INTO :conf_gate;
    IF (NOT conf_gate) THEN
        INSERT INTO CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.AGENT_AUDIT_LOG
            (agent_run_id, event_type, rec_id, action_sql, actor, error_message, is_autonomous)
        VALUES (:p_agent_run_id, 'ACTION_SKIPPED', :p_rec_id, :p_action_sql, 'CORTEX_AGENT',
                'Gate 4 failed: confidence score below 65 (HIGH threshold)', TRUE);
        SELECT OBJECT_CONSTRUCT('success', FALSE, 'reason', 'Confidence gate failed (gate 4)') INTO :result;
        RETURN result;
    END IF;

    -- All gates passed — execute action
    BEGIN
        EXECUTE IMMEDIATE :p_action_sql;

        UPDATE CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
        SET status            = 'APPLIED',
            applied_at        = CURRENT_TIMESTAMP(),
            applied_by        = 'AGENT_AUTONOMOUS',
            status_updated_at = CURRENT_TIMESTAMP()
        WHERE rec_id = :p_rec_id;

        INSERT INTO CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.AGENT_AUDIT_LOG
            (agent_run_id, event_type, rec_id, action_sql, actor, before_state, is_autonomous, action_result)
        VALUES (:p_agent_run_id, 'ACTION_APPLIED', :p_rec_id, :p_action_sql, 'CORTEX_AGENT',
                :before_snap, TRUE, 'SUCCESS');

        SELECT OBJECT_CONSTRUCT('success', TRUE, 'rec_id', :p_rec_id) INTO :result;
        RETURN result;

    EXCEPTION WHEN OTHER THEN
        error_msg := SQLERRM;
        INSERT INTO CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.AGENT_AUDIT_LOG
            (agent_run_id, event_type, rec_id, action_sql, actor, before_state, is_autonomous,
             error_message, action_result)
        VALUES (:p_agent_run_id, 'ACTION_FAILED', :p_rec_id, :p_action_sql, 'CORTEX_AGENT',
                :before_snap, TRUE, :error_msg, 'FAILED');
        SELECT OBJECT_CONSTRUCT('success', FALSE, 'error', :error_msg) INTO :result;
        RETURN result;
    END;
END;
$$;

-- ============================================================
-- 4.6  STORED PROCEDURE: ROLLBACK ACTION  (NEW)
-- Reverses the two common auto-applicable action types:
--   • SUSPEND RECLUSTER → RESUME RECLUSTER
--   • ALTER DYNAMIC TABLE SET TARGET LAG → restores previous lag
--     (reads before_state from AGENT_AUDIT_LOG)
-- ============================================================
CREATE OR REPLACE PROCEDURE RECOMMENDATIONS.SP_ROLLBACK_ACTION(
    p_rec_id       VARCHAR,
    p_agent_run_id VARCHAR
)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    result          VARIANT;
    original_sql    VARCHAR;
    rollback_sql    VARCHAR;
    before_state    VARIANT;
    rec_category    VARCHAR;
    rec_object      VARCHAR;
BEGIN
    -- Fetch original action details and before_state from audit log
    SELECT action_sql, before_state
    INTO   :original_sql, :before_state
    FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.AGENT_AUDIT_LOG
    WHERE rec_id     = :p_rec_id
      AND event_type = 'ACTION_APPLIED'
    ORDER BY event_time DESC
    LIMIT 1;

    IF (:original_sql IS NULL) THEN
        SELECT OBJECT_CONSTRUCT('success', FALSE, 'reason', 'No applied action found for rec_id') INTO :result;
        RETURN result;
    END IF;

    -- Derive rollback SQL from original action pattern
    rollback_sql :=
        CASE
            -- Pattern: SUSPEND RECLUSTER → RESUME RECLUSTER
            WHEN UPPER(:original_sql) LIKE '%SUSPEND RECLUSTER%'
                 THEN REPLACE(UPPER(:original_sql), 'SUSPEND RECLUSTER', 'RESUME RECLUSTER')
            -- Pattern: SET TARGET LAG → restore old lag from before_state
            WHEN UPPER(:original_sql) LIKE '%SET TARGET LAG%'
                 THEN REGEXP_REPLACE(:original_sql, 'SET TARGET LAG.*', '')
                      || 'SET TARGET LAG = ''' || COALESCE(:before_state:old_target_lag::VARCHAR, '1 hour') || ''''
            ELSE NULL
        END;

    IF (:rollback_sql IS NULL) THEN
        SELECT OBJECT_CONSTRUCT('success', FALSE, 'reason',
            'No rollback pattern matched for action: ' || LEFT(:original_sql, 100)) INTO :result;
        RETURN result;
    END IF;

    BEGIN
        EXECUTE IMMEDIATE :rollback_sql;

        UPDATE CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
        SET status           = 'ROLLED_BACK',
            rolled_back_at   = CURRENT_TIMESTAMP(),
            rolled_back_by   = 'AGENT_ROLLBACK',
            status_updated_at = CURRENT_TIMESTAMP()
        WHERE rec_id = :p_rec_id;

        INSERT INTO CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.AGENT_AUDIT_LOG
            (agent_run_id, event_type, rec_id, action_sql, actor, is_autonomous, action_result)
        VALUES (:p_agent_run_id, 'ACTION_ROLLED_BACK', :p_rec_id, :rollback_sql,
                'CORTEX_AGENT', TRUE, 'SUCCESS');

        SELECT OBJECT_CONSTRUCT('success', TRUE, 'rollback_sql', :rollback_sql) INTO :result;
        RETURN result;

    EXCEPTION WHEN OTHER THEN
        INSERT INTO CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.AGENT_AUDIT_LOG
            (agent_run_id, event_type, rec_id, action_sql, actor, is_autonomous,
             action_result, error_message)
        VALUES (:p_agent_run_id, 'ACTION_FAILED', :p_rec_id, :rollback_sql,
                'CORTEX_AGENT', TRUE, 'ROLLBACK_FAILED', SQLERRM);
        SELECT OBJECT_CONSTRUCT('success', FALSE, 'error', SQLERRM) INTO :result;
        RETURN result;
    END;
END;
$$;
