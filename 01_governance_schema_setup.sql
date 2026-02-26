-- =============================================================================
-- MODULE 1: GOVERNANCE SCHEMA SETUP
-- Snowflake Cortex Cost Governance Agent — Medallion Architecture
-- =============================================================================
-- FIX LOG v2:
--   • Consolidated to 4 canonical schemas: METADATA, SNAPSHOTS, AGENT, RECOMMENDATIONS
--   • Removed legacy/duplicate schemas: AGENT_AUDIT, MEDALLION_REGISTRY, COST_GOVERNANCE
--   • Removed COST_RECOMMENDATIONS_LEGACY and duplicate ACTION_LOG / OBJECT_REGISTRY
--   • Added PIPELINE_REGISTRY.account_id for multi-account support
--   • Added monthly_budget_credits to WAREHOUSE_POLICY for budget enforcement
--   • Added budget_utilisation_pct threshold to COST_THRESHOLDS
--   • ALERT_LOG moved to RECOMMENDATIONS schema (single audit home)
--   • Added GRANT USAGE ON PROCEDURES for agent role
-- =============================================================================

USE ROLE SYSADMIN;

-- ─────────────────────────────────────────────────────────────────────────────
-- 1.1  DATABASE & SCHEMAS (4 canonical schemas only)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE DATABASE IF NOT EXISTS CORTEX_GOVERNANCE_DB
  DATA_RETENTION_TIME_IN_DAYS = 7
  COMMENT = 'Snowflake Cortex Cost Governance Agent — central database';

CREATE SCHEMA IF NOT EXISTS CORTEX_GOVERNANCE_DB.METADATA
  DATA_RETENTION_TIME_IN_DAYS = 7
  COMMENT = 'Configuration, policy, and pipeline registry tables';

CREATE SCHEMA IF NOT EXISTS CORTEX_GOVERNANCE_DB.SNAPSHOTS
  DATA_RETENTION_TIME_IN_DAYS = 30
  COMMENT = 'Daily ACCOUNT_USAGE snapshot tables (Mod 02 + Mod 06)';

CREATE SCHEMA IF NOT EXISTS CORTEX_GOVERNANCE_DB.AGENT
  DATA_RETENTION_TIME_IN_DAYS = 7
  COMMENT = 'Cortex Agent tool views, config, and orchestration (Mod 03 + Mod 05)';

CREATE SCHEMA IF NOT EXISTS CORTEX_GOVERNANCE_DB.RECOMMENDATIONS
  DATA_RETENTION_TIME_IN_DAYS = 90
  COMMENT = 'Recommendations, confidence scores, audit log, notification queue (Mod 04 + 08)';

-- ─────────────────────────────────────────────────────────────────────────────
-- 1.2  DEDICATED GOVERNANCE WAREHOUSE
-- ─────────────────────────────────────────────────────────────────────────────
CREATE WAREHOUSE IF NOT EXISTS COST_GOVERNANCE_WH
  WAREHOUSE_SIZE       = 'XSMALL'
  AUTO_SUSPEND         = 60
  AUTO_RESUME          = TRUE
  INITIALLY_SUSPENDED  = TRUE
  COMMENT              = 'XS warehouse for governance agent tasks — separate from pipeline WHs';

-- NOTE: For production service accounts, prefer key-pair authentication over
-- password auth. Create a dedicated service user with KEY_PAIR configured and
-- rotate keys on a schedule. See Snowflake docs: "Key-pair authentication".

-- ─────────────────────────────────────────────────────────────────────────────
-- 1.3  ROLE HIERARCHY
-- ─────────────────────────────────────────────────────────────────────────────
USE ROLE SECURITYADMIN;

CREATE ROLE IF NOT EXISTS CORTEX_GOVERNANCE_READER_ROLE
  COMMENT = 'Read-only access to all governance views and recommendations';

CREATE ROLE IF NOT EXISTS CORTEX_GOVERNANCE_AGENT_ROLE
  COMMENT = 'Agent service role — read ACCOUNT_USAGE, write governance DB';

CREATE ROLE IF NOT EXISTS CORTEX_GOVERNANCE_ADMIN_ROLE
  COMMENT = 'Full DDL rights on CORTEX_GOVERNANCE_DB';

-- Hierarchy: READER ⊂ AGENT ⊂ ADMIN ⊂ SYSADMIN
GRANT ROLE CORTEX_GOVERNANCE_READER_ROLE TO ROLE CORTEX_GOVERNANCE_AGENT_ROLE;
GRANT ROLE CORTEX_GOVERNANCE_AGENT_ROLE  TO ROLE CORTEX_GOVERNANCE_ADMIN_ROLE;
GRANT ROLE CORTEX_GOVERNANCE_ADMIN_ROLE  TO ROLE SYSADMIN;

-- Warehouse grants
GRANT USAGE   ON WAREHOUSE COST_GOVERNANCE_WH TO ROLE CORTEX_GOVERNANCE_AGENT_ROLE;
GRANT MONITOR ON WAREHOUSE COST_GOVERNANCE_WH TO ROLE CORTEX_GOVERNANCE_READER_ROLE;

-- Database + schemas
GRANT USAGE ON DATABASE CORTEX_GOVERNANCE_DB TO ROLE CORTEX_GOVERNANCE_AGENT_ROLE;
GRANT USAGE ON ALL SCHEMAS IN DATABASE CORTEX_GOVERNANCE_DB TO ROLE CORTEX_GOVERNANCE_AGENT_ROLE;
GRANT USAGE ON FUTURE SCHEMAS IN DATABASE CORTEX_GOVERNANCE_DB TO ROLE CORTEX_GOVERNANCE_AGENT_ROLE;

-- SELECT everywhere for READER
GRANT SELECT ON ALL TABLES  IN DATABASE CORTEX_GOVERNANCE_DB TO ROLE CORTEX_GOVERNANCE_READER_ROLE;
GRANT SELECT ON ALL VIEWS   IN DATABASE CORTEX_GOVERNANCE_DB TO ROLE CORTEX_GOVERNANCE_READER_ROLE;
GRANT SELECT ON FUTURE TABLES IN DATABASE CORTEX_GOVERNANCE_DB TO ROLE CORTEX_GOVERNANCE_READER_ROLE;
GRANT SELECT ON FUTURE VIEWS  IN DATABASE CORTEX_GOVERNANCE_DB TO ROLE CORTEX_GOVERNANCE_READER_ROLE;

-- AGENT can write to governance schemas
GRANT INSERT, UPDATE ON ALL TABLES IN SCHEMA CORTEX_GOVERNANCE_DB.RECOMMENDATIONS TO ROLE CORTEX_GOVERNANCE_AGENT_ROLE;
GRANT INSERT, UPDATE ON ALL TABLES IN SCHEMA CORTEX_GOVERNANCE_DB.SNAPSHOTS       TO ROLE CORTEX_GOVERNANCE_AGENT_ROLE;
GRANT INSERT, UPDATE ON FUTURE TABLES IN SCHEMA CORTEX_GOVERNANCE_DB.RECOMMENDATIONS TO ROLE CORTEX_GOVERNANCE_AGENT_ROLE;
GRANT INSERT, UPDATE ON FUTURE TABLES IN SCHEMA CORTEX_GOVERNANCE_DB.SNAPSHOTS       TO ROLE CORTEX_GOVERNANCE_AGENT_ROLE;

-- Agent must be able to execute stored procedures
GRANT USAGE ON ALL PROCEDURES IN DATABASE CORTEX_GOVERNANCE_DB TO ROLE CORTEX_GOVERNANCE_AGENT_ROLE;
GRANT USAGE ON FUTURE PROCEDURES IN DATABASE CORTEX_GOVERNANCE_DB TO ROLE CORTEX_GOVERNANCE_AGENT_ROLE;

-- Full DDL for ADMIN
GRANT ALL ON DATABASE CORTEX_GOVERNANCE_DB TO ROLE CORTEX_GOVERNANCE_ADMIN_ROLE;
GRANT ALL ON ALL SCHEMAS    IN DATABASE CORTEX_GOVERNANCE_DB TO ROLE CORTEX_GOVERNANCE_ADMIN_ROLE;
GRANT ALL ON ALL TABLES     IN DATABASE CORTEX_GOVERNANCE_DB TO ROLE CORTEX_GOVERNANCE_ADMIN_ROLE;
GRANT ALL ON ALL VIEWS      IN DATABASE CORTEX_GOVERNANCE_DB TO ROLE CORTEX_GOVERNANCE_ADMIN_ROLE;
GRANT ALL ON FUTURE TABLES  IN DATABASE CORTEX_GOVERNANCE_DB TO ROLE CORTEX_GOVERNANCE_ADMIN_ROLE;
GRANT ALL ON FUTURE VIEWS   IN DATABASE CORTEX_GOVERNANCE_DB TO ROLE CORTEX_GOVERNANCE_ADMIN_ROLE;

-- ACCOUNT_USAGE read access (needed for all snapshot collection)
GRANT IMPORTED PRIVILEGES ON DATABASE SNOWFLAKE TO ROLE CORTEX_GOVERNANCE_AGENT_ROLE;

USE ROLE SYSADMIN;
USE DATABASE CORTEX_GOVERNANCE_DB;

-- ─────────────────────────────────────────────────────────────────────────────
-- 1.4  METADATA SCHEMA — CONFIG & REGISTRY TABLES
-- ─────────────────────────────────────────────────────────────────────────────
USE SCHEMA METADATA;

-- Pipeline Registry: maps every ETL object to a medallion layer.
-- account_id column supports future multi-account deployments.
-- Referenced by: TOOL_STORAGE_WASTE, TOOL_TASK_EFFICIENCY, TOOL_CREDIT_TREND,
--                TOOL_CLUSTERING_EFFECTIVENESS, TOOL_DYNAMIC_TABLE_EFFICIENCY
CREATE OR REPLACE TABLE PIPELINE_REGISTRY (
    registry_id           NUMBER AUTOINCREMENT PRIMARY KEY,
    account_id            VARCHAR(255)  DEFAULT CURRENT_ACCOUNT()
                                        COMMENT 'Snowflake account — supports multi-account expansion',
    layer                 VARCHAR(10)   NOT NULL CHECK (layer IN ('BRONZE','SILVER','GOLD')),
    object_type           VARCHAR(30)   NOT NULL, -- TABLE|VIEW|STREAM|TASK|PIPE|DYNAMIC_TABLE
    database_name         VARCHAR(255)  NOT NULL,
    schema_name           VARCHAR(255)  NOT NULL,
    object_name           VARCHAR(255)  NOT NULL,
    warehouse_name        VARCHAR(255),
    pipeline_name         VARCHAR(255),
    owner_team            VARCHAR(255),
    criticality           VARCHAR(10)   DEFAULT 'MEDIUM' CHECK (criticality IN ('LOW','MEDIUM','HIGH','CRITICAL')),
    expected_refresh_min  NUMBER,
    is_active             BOOLEAN       DEFAULT TRUE,
    tags                  VARIANT,
    registered_at         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at            TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    UNIQUE (account_id, database_name, schema_name, object_name, object_type)
);

-- Warehouse Policy: desired-state config per layer warehouse.
-- monthly_budget_credits enables per-warehouse budget enforcement.
CREATE OR REPLACE TABLE WAREHOUSE_POLICY (
    policy_id              NUMBER AUTOINCREMENT PRIMARY KEY,
    layer                  VARCHAR(10)   NOT NULL,
    warehouse_name         VARCHAR(255)  NOT NULL UNIQUE,
    max_size               VARCHAR(20)   DEFAULT 'LARGE',
    min_size               VARCHAR(20)   DEFAULT 'XSMALL',
    monthly_budget_credits NUMBER        DEFAULT NULL
                                         COMMENT 'Optional monthly credit cap. NULL = no budget limit.',
    auto_suspend_sec       NUMBER        DEFAULT 120,
    max_cluster_count      NUMBER        DEFAULT 1,
    scaling_policy         VARCHAR(20)   DEFAULT 'ECONOMY',
    allowed_to_resize      BOOLEAN       DEFAULT TRUE,
    policy_owner           VARCHAR(255),
    created_at             TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

INSERT INTO WAREHOUSE_POLICY
    (layer, warehouse_name, auto_suspend_sec, max_size, scaling_policy, monthly_budget_credits)
VALUES
    ('BRONZE', 'BRONZE_INGEST_WH',     60,  'MEDIUM', 'ECONOMY',   500),
    ('SILVER', 'SILVER_TRANSFORM_WH', 120,  'LARGE',  'ECONOMY',  1000),
    ('GOLD',   'GOLD_SERVING_WH',     300,  'XLARGE', 'STANDARD', 1500);

-- Cost Thresholds: alert levels per metric.
CREATE OR REPLACE TABLE COST_THRESHOLDS (
    threshold_id     NUMBER AUTOINCREMENT PRIMARY KEY,
    metric_name      VARCHAR(255) NOT NULL,
    layer            VARCHAR(10),
    warning_value    FLOAT,
    critical_value   FLOAT,
    unit             VARCHAR(50),
    description      TEXT,
    is_active        BOOLEAN DEFAULT TRUE
);

INSERT INTO COST_THRESHOLDS
    (metric_name, layer, warning_value, critical_value, unit, description)
VALUES
    ('daily_credit_spend',        NULL,     100,  500,   'credits', 'Total daily credit consumption across all warehouses'),
    ('warehouse_idle_pct',        'BRONZE',  60,   80,   'percent', 'Bronze WH idle time — high = over-provisioned'),
    ('warehouse_idle_pct',        'SILVER',  50,   75,   'percent', 'Silver WH idle time'),
    ('warehouse_idle_pct',        'GOLD',    40,   65,   'percent', 'Gold WH idle time'),
    ('partition_scan_ratio',      NULL,     0.5,  0.8,   'ratio',   'Partitions scanned / total — high = poor pruning'),
    ('spill_to_remote_gb',        NULL,       1,   10,   'GB',      'Query remote spill — indicates WH undersizing'),
    ('stream_lag_hours',          NULL,       4,   24,   'hours',   'Unconsumed stream lag — risk of STALE'),
    ('clustering_depth',          NULL,       4,    8,   'depth',   'Avg micro-partition depth — high = poor clustering'),
    ('time_travel_storage_tb',    'BRONZE', 0.1,  0.5,   'TB',      'Bronze Time Travel — usually wasteful'),
    ('autoclustering_daily_cred', NULL,      20,  100,   'credits', 'Daily auto-clustering credits — review ROI'),
    ('budget_utilisation_pct',    NULL,      80,  100,   'percent', 'Monthly budget utilisation per warehouse');

-- ─────────────────────────────────────────────────────────────────────────────
-- 1.5  RECOMMENDATIONS SCHEMA — ALERT LOG
--      Single alert home; no legacy duplicate tables
-- ─────────────────────────────────────────────────────────────────────────────
USE SCHEMA RECOMMENDATIONS;

-- Alert log is a lightweight notification audit; the primary audit is AGENT_AUDIT_LOG.
-- COST_RECOMMENDATIONS is created in Module 04; forward ref here for FK on ALERT_LOG.
-- Deploy Module 04 before inserting into ALERT_LOG.
CREATE OR REPLACE TABLE ALERT_LOG (
    alert_id   NUMBER AUTOINCREMENT PRIMARY KEY,
    alert_ts   TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    alert_type VARCHAR(100),
    severity   VARCHAR(20),
    message    VARCHAR(4000),
    channel    VARCHAR(100),
    status     VARCHAR(30) DEFAULT 'SENT',
    rec_id     VARCHAR(36)  -- FK to COST_RECOMMENDATIONS(rec_id) — enforced at app layer
);

-- ─────────────────────────────────────────────────────────────────────────────
-- VALIDATION
-- ─────────────────────────────────────────────────────────────────────────────
SHOW SCHEMAS IN DATABASE CORTEX_GOVERNANCE_DB;
SHOW WAREHOUSES LIKE 'COST_GOVERNANCE_WH';
SHOW ROLES LIKE 'CORTEX_GOVERNANCE%';
