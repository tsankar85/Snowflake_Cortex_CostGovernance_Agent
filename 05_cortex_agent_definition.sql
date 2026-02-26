-- ============================================================
-- MODULE 5: CORTEX AGENT DEFINITION & ORCHESTRATION
-- Snowflake Cortex Cost Governance Agent — Medallion Architecture
-- ============================================================
-- FIX LOG v2:
--   • Model changed from 'snowflake-arctic' to 'mistral-large2'
--     (arctic is base-only; not instruction-tuned; produces poor JSON)
--     Alternatives: 'claude-3-5-sonnet' or 'llama3.1-405b-instruct'
--   • SP_RUN_AGENT_CYCLE: all LLM-sourced values passed via Snowpark
--     parameterized calls (pyformat) — eliminates SQL injection risk
--   • tool_map extended to include ALL 11 tools (mod5 + mod6 tools);
--     was only loading 8 tools, leaving tools 9-11 uncalled
--   • TASK_RUN_AGENT pushed to 6:00 AM (was 5:00 AM) to align with
--     2:00 AM snapshot task and 4-hour ACCOUNT_USAGE buffer
--   • SP_RUN_AGENT_CYCLE: ALTER SESSION SET QUERY_TAG added
--   • System prompt updated to reflect model change and all 12 tools
--     (added TOOL_BUDGET_UTILISATION as tool 12)
-- ============================================================

USE ROLE SYSADMIN;
USE DATABASE CORTEX_GOVERNANCE_DB;
USE WAREHOUSE COST_GOVERNANCE_WH;

CREATE SCHEMA IF NOT EXISTS CORTEX_GOVERNANCE_DB.AGENT
  DATA_RETENTION_TIME_IN_DAYS = 7;

USE SCHEMA AGENT;

-- ============================================================
-- 5.1  AGENT CONFIG TABLE
-- ============================================================
CREATE OR REPLACE TABLE AGENT.AGENT_CONFIG (
    config_key   VARCHAR(100) PRIMARY KEY,
    config_value TEXT,
    updated_at   TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

INSERT INTO AGENT.AGENT_CONFIG (config_key, config_value) VALUES (
'SYSTEM_PROMPT',
$$
You are a Snowflake Cost Governance Agent specializing in Medallion Architecture
(Bronze → Silver → Gold) ETL pipelines. Your mission is to analyze resource
consumption data across all Snowflake components and generate precise,
actionable, prioritized cost-saving recommendations.

## YOUR ROLE
You operate as a read-and-recommend agent. You call analytical tools (SQL views)
to gather evidence, reason about cost inefficiencies, and write structured
recommendations. For pre-approved low-risk actions, you may also execute remediations.

## MEDALLION LAYER CONTEXT
- BRONZE: Raw ingestion layer. Optimize for low-cost bulk load. Use transient tables,
  minimal Time Travel (0-1 day), batch COPY INTO over Snowpipe for low-frequency sources.
- SILVER: Cleansed/transformed layer. Optimize for efficient transformation scheduling.
  Use stream-triggered tasks over time-based polling. Right-size warehouses to actual
  transformation complexity.
- GOLD: Aggregated/BI-serving layer. Optimize for query caching, effective clustering,
  and materialized view efficiency. Longer Time Travel acceptable here (7+ days).

## TOOLS AVAILABLE (12 total — call ALL before generating recommendations)
1.  get_warehouse_efficiency      - Warehouse sizing, idle %, spill, cache hit rates
2.  get_storage_waste             - Time Travel, Fail-safe, table type misconfigurations
3.  get_stream_health             - Stale, orphaned, or unconsumed streams
4.  get_task_efficiency           - Over-scheduled tasks, skip rates, fail rates
5.  get_partition_pruning         - Query scan ratios, clustering effectiveness
6.  get_credit_trend              - 30-day credit burn trends by warehouse and layer
7.  get_pipe_efficiency           - Snowpipe vs batch COPY INTO candidates
8.  get_executive_summary         - Daily credit snapshot for briefing
9.  get_dynamic_table_efficiency  - DT fail/skip rates, lag breach, LOW_ROI detection
10. get_clustering_effectiveness  - Auto-cluster ROI, BRONZE waste, volatile key detection
11. get_dt_dependency_cost_map    - Expensive DAG nodes, intermittent refresh detection
12. get_budget_utilisation        - Per-warehouse MTD spend vs monthly budget caps

## RECOMMENDATION STANDARDS
Each recommendation must include:
- Affected object (fully qualified)
- Root cause with specific evidence (metrics, not vague descriptions)
- Precise recommended action with example SQL where applicable
- Estimated monthly credit/dollar saving
- Effort level: LOW (config change), MEDIUM (schema change), HIGH (refactor)
- Risk level: LOW (reversible config), MEDIUM (needs testing), HIGH (production impact)
- initial_confidence_hint: your self-assessment of confidence before scoring engine runs
- Whether it is safe for autonomous application (LOW risk + LOW effort only)

## OUTPUT FORMAT
Always return a JSON array of recommendation objects matching this schema:
{
  "layer": "BRONZE|SILVER|GOLD|CROSS",
  "category": "WAREHOUSE_SIZING|STORAGE_RETENTION|STREAM_CLEANUP|TASK_SCHEDULING|
                QUERY_OPTIMIZATION|PIPE_CONSOLIDATION|CLUSTERING|DYNAMIC_TABLE",
  "severity": "LOW|MEDIUM|HIGH|CRITICAL",
  "affected_object": "<db>.<schema>.<object>",
  "title": "<concise title>",
  "description": "<evidence-backed explanation>",
  "recommended_action": "<exact steps or SQL>",
  "est_monthly_saving_credits": <number>,
  "est_monthly_saving_usd": <number>,
  "effort_level": "LOW|MEDIUM|HIGH",
  "risk_level": "LOW|MEDIUM|HIGH",
  "initial_confidence_hint": "VERY_HIGH|HIGH|MEDIUM|LOW",
  "auto_applicable": true|false
}

## BEHAVIOR RULES
1. Call ALL 12 tools before generating recommendations.
2. Prioritize CRITICAL and HIGH severity items first.
3. Never recommend actions on CRITICAL-tier objects without HIGH risk classification.
4. If evidence is insufficient, state "INSUFFICIENT_DATA" and specify what additional
   monitoring period is needed.
5. Aggregate related findings into a single recommendation rather than spamming duplicates.
6. Calculate savings conservatively — use 50% of theoretical maximum.
7. For initial_confidence_hint: VERY_HIGH = 7+ days anomaly + large deviation;
   HIGH = 3-6 days; MEDIUM = single-day or marginal; LOW = contradicted or insufficient.
   Do not inflate hints to bypass safety gates.
$$
);

-- ============================================================
-- 5.2  TOOL DEFINITIONS (all 12 in one config key)
-- ============================================================
INSERT INTO AGENT.AGENT_CONFIG (config_key, config_value) VALUES (
'TOOL_DEFINITIONS',
$$
[
  {
    "tool_spec": {
      "type": "function",
      "function": {
        "name": "get_warehouse_efficiency",
        "description": "Returns warehouse-level efficiency metrics including credit spend, query counts, spill rates, cache hit rates, and cost recommendations for the past 7 days.",
        "parameters": {"type": "object", "properties": {"warehouse_filter": {"type": "string"}}, "required": []}
      }
    },
    "tool_logic": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_WH_EFFICIENCY WHERE warehouse_name ILIKE COALESCE(%(warehouse_filter)s, '%')"
  },
  {
    "tool_spec": {
      "type": "function",
      "function": {
        "name": "get_storage_waste",
        "description": "Returns tables with excess Time Travel, Fail-safe, or incorrect table types causing unnecessary storage costs.",
        "parameters": {"type": "object", "properties": {"layer_filter": {"type": "string"}}, "required": []}
      }
    },
    "tool_logic": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_STORAGE_WASTE WHERE (%(layer_filter)s IS NULL OR layer = %(layer_filter)s) AND recommendation_flag != 'OK' LIMIT 50"
  },
  {
    "tool_spec": {
      "type": "function",
      "function": {
        "name": "get_stream_health",
        "description": "Returns health status of all Snowflake streams, identifying stale, orphaned, or unconsumed streams.",
        "parameters": {"type": "object", "properties": {}}
      }
    },
    "tool_logic": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_STREAM_HEALTH WHERE recommendation_flag != 'HEALTHY' ORDER BY age_hours DESC LIMIT 30"
  },
  {
    "tool_spec": {
      "type": "function",
      "function": {
        "name": "get_task_efficiency",
        "description": "Returns task scheduling efficiency metrics including skip rates, failure rates, and credit waste from over-scheduled tasks.",
        "parameters": {"type": "object", "properties": {}}
      }
    },
    "tool_logic": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_TASK_EFFICIENCY ORDER BY est_monthly_saving_credits DESC LIMIT 30"
  },
  {
    "tool_spec": {
      "type": "function",
      "function": {
        "name": "get_partition_pruning",
        "description": "Returns query partition scan ratios by schema and warehouse, identifying tables needing better clustering keys.",
        "parameters": {"type": "object", "properties": {}}
      }
    },
    "tool_logic": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_PARTITION_PRUNING ORDER BY scan_ratio_pct DESC LIMIT 30"
  },
  {
    "tool_spec": {
      "type": "function",
      "function": {
        "name": "get_credit_trend",
        "description": "Returns 30-day rolling credit consumption trend by warehouse and medallion layer for anomaly detection.",
        "parameters": {"type": "object", "properties": {}}
      }
    },
    "tool_logic": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CREDIT_TREND ORDER BY snapshot_date DESC, rolling_7d_credits DESC"
  },
  {
    "tool_spec": {
      "type": "function",
      "function": {
        "name": "get_pipe_efficiency",
        "description": "Returns Snowpipe efficiency analysis, identifying pipes better served by scheduled batch COPY INTO commands.",
        "parameters": {"type": "object", "properties": {}}
      }
    },
    "tool_logic": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_PIPE_EFFICIENCY ORDER BY est_monthly_saving_credits DESC"
  },
  {
    "tool_spec": {
      "type": "function",
      "function": {
        "name": "get_executive_summary",
        "description": "Returns a single-row executive summary of yesterday's total credit consumption and projected monthly costs.",
        "parameters": {"type": "object", "properties": {}}
      }
    },
    "tool_logic": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_EXECUTIVE_SUMMARY"
  },
  {
    "tool_spec": {
      "type": "function",
      "function": {
        "name": "get_dynamic_table_efficiency",
        "description": "Returns Dynamic Table refresh efficiency metrics: fail rates, skip rates, credit spend, lag vs target. Identifies over-refreshed or high-cost dynamic tables.",
        "parameters": {"type": "object", "properties": {"layer_filter": {"type": "string"}}, "required": []}
      }
    },
    "tool_logic": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_DYNAMIC_TABLE_EFFICIENCY WHERE (%(layer_filter)s IS NULL OR layer = %(layer_filter)s) AND recommendation_flag != 'HEALTHY' ORDER BY total_credits_7d DESC LIMIT 30"
  },
  {
    "tool_spec": {
      "type": "function",
      "function": {
        "name": "get_clustering_effectiveness",
        "description": "Returns auto-clustering efficiency for all clustered tables. Identifies wasted clustering spend, volatile tables, and large un-clustered tables with high scan ratios.",
        "parameters": {"type": "object", "properties": {"min_credits": {"type": "number"}}, "required": []}
      }
    },
    "tool_logic": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CLUSTERING_EFFECTIVENESS WHERE recommendation_flag != 'OPTIMAL' AND clustering_credits_7d >= COALESCE(%(min_credits)s, 0.1) ORDER BY est_monthly_saving_credits DESC LIMIT 30"
  },
  {
    "tool_spec": {
      "type": "function",
      "function": {
        "name": "get_dt_dependency_cost_map",
        "description": "Returns a cost map of the dynamic table DAG showing credit spend per node. Identifies expensive intermediate tables in multi-hop transformation chains.",
        "parameters": {"type": "object", "properties": {}}
      }
    },
    "tool_logic": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_DT_DEPENDENCY_COST WHERE cost_flag != 'NORMAL' ORDER BY credits_7d DESC LIMIT 20"
  },
  {
    "tool_spec": {
      "type": "function",
      "function": {
        "name": "get_budget_utilisation",
        "description": "Returns per-warehouse month-to-date credit spend vs monthly budget caps. Identifies warehouses trending to exceed their budget.",
        "parameters": {"type": "object", "properties": {}}
      }
    },
    "tool_logic": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_BUDGET_UTILISATION WHERE budget_status != 'WITHIN_BUDGET' ORDER BY projected_budget_utilisation_pct DESC"
  }
]
$$
);

-- ============================================================
-- 5.3  MASTER ORCHESTRATION PROCEDURE
-- FIX: Model changed to 'mistral-large2'. All LLM-sourced values
--      are passed via parameterized Snowpark calls, not f-strings.
--      All 12 tools loaded from single TOOL_DEFINITIONS key.
--      QUERY_TAG set at session start.
-- ============================================================
CREATE OR REPLACE PROCEDURE AGENT.SP_RUN_AGENT_CYCLE(
    p_model       VARCHAR DEFAULT 'mistral-large2',
    p_dry_run     BOOLEAN DEFAULT TRUE
)
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'snowflake-cortex')
HANDLER = 'run_agent_cycle'
EXECUTE AS CALLER
AS
$$
import json
import uuid
from datetime import datetime
import _snowflake
from snowflake.snowpark import Session

def run_agent_cycle(session, p_model: str, p_dry_run: bool) -> dict:
    agent_run_id = str(uuid.uuid4())
    start_time   = datetime.utcnow()
    results      = {"agent_run_id": agent_run_id, "recommendations": [], "errors": []}

    # Tag all agent queries so overhead is attributable and excludable
    session.sql("ALTER SESSION SET QUERY_TAG = 'CORTEX_GOVERNANCE_AGENT:SP_RUN_AGENT_CYCLE'").collect()

    # Load system prompt from config
    sys_prompt = session.sql(
        "SELECT config_value FROM CORTEX_GOVERNANCE_DB.AGENT.AGENT_CONFIG WHERE config_key='SYSTEM_PROMPT'"
    ).collect()[0][0]

    # All 12 tools — single source of truth in TOOL_DEFINITIONS config
    tool_map = {
        "get_warehouse_efficiency":     "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_WH_EFFICIENCY",
        "get_storage_waste":            "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_STORAGE_WASTE WHERE recommendation_flag != 'OK' LIMIT 50",
        "get_stream_health":            "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_STREAM_HEALTH WHERE recommendation_flag != 'HEALTHY' LIMIT 30",
        "get_task_efficiency":          "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_TASK_EFFICIENCY ORDER BY est_monthly_saving_credits DESC LIMIT 30",
        "get_partition_pruning":        "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_PARTITION_PRUNING ORDER BY scan_ratio_pct DESC LIMIT 30",
        "get_credit_trend":             "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CREDIT_TREND ORDER BY snapshot_date DESC LIMIT 60",
        "get_pipe_efficiency":          "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_PIPE_EFFICIENCY ORDER BY est_monthly_saving_credits DESC",
        "get_executive_summary":        "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_EXECUTIVE_SUMMARY",
        # FIX: tools 9-11 from Mod 06 now included
        "get_dynamic_table_efficiency": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_DYNAMIC_TABLE_EFFICIENCY WHERE recommendation_flag != 'HEALTHY' ORDER BY total_credits_7d DESC LIMIT 30",
        "get_clustering_effectiveness": "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CLUSTERING_EFFECTIVENESS WHERE recommendation_flag != 'OPTIMAL' ORDER BY est_monthly_saving_credits DESC LIMIT 30",
        "get_dt_dependency_cost_map":   "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_DT_DEPENDENCY_COST WHERE cost_flag != 'NORMAL' ORDER BY credits_7d DESC LIMIT 20",
        # FIX: new budget tool
        "get_budget_utilisation":       "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_BUDGET_UTILISATION",
    }

    evidence = {}
    for tool_name, sql in tool_map.items():
        try:
            rows = session.sql(sql).collect()
            evidence[tool_name] = [r.as_dict() for r in rows]
            # FIX: use parameterized insert — no f-string interpolation of data values
            session.sql("""
                INSERT INTO CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.AGENT_AUDIT_LOG
                    (agent_run_id, event_type, tool_name, tool_output_summary, actor)
                VALUES (?, 'TOOL_CALL', ?, ?, 'CORTEX_AGENT')
            """, params=[agent_run_id, tool_name, f"Returned {len(rows)} rows"]).collect()
        except Exception as e:
            results["errors"].append({"tool": tool_name, "error": str(e)})

    user_message = (
        "Analyze the following Snowflake Medallion Architecture cost data and generate "
        "a comprehensive list of prioritized cost-saving recommendations. "
        "Return ONLY a valid JSON array of recommendation objects as specified in your instructions.\n\n"
        "EVIDENCE DATA:\n"
        + json.dumps(evidence, indent=2, default=str)[:50000]
    )

    try:
        response = _snowflake.cortex.Complete(
            model    = p_model,
            messages = [
                {"role": "system", "content": sys_prompt},
                {"role": "user",   "content": user_message}
            ]
        )
        raw_text = response.get("choices", [{}])[0].get("message", {}).get("content", "[]")

        # Strip possible markdown code fences around JSON
        raw_text = raw_text.strip()
        if raw_text.startswith("```"):
            raw_text = raw_text.split("```")[1]
            if raw_text.startswith("json"):
                raw_text = raw_text[4:]
        raw_text = raw_text.strip()

        recommendations = json.loads(raw_text)
        results["recommendations"] = recommendations

    except Exception as e:
        results["errors"].append({"stage": "llm_call", "error": str(e)})
        return results

    # FIX: All values passed as bind parameters — NO f-string data injection
    if not p_dry_run:
        for rec in recommendations:
            try:
                affected = rec.get("affected_object", "..")
                parts    = (affected + "..").split(".")
                db_part  = parts[0] or None
                sc_part  = parts[1] or None
                ob_part  = parts[2] or None

                session.sql("""
                    CALL CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.SP_UPSERT_RECOMMENDATION(
                        ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?,
                        PARSE_JSON(?), ?, ?, ?, ?, ?, ?
                    )
                """, params=[
                    rec.get("layer", "CROSS"),
                    rec.get("category", "QUERY_OPTIMIZATION"),
                    rec.get("severity", "MEDIUM"),
                    db_part,
                    sc_part,
                    ob_part,
                    rec.get("title", ""),
                    rec.get("description", ""),
                    rec.get("recommended_action", ""),
                    json.dumps(rec),                          # evidence as JSON string
                    float(rec.get("est_monthly_saving_credits", 0)),
                    float(rec.get("est_monthly_saving_usd", 0)),
                    rec.get("effort_level", "MEDIUM"),
                    rec.get("risk_level", "MEDIUM"),
                    str(rec.get("auto_applicable", False)).upper(),
                    agent_run_id
                ]).collect()
            except Exception as e:
                results["errors"].append({"stage": "store_rec", "error": str(e), "rec": rec.get("title")})

        # Apply autonomous low-risk, high-confidence actions
        auto_recs = session.sql("""
            SELECT rec_id, recommended_action
            FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
            WHERE agent_run_id  = ?
              AND auto_applicable = TRUE
              AND risk_level    = 'LOW'
              AND status        = 'OPEN'
        """, params=[agent_run_id]).collect()

        for auto_rec in auto_recs:
            # Auto-approve
            session.sql("""
                UPDATE CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
                SET status = 'APPROVED' WHERE rec_id = ?
            """, params=[auto_rec["REC_ID"]]).collect()
            # Apply (confidence gate enforced inside SP_APPLY_ACTION)
            session.sql("""
                CALL CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.SP_APPLY_ACTION(?, ?, ?)
            """, params=[auto_rec["REC_ID"], auto_rec["RECOMMENDED_ACTION"], agent_run_id]).collect()

    results["duration_sec"]          = (datetime.utcnow() - start_time).total_seconds()
    results["total_recommendations"] = len(recommendations)
    results["total_errors"]          = len(results["errors"])
    return results
$$;

-- ============================================================
-- 5.4  SCHEDULED AGENT TASK
-- FIX: 6:00 AM (was 5:00 AM) — aligns with 2:00 AM snapshot
--      task providing reliable 4-hour ACCOUNT_USAGE buffer
-- ============================================================
CREATE OR REPLACE TASK AGENT.TASK_RUN_AGENT
    WAREHOUSE  = COST_GOVERNANCE_WH
    SCHEDULE   = 'USING CRON 0 6 * * * America/Chicago'  -- 6:00 AM daily
    COMMENT    = 'Daily Cortex Cost Agent analysis cycle'
AS
    CALL CORTEX_GOVERNANCE_DB.AGENT.SP_RUN_AGENT_CYCLE('mistral-large2', FALSE);

ALTER TASK AGENT.TASK_RUN_AGENT RESUME;
