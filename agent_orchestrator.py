"""
============================================================
MODULE 5 (Python): ORCHESTRATOR & NOTIFICATION SERVICE
Snowflake Cortex Cost Agent - Medallion Architecture
============================================================
FIX LOG v2:
  • Authentication: added key-pair auth support alongside password auth.
    Key-pair is recommended for production service accounts; password
    auth is retained for development convenience.
  • apply_approved_actions: added confidence check before applying;
    logs a skip if confidence < 65 rather than silently skipping.
  • rollback_action: new method — calls SP_ROLLBACK_ACTION for a rec_id
  • _build_slack_payload: fixed send_slack call signature to accept dt_cl
    (was receiving it but not passing through to the builder correctly)
  • NotificationService: added send_slack DT/Clustering summary block
  • budget_alert: new method — queries TOOL_BUDGET_UTILISATION and fires
    an immediate Slack alert when a warehouse is BUDGET_EXCEEDED
  • main(): added --rollback-rec flag for manual rollback via CLI
  • main(): added --budget-check flag to check budget status ad-hoc

Usage:
    python agent_orchestrator.py --run-cycle
    python agent_orchestrator.py --dry-run
    python agent_orchestrator.py --report
    python agent_orchestrator.py --apply-approved
    python agent_orchestrator.py --notify
    python agent_orchestrator.py --budget-check
    python agent_orchestrator.py --rollback-rec <rec_id>
    python agent_orchestrator.py --all

Security:
    For production, set SF_PRIVATE_KEY_PATH and SF_PRIVATE_KEY_PASSPHRASE
    in your .env file instead of SF_PASSWORD.
    See Snowflake docs: https://docs.snowflake.com/en/user-guide/key-pair-auth
============================================================
"""

import os
import json
import uuid
import argparse
import logging
from datetime import datetime
from typing import Optional

import requests
import snowflake.connector
from snowflake.connector import DictCursor
from dotenv import load_dotenv
from tabulate import tabulate

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
log = logging.getLogger("CortexCostAgent")


# -------------------------------------------------------
# Configuration
# -------------------------------------------------------
class SnowflakeConfig:
    """
    Loads Snowflake connection parameters from environment.

    Authentication priority:
      1. Key-pair (recommended for production service accounts)
         Set: SF_PRIVATE_KEY_PATH + SF_PRIVATE_KEY_PASSPHRASE
      2. Password (development / testing only)
         Set: SF_PASSWORD
    """
    account:              str = os.getenv("SF_ACCOUNT")
    user:                 str = os.getenv("SF_USER")
    password:             str = os.getenv("SF_PASSWORD")           # dev only
    private_key_path:     str = os.getenv("SF_PRIVATE_KEY_PATH")   # production
    private_key_pass:     str = os.getenv("SF_PRIVATE_KEY_PASSPHRASE", "")
    role:                 str = os.getenv("SF_ROLE", "CORTEX_GOVERNANCE_AGENT_ROLE")
    warehouse:            str = os.getenv("SF_WAREHOUSE", "COST_GOVERNANCE_WH")
    database:             str = os.getenv("SF_DATABASE", "CORTEX_GOVERNANCE_DB")
    schema:               str = os.getenv("SF_SCHEMA", "AGENT")

    @property
    def uses_key_pair(self) -> bool:
        return bool(self.private_key_path)


class NotificationConfig:
    slack_webhook: str = os.getenv("SLACK_WEBHOOK_URL")
    teams_webhook: str = os.getenv("TEAMS_WEBHOOK_URL")
    email_from:    str = os.getenv("ALERT_EMAIL_FROM")
    email_to:      str = os.getenv("ALERT_EMAIL_TO")


# -------------------------------------------------------
# Snowflake Connection Manager
# -------------------------------------------------------
class SnowflakeClient:
    def __init__(self, config: SnowflakeConfig):
        self.config = config
        self._conn = None

    def connect(self) -> None:
        conn_params = {
            "account":   self.config.account,
            "user":      self.config.user,
            "role":      self.config.role,
            "warehouse": self.config.warehouse,
            "database":  self.config.database,
            "schema":    self.config.schema,
        }

        if self.config.uses_key_pair:
            # Key-pair authentication (production recommended)
            from cryptography.hazmat.primitives.serialization import (
                load_pem_private_key, Encoding, PrivateFormat, NoEncryption
            )
            from cryptography.hazmat.backends import default_backend

            with open(self.config.private_key_path, "rb") as key_file:
                passphrase = (
                    self.config.private_key_pass.encode()
                    if self.config.private_key_pass else None
                )
                private_key = load_pem_private_key(
                    key_file.read(), password=passphrase, backend=default_backend()
                )
            conn_params["private_key"] = private_key.private_bytes(
                Encoding.DER, PrivateFormat.PKCS8, NoEncryption()
            )
            log.info("Connecting with key-pair authentication.")
        else:
            # Password authentication (development only)
            log.warning(
                "Using password authentication. For production, configure "
                "SF_PRIVATE_KEY_PATH for key-pair auth."
            )
            conn_params["password"] = self.config.password

        self._conn = snowflake.connector.connect(**conn_params)
        log.info(f"Connected to Snowflake account: {self.config.account}")

    def close(self) -> None:
        if self._conn:
            self._conn.close()
            log.info("Snowflake connection closed.")

    def execute(self, sql: str, params: Optional[tuple] = None) -> list[dict]:
        """Execute SQL with optional parameterized bindings."""
        with self._conn.cursor(DictCursor) as cur:
            cur.execute(sql, params)
            return cur.fetchall()

    def call_procedure(self, proc: str, args: list) -> dict:
        """Call a stored procedure with bound parameters."""
        placeholders = ", ".join(["%s"] * len(args))
        sql = f"CALL {proc}({placeholders})"
        result = self.execute(sql, tuple(args))
        if result:
            raw = list(result[0].values())[0]
            return json.loads(raw) if isinstance(raw, str) else raw
        return {}


# -------------------------------------------------------
# Agent Runner
# -------------------------------------------------------
class CostAgentRunner:
    def __init__(self, sf: SnowflakeClient, dry_run: bool = False):
        self.sf      = sf
        self.dry_run = dry_run

    def run_full_cycle(self, model: str = "mistral-large2") -> dict:
        log.info(f"Starting agent cycle (dry_run={self.dry_run}, model={model})")
        result = self.sf.call_procedure(
            "CORTEX_GOVERNANCE_DB.AGENT.SP_RUN_AGENT_CYCLE",
            [model, self.dry_run]
        )
        log.info(
            f"Agent cycle complete: {result.get('total_recommendations', 0)} recs, "
            f"{result.get('total_errors', 0)} errors in {result.get('duration_sec', 0):.1f}s"
        )
        return result

    def get_open_recommendations(self, limit: int = 50) -> list[dict]:
        return self.sf.execute("""
            SELECT
                rec_id,
                layer,
                category,
                severity,
                COALESCE(affected_database,'') || '.' ||
                COALESCE(affected_schema,'')   || '.' ||
                COALESCE(affected_object,'')   AS object,
                title,
                ROUND(est_monthly_saving_credits, 1) AS monthly_credits,
                ROUND(est_monthly_saving_usd, 2)     AS monthly_usd,
                effort_level,
                risk_level,
                auto_applicable,
                status,
                created_at::DATE AS detected
            FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS
            WHERE status IN ('OPEN','APPROVED')
            ORDER BY
                CASE severity
                    WHEN 'CRITICAL' THEN 1 WHEN 'HIGH' THEN 2
                    WHEN 'MEDIUM'   THEN 3 ELSE 4
                END,
                COALESCE(est_monthly_saving_credits, 0) DESC
            LIMIT %s
        """, params=(limit,))

    def get_executive_summary(self) -> dict:
        rows = self.sf.execute(
            "SELECT * FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_EXECUTIVE_SUMMARY"
        )
        return rows[0] if rows else {}

    def get_dt_clustering_summary(self) -> dict:
        dt = self.sf.execute("""
            SELECT COUNT(*) AS cnt,
                   ROUND(SUM(est_monthly_saving_credits),1) AS total_save
            FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_DYNAMIC_TABLE_EFFICIENCY
            WHERE recommendation_flag != 'HEALTHY'
        """)
        cl = self.sf.execute("""
            SELECT COUNT(*) AS cnt,
                   ROUND(SUM(est_monthly_saving_credits),1) AS total_save
            FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_CLUSTERING_EFFECTIVENESS
            WHERE recommendation_flag != 'OPTIMAL'
        """)
        return {
            "dt_findings":          dt[0].get("CNT", 0)        if dt else 0,
            "dt_save_credits":      dt[0].get("TOTAL_SAVE", 0) if dt else 0,
            "cluster_findings":     cl[0].get("CNT", 0)        if cl else 0,
            "cluster_save_credits": cl[0].get("TOTAL_SAVE", 0) if cl else 0,
        }

    def get_budget_status(self) -> list[dict]:
        """Return warehouses that are at or over their monthly budget."""
        return self.sf.execute("""
            SELECT *
            FROM CORTEX_GOVERNANCE_DB.AGENT.TOOL_BUDGET_UTILISATION
            WHERE budget_status NOT IN ('WITHIN_BUDGET', 'NO_BUDGET_SET')
            ORDER BY projected_budget_utilisation_pct DESC
        """)

    def apply_approved_actions(self) -> list[dict]:
        """
        Find all APPROVED + auto_applicable + LOW risk recs and apply them.
        Skips recs where confidence score < 65 (HIGH threshold).
        """
        candidates = self.sf.execute("""
            SELECT cr.rec_id, cr.title, cr.recommended_action,
                   COALESCE(rc.confidence_score, 0) AS confidence_score
            FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.COST_RECOMMENDATIONS cr
            LEFT JOIN CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.RECOMMENDATION_CONFIDENCE rc
                ON rc.rec_id = cr.rec_id
               AND rc.scored_at = (
                   SELECT MAX(rc2.scored_at)
                   FROM CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.RECOMMENDATION_CONFIDENCE rc2
                   WHERE rc2.rec_id = cr.rec_id
               )
            WHERE cr.status         = 'APPROVED'
              AND cr.auto_applicable = TRUE
              AND cr.risk_level     = 'LOW'
              AND cr.effort_level   = 'LOW'
        """)

        results = []
        run_id  = str(uuid.uuid4())

        for rec in candidates:
            confidence = rec.get("CONFIDENCE_SCORE", 0)

            if confidence < 65:
                log.warning(
                    f"[SKIPPED - LOW CONFIDENCE {confidence:.0f}/100] {rec['TITLE']}"
                )
                results.append({
                    "rec_id": rec["REC_ID"],
                    "title":  rec["TITLE"],
                    "status": "skipped_low_confidence",
                    "confidence_score": confidence
                })
                continue

            if self.dry_run:
                log.info(f"[DRY RUN] Would apply: {rec['TITLE']} (confidence={confidence:.0f})")
                results.append({"rec_id": rec["REC_ID"], "status": "dry_run_skipped"})
                continue

            result = self.sf.call_procedure(
                "CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.SP_APPLY_ACTION",
                [rec["REC_ID"], rec["RECOMMENDED_ACTION"], run_id]
            )
            status = "applied" if result.get("success") else "failed"
            log.info(f"[{status.upper()}] {rec['TITLE']} (confidence={confidence:.0f})")
            results.append({
                "rec_id": rec["REC_ID"], "title": rec["TITLE"],
                "status": status, "detail": result,
                "confidence_score": confidence
            })
        return results

    def rollback_action(self, rec_id: str) -> dict:
        """Rollback a previously applied autonomous action by rec_id."""
        run_id = str(uuid.uuid4())
        log.info(f"Rolling back rec_id: {rec_id}")
        result = self.sf.call_procedure(
            "CORTEX_GOVERNANCE_DB.RECOMMENDATIONS.SP_ROLLBACK_ACTION",
            [rec_id, run_id]
        )
        if result.get("success"):
            log.info(f"Rollback succeeded for rec_id={rec_id}")
        else:
            log.error(f"Rollback failed for rec_id={rec_id}: {result.get('error','unknown')}")
        return result


# -------------------------------------------------------
# Notification Service
# -------------------------------------------------------
class NotificationService:
    def __init__(self, sf: SnowflakeClient, config: NotificationConfig):
        self.sf     = sf
        self.config = config

    def _build_slack_payload(
        self,
        summary: dict,
        recs:    list[dict],
        dt_cl:   dict = None
    ) -> dict:
        total_credits = sum(r.get("MONTHLY_CREDITS", 0) or 0 for r in recs)
        total_usd     = sum(r.get("MONTHLY_USD", 0) or 0 for r in recs)
        critical_cnt  = sum(1 for r in recs if r.get("SEVERITY") == "CRITICAL")
        high_cnt      = sum(1 for r in recs if r.get("SEVERITY") == "HIGH")
        dt_cl         = dt_cl or {}

        top_recs_text = "\n".join([
            f"• *[{r.get('LAYER','?')}/{r.get('CATEGORY','?')}]* "
            f"{r.get('TITLE','?')} — Save ~{r.get('MONTHLY_CREDITS',0):.0f} credits/mo"
            for r in recs[:5]
        ])

        dt_text = (
            f"*Dynamic Tables:* {dt_cl.get('dt_findings', 0)} findings "
            f"(~{dt_cl.get('dt_save_credits', 0)} credits/mo savings)\n"
            f"*Clustering:* {dt_cl.get('cluster_findings', 0)} findings "
            f"(~{dt_cl.get('cluster_save_credits', 0)} credits/mo savings)"
        )

        return {
            "blocks": [
                {
                    "type": "header",
                    "text": {
                        "type": "plain_text",
                        "text": f"🔍 Snowflake Cost Agent — {datetime.now().strftime('%Y-%m-%d')}"
                    }
                },
                {"type": "divider"},
                {
                    "type": "section",
                    "fields": [
                        {"type": "mrkdwn", "text": f"*Yesterday Credits:*\n{summary.get('TOTAL_CREDITS_YESTERDAY', 'N/A')}"},
                        {"type": "mrkdwn", "text": f"*Projected Monthly:*\n${summary.get('PROJECTED_MONTHLY_COST_USD', 'N/A')}"},
                        {"type": "mrkdwn", "text": f"*Open Recommendations:*\n{len(recs)} total"},
                        {"type": "mrkdwn", "text": f"*Potential Savings:*\n~{total_credits:.0f} credits (~${total_usd:.0f})/mo"},
                    ]
                },
                {
                    "type": "section",
                    "fields": [
                        {"type": "mrkdwn", "text": f"🚨 *Critical:* {critical_cnt}"},
                        {"type": "mrkdwn", "text": f"⚠️  *High:* {high_cnt}"},
                    ]
                },
                {"type": "divider"},
                {
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": f"*DT & Clustering Findings:*\n{dt_text}"}
                },
                {
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": f"*Top Savings Opportunities:*\n{top_recs_text}"}
                },
                {
                    "type": "context",
                    "elements": [{
                        "type": "mrkdwn",
                        "text": "Review full details in Snowsight › Cost Governance Dashboard"
                    }]
                }
            ]
        }

    def send_slack(self, summary: dict, recs: list[dict], dt_cl: dict = None) -> bool:
        if not self.config.slack_webhook:
            log.warning("SLACK_WEBHOOK_URL not configured; skipping Slack notification.")
            return False
        payload = self._build_slack_payload(summary, recs, dt_cl)
        resp = requests.post(
            self.config.slack_webhook,
            json=payload,
            timeout=10,
            headers={"Content-Type": "application/json"}
        )
        if resp.status_code == 200:
            log.info("Slack notification sent successfully.")
            return True
        log.error(f"Slack notification failed: {resp.status_code} {resp.text}")
        return False

    def send_teams(self, summary: dict, recs: list[dict]) -> bool:
        if not self.config.teams_webhook:
            log.warning("TEAMS_WEBHOOK_URL not configured; skipping Teams notification.")
            return False
        total_credits = sum(r.get("MONTHLY_CREDITS", 0) or 0 for r in recs)
        payload = {
            "@type": "MessageCard",
            "@context": "http://schema.org/extensions",
            "themeColor": "0076D7",
            "summary": "Snowflake Cost Agent Daily Report",
            "sections": [{
                "activityTitle": f"🔍 Snowflake Cost Agent — {datetime.now().strftime('%Y-%m-%d')}",
                "activitySubtitle": f"{len(recs)} recs totaling ~{total_credits:.0f} credits/mo savings",
                "facts": [
                    {"name": "Yesterday Credits",  "value": str(summary.get("TOTAL_CREDITS_YESTERDAY", "N/A"))},
                    {"name": "Projected Monthly",  "value": f"${summary.get('PROJECTED_MONTHLY_COST_USD', 'N/A')}"},
                    {"name": "Critical Issues",    "value": str(sum(1 for r in recs if r.get("SEVERITY") == "CRITICAL"))},
                    {"name": "High Issues",        "value": str(sum(1 for r in recs if r.get("SEVERITY") == "HIGH"))},
                ]
            }]
        }
        resp = requests.post(self.config.teams_webhook, json=payload, timeout=10)
        if resp.status_code in (200, 202):
            log.info("Teams notification sent.")
            return True
        log.error(f"Teams notification failed: {resp.status_code}")
        return False

    def send_budget_alert(self, budget_rows: list[dict]) -> bool:
        """Fire an immediate Slack alert when warehouses exceed budget."""
        if not self.config.slack_webhook or not budget_rows:
            return False
        fields = []
        for row in budget_rows:
            fields.append({
                "type": "mrkdwn",
                "text": (
                    f"*{row.get('WAREHOUSE_NAME','?')}* "
                    f"({row.get('LAYER','?')})\n"
                    f"Status: {row.get('BUDGET_STATUS','?')}\n"
                    f"MTD: {row.get('MTD_CREDITS_USED','?')} / "
                    f"{row.get('MONTHLY_BUDGET_CREDITS','?')} credits "
                    f"({row.get('BUDGET_UTILISATION_PCT','?')}%)"
                )
            })
        payload = {
            "blocks": [
                {
                    "type": "header",
                    "text": {"type": "plain_text", "text": "💰 Budget Alert — Snowflake Cost Agent"}
                },
                {"type": "divider"},
                {"type": "section", "fields": fields[:10]},  # Slack max 10 fields
                {
                    "type": "context",
                    "elements": [{
                        "type": "mrkdwn",
                        "text": "Review TOOL_BUDGET_UTILISATION in Snowsight for full details"
                    }]
                }
            ]
        }
        resp = requests.post(
            self.config.slack_webhook, json=payload, timeout=10,
            headers={"Content-Type": "application/json"}
        )
        if resp.status_code == 200:
            log.info(f"Budget alert sent for {len(budget_rows)} warehouses.")
            return True
        log.error(f"Budget alert failed: {resp.status_code}")
        return False


# -------------------------------------------------------
# CLI Report Printer
# -------------------------------------------------------
class ReportPrinter:
    @staticmethod
    def print_recommendations(recs: list[dict]) -> None:
        if not recs:
            print("No open recommendations found.")
            return
        headers = ["Layer", "Category", "Severity", "Object", "Title",
                   "Credits/Mo", "USD/Mo", "Effort", "Risk", "Auto"]
        rows = [
            [
                r.get("LAYER", "-"),
                r.get("CATEGORY", "-"),
                r.get("SEVERITY", "-"),
                (r.get("OBJECT", "") or "")[:40],
                (r.get("TITLE", "") or "")[:50],
                f"{r.get('MONTHLY_CREDITS', 0) or 0:.1f}",
                f"${r.get('MONTHLY_USD', 0) or 0:.0f}",
                r.get("EFFORT_LEVEL", "-"),
                r.get("RISK_LEVEL", "-"),
                "✓" if r.get("AUTO_APPLICABLE") else "✗",
            ]
            for r in recs
        ]
        print("\n" + "="*80)
        print("  SNOWFLAKE COST GOVERNANCE — OPEN RECOMMENDATIONS")
        print("="*80)
        print(tabulate(rows, headers=headers, tablefmt="grid"))
        total_credits = sum(r.get("MONTHLY_CREDITS", 0) or 0 for r in recs)
        total_usd     = sum(r.get("MONTHLY_USD", 0) or 0 for r in recs)
        print(f"\n  TOTAL POTENTIAL SAVINGS: ~{total_credits:.0f} credits/mo (~${total_usd:.0f}/mo)")
        print("="*80 + "\n")


# -------------------------------------------------------
# Main CLI Entry Point
# -------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Snowflake Cortex Cost Agent Orchestrator")
    parser.add_argument("--run-cycle",      action="store_true", help="Run full agent analysis cycle")
    parser.add_argument("--dry-run",        action="store_true", help="Analyze only, no DB writes")
    parser.add_argument("--report",         action="store_true", help="Print current recommendations")
    parser.add_argument("--apply-approved", action="store_true", help="Apply approved low-risk actions")
    parser.add_argument("--notify",         action="store_true", help="Send Slack/Teams notifications")
    parser.add_argument("--budget-check",   action="store_true", help="Check budget status & alert if needed")
    parser.add_argument("--rollback-rec",   metavar="REC_ID",    help="Rollback a specific applied action")
    parser.add_argument("--model",          default="mistral-large2", help="Cortex LLM model name")
    parser.add_argument("--all",            action="store_true", help="Run cycle + apply + notify + budget-check")
    args = parser.parse_args()

    sf_config    = SnowflakeConfig()
    notif_config = NotificationConfig()
    sf_client    = SnowflakeClient(sf_config)

    try:
        sf_client.connect()
        agent    = CostAgentRunner(sf_client, dry_run=args.dry_run)
        printer  = ReportPrinter()
        notifier = NotificationService(sf_client, notif_config)

        if args.run_cycle or args.all:
            result = agent.run_full_cycle(model=args.model)
            print(json.dumps(result, indent=2, default=str))

        if args.report or args.all:
            recs = agent.get_open_recommendations()
            printer.print_recommendations(recs)

        if args.apply_approved or args.all:
            applied = agent.apply_approved_actions()
            print(f"\nProcessed {len(applied)} autonomous action candidate(s):")
            for a in applied:
                conf_str = f" (confidence={a.get('confidence_score', 0):.0f})" if "confidence_score" in a else ""
                print(f"  [{a['status'].upper()}]{conf_str} {a.get('title','?')}")

        if args.notify or args.all:
            summary = agent.get_executive_summary()
            recs    = agent.get_open_recommendations(limit=20)
            dt_cl   = agent.get_dt_clustering_summary()
            notifier.send_slack(summary, recs, dt_cl)
            notifier.send_teams(summary, recs)

        if args.budget_check or args.all:
            budget_issues = agent.get_budget_status()
            if budget_issues:
                print(f"\n⚠️  {len(budget_issues)} warehouse(s) at or near budget limit:")
                for row in budget_issues:
                    print(f"  {row.get('WAREHOUSE_NAME')} — {row.get('BUDGET_STATUS')} "
                          f"({row.get('BUDGET_UTILISATION_PCT')}% MTD)")
                notifier.send_budget_alert(budget_issues)
            else:
                print("\n✓ All warehouses within budget limits.")

        if args.rollback_rec:
            result = agent.rollback_action(args.rollback_rec)
            print(json.dumps(result, indent=2, default=str))

        if not any(vars(args).values()):
            parser.print_help()

    finally:
        sf_client.close()


if __name__ == "__main__":
    main()
