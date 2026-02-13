# Databricks notebook source
# COMMAND ----------
# All comments are in English as requested.
# This notebook syncs (creates/updates) one Databricks SQL Alert v2 per responsible email
# that currently has pending occurrences (status=false).

dbutils.widgets.text("catalog", "main", "Unity Catalog catalog")
dbutils.widgets.text("schema", "monitoramento", "Unity Catalog schema")

dbutils.widgets.text("warehouse_id", "<SQL_WAREHOUSE_ID>", "SQL Warehouse ID used by the alerts")
dbutils.widgets.text("alerts_parent_path", "/Shared/Alerts/Ocorrencias", "Workspace folder path for the alerts")
dbutils.widgets.text("timezone_id", "America/Sao_Paulo", "Timezone for the schedule")
dbutils.widgets.text("quartz_cron", "0 0/5 * * * ?", "Quartz cron schedule")
dbutils.widgets.text("retrigger_seconds", "3600", "Minimum seconds between notifications for the same alert")

dbutils.widgets.text("alerts_name_prefix", "[OCORR]", "Alert name prefix")
dbutils.widgets.dropdown("notify_on_ok", "false", ["true", "false"], "Notify when returning to OK state (usually false)")

# COMMAND ----------
from databricks.sdk import WorkspaceClient

# Import types defensively, because some SDK versions move names across modules.
try:
    from databricks.sdk.service.sql import (
        AlertV2,
        AlertV2Evaluation,
        AlertV2Notification,
        AlertV2Operand,
        AlertV2OperandColumn,
        AlertV2OperandValue,
        AlertV2Subscription,
        ComparisonOperator,
        CronSchedule,
        SchedulePauseStatus,
        AlertEvaluationState,
    )
except Exception as e:
    raise RuntimeError(
        "Could not import required databricks-sdk SQL alert types. "
        "Please ensure databricks-sdk is available on the cluster."
    ) from e

# COMMAND ----------
catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip()

warehouse_id = dbutils.widgets.get("warehouse_id").strip()
alerts_parent_path = dbutils.widgets.get("alerts_parent_path").strip()
timezone_id = dbutils.widgets.get("timezone_id").strip()
quartz_cron = dbutils.widgets.get("quartz_cron").strip()
retrigger_seconds = int(dbutils.widgets.get("retrigger_seconds").strip())

alerts_name_prefix = dbutils.widgets.get("alerts_name_prefix").strip()
notify_on_ok = dbutils.widgets.get("notify_on_ok").lower() == "true"

table_fqn = f"{catalog}.{schema}.ocorrencias_alerta"
control_fqn = f"{catalog}.{schema}.alert_control"

w = WorkspaceClient()

# COMMAND ----------
# Ensure the control table exists (in case bootstrap hasn't run).
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {control_fqn} (
  email_responsavel STRING NOT NULL,
  alert_id          STRING,
  active            BOOLEAN NOT NULL,
  last_processed_at TIMESTAMP NOT NULL,
  created_at        TIMESTAMP NOT NULL,
  updated_at        TIMESTAMP
)
USING DELTA
""")

# COMMAND ----------
# Discover distinct responsible emails that currently have pending occurrences.
emails = [
    r["email"]
    for r in spark.sql(f"""
        SELECT DISTINCT email_responsavel AS email
        FROM {table_fqn}
        WHERE status = false AND email_responsavel IS NOT NULL
    """).collect()
]

# COMMAND ----------
# Load existing alerts and index by display_name to avoid duplicates.
# Note: list_alerts can return many; consider filtering by parent path if needed.
existing_by_name = {}
for a in w.alerts_v2.list_alerts():
    if a.display_name is not None:
        existing_by_name[a.display_name] = a

def make_alert_name(email: str) -> str:
    return f"{alerts_name_prefix} {email}".strip()

# COMMAND ----------
# Create or update an alert per email.
synced = 0

for email in emails:
    display_name = make_alert_name(email)

    # The alert query returns a first-row trigger=1 plus up to 100 pending occurrences.
    query_text = f"""
SELECT
  1 AS trigger,
  nome_ocorrencia,
  descricao_ocorrencia
FROM {table_fqn}
WHERE status = false
  AND email_responsavel = '{email}'
ORDER BY created_at DESC
LIMIT 100
""".strip()

    alert_obj = AlertV2(
        display_name=display_name,
        query_text=query_text,
        warehouse_id=warehouse_id,
        parent_path=alerts_parent_path,
        schedule=CronSchedule(
            quartz_cron_schedule=quartz_cron,
            timezone_id=timezone_id,
            pause_status=SchedulePauseStatus.UNPAUSED,
        ),
        evaluation=AlertV2Evaluation(
            source=AlertV2OperandColumn(name="trigger"),
            comparison_operator=ComparisonOperator.EQUAL,
            threshold=AlertV2Operand(value=AlertV2OperandValue(double_value=1.0)),
            empty_result_state=AlertEvaluationState.OK,
            notification=AlertV2Notification(
                retrigger_seconds=retrigger_seconds,
                notify_on_ok=notify_on_ok,
                subscriptions=[AlertV2Subscription(user_email=email)],
            ),
        ),
        custom_summary=f"Pending occurrences - {email}",
        custom_description="""
<p>Pending occurrences for this owner:</p>
{{QUERY_RESULT_TABLE}}
<p><a href="{{ALERT_URL}}" target="_blank">Open alert in Databricks</a></p>
""".strip(),
    )

    if display_name in existing_by_name:
        alert_id = existing_by_name[display_name].id
        w.alerts_v2.update_alert(
            id=alert_id,
            alert=alert_obj,
            update_mask="query_text,warehouse_id,parent_path,schedule,evaluation,custom_summary,custom_description",
        )
    else:
        created = w.alerts_v2.create_alert(alert_obj)
        alert_id = created.id

    # Upsert into control table, preserving last_processed_at if it already exists.
    spark.sql(f"""
      MERGE INTO {control_fqn} t
      USING (
        SELECT
          '{email}' AS email_responsavel,
          '{alert_id}' AS alert_id,
          true AS active,
          current_timestamp() AS now_ts
      ) s
      ON t.email_responsavel = s.email_responsavel
      WHEN MATCHED THEN UPDATE SET
        t.alert_id = s.alert_id,
        t.active = s.active,
        t.updated_at = s.now_ts
      WHEN NOT MATCHED THEN INSERT (
        email_responsavel, alert_id, active, last_processed_at, created_at, updated_at
      ) VALUES (
        s.email_responsavel, s.alert_id, s.active, TIMESTAMP('1970-01-01'), s.now_ts, s.now_ts
      )
    """)

    synced += 1

print(f"Synced {synced} alert(s).")
