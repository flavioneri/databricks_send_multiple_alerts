# Databricks notebook source
# COMMAND ----------
# All comments are in English as requested.
# This notebook polls SQL Alert v2 states and, when an alert is TRIGGERED,
# it marks pending occurrences (status=false) as alerted (status=true).

dbutils.widgets.text("catalog", "main", "Unity Catalog catalog")
dbutils.widgets.text("schema", "monitoramento", "Unity Catalog schema")

dbutils.widgets.dropdown("only_active", "true", ["true", "false"], "Process only active emails in alert_control")
dbutils.widgets.dropdown("write_event_log", "true", ["true", "false"], "Append to alert_event_log")

# COMMAND ----------
from databricks.sdk import WorkspaceClient

catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip()

only_active = dbutils.widgets.get("only_active").lower() == "true"
write_event_log = dbutils.widgets.get("write_event_log").lower() == "true"

table_fqn = f"{catalog}.{schema}.ocorrencias_alerta"
control_fqn = f"{catalog}.{schema}.alert_control"
event_log_fqn = f"{catalog}.{schema}.alert_event_log"

w = WorkspaceClient()

# COMMAND ----------
# Ensure event log exists (in case bootstrap hasn't run).
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {event_log_fqn} (
  event_id BIGINT GENERATED ALWAYS AS IDENTITY,
  alert_id          STRING,
  email_responsavel STRING NOT NULL,
  alert_state   STRING,
  evaluated_at  TIMESTAMP,
  processed_at  TIMESTAMP,
  rows_marked   BIGINT,
  notes         STRING
)
USING DELTA
""")

# COMMAND ----------
control_query = f"SELECT * FROM {control_fqn}"
if only_active:
    control_query += " WHERE active = true"

control_rows = spark.sql(control_query).collect()

# COMMAND ----------
def to_spark_ts(iso_ts: str):
    # Convert an ISO timestamp string to Spark timestamp using SQL parser.
    # If parsing fails, return None.
    if iso_ts is None:
        return None
    try:
        return spark.sql(f"SELECT to_timestamp('{iso_ts}') AS ts").collect()[0]["ts"]
    except Exception:
        return None

processed_count = 0

for r in control_rows:
    email = r["email_responsavel"]
    alert_id = r["alert_id"]
    last_processed_at = r["last_processed_at"]

    if not alert_id:
        continue

    # Fetch alert details.
    a = w.alerts_v2.get_alert(id=alert_id)

    # SDK field shapes can vary. Try the common locations first.
    state = None
    last_eval_iso = None

    if getattr(a, "evaluation", None) is not None:
        state = getattr(a.evaluation, "state", None)
        last_eval_iso = getattr(a.evaluation, "last_evaluated_at", None)

    evaluated_at = to_spark_ts(last_eval_iso)

    # If not TRIGGERED or timestamp missing, skip.
    if state != "TRIGGERED" or evaluated_at is None:
        continue

    # Idempotency: only process if this trigger is newer than what we've processed.
    if evaluated_at <= last_processed_at:
        continue

    # Mark all pending occurrences for this email as alerted.
    spark.sql(f"""
      UPDATE {table_fqn}
      SET status = true,
          updated_at = current_timestamp(),
          alerted_at = current_timestamp()
      WHERE status = false
        AND email_responsavel = '{email}'
    """)

    # Count how many rows are now true for this update window (best-effort).
    # Note: Spark SQL does not return affected row counts for UPDATE in all contexts.
    rows_marked = spark.sql(f"""
      SELECT COUNT(*) AS c
      FROM {table_fqn}
      WHERE status = true AND email_responsavel = '{email}'
        AND alerted_at >= (current_timestamp() - INTERVAL 10 MINUTES)
    """).collect()[0]["c"]

    # Update control table timestamp.
    spark.sql(f"""
      UPDATE {control_fqn}
      SET last_processed_at = to_timestamp('{last_eval_iso}'),
          updated_at = current_timestamp()
      WHERE email_responsavel = '{email}'
    """)

    if write_event_log:
        spark.sql(f"""
          INSERT INTO {event_log_fqn} (
            alert_id, email_responsavel, alert_state, evaluated_at, processed_at, rows_marked, notes
          ) VALUES (
            '{alert_id}', '{email}', '{state}', to_timestamp('{last_eval_iso}'), current_timestamp(), {rows_marked},
            'Marked pending occurrences as alerted based on alert TRIGGERED state.'
          )
        """)

    processed_count += 1

print(f"Processed {processed_count} triggered alert(s).")
