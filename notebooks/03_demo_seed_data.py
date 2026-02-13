# Databricks notebook source
# COMMAND ----------
# All comments are in English as requested.
# This notebook seeds demo data into ocorrencias_alerta.

dbutils.widgets.text("catalog", "main", "Unity Catalog catalog")
dbutils.widgets.text("schema", "monitoramento", "Unity Catalog schema")
dbutils.widgets.text("rows_per_email", "3", "How many occurrences to insert per email")
dbutils.widgets.text("emails_csv", "alice@company.com,bob@company.com", "Comma-separated emails")

# COMMAND ----------
catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip()
rows_per_email = int(dbutils.widgets.get("rows_per_email").strip())
emails = [e.strip() for e in dbutils.widgets.get("emails_csv").split(",") if e.strip()]

table_fqn = f"{catalog}.{schema}.ocorrencias_alerta"

# COMMAND ----------
# Insert pending occurrences (status=false).
for email in emails:
    for i in range(rows_per_email):
        spark.sql(f"""
          INSERT INTO {table_fqn} (
            nome_ocorrencia, descricao_ocorrencia, email_responsavel,
            status, created_at, updated_at, alerted_at, alert_batch_id
          )
          VALUES (
            'Demo occurrence {i+1}',
            'This is a demo occurrence for {email} (row {i+1}).',
            '{email}',
            false,
            current_timestamp(),
            NULL,
            NULL,
            'demo'
          )
        """)

print(f"Inserted demo data for {len(emails)} email(s), {rows_per_email} occurrence(s) each.")
