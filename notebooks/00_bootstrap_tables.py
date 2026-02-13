# Databricks notebook source
# COMMAND ----------
# All comments are in English as requested.

dbutils.widgets.text("catalog", "main", "Unity Catalog catalog")
dbutils.widgets.text("schema", "monitoramento", "Unity Catalog schema")

dbutils.widgets.text(
    "sql_file_path",
    "dbfs:/FileStore/databricks-occurrence-alerting/sql/01_create_schema_and_tables.sql",
    "DBFS path to the SQL creation script (optional)",
)

dbutils.widgets.dropdown("run_from_embedded_sql", "true", ["true", "false"], "Run using embedded SQL instead of reading from DBFS")

catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip()
run_from_embedded_sql = dbutils.widgets.get("run_from_embedded_sql").lower() == "true"

# COMMAND ----------
# This notebook creates the required schema/tables/view.
# You can either:
# 1) run the embedded SQL below (default), or
# 2) upload the SQL file to DBFS and execute it from a file.

embedded_sql = f"""{sql_script}"""
embedded_sql = embedded_sql.replace("<CATALOG>", catalog).replace("<SCHEMA>", schema)

if run_from_embedded_sql:
    for stmt in [s.strip() for s in embedded_sql.split(";") if s.strip()]:
        spark.sql(stmt)
else:
    sql_file_path = dbutils.widgets.get("sql_file_path").strip()
    sql_text = dbutils.fs.head(sql_file_path, 10_000_000)
    sql_text = sql_text.replace("<CATALOG>", catalog).replace("<SCHEMA>", schema)
    for stmt in [s.strip() for s in sql_text.split(";") if s.strip()]:
        spark.sql(stmt)

print(f"Created/verified objects in {catalog}.{schema}")
