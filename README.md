# Databricks Occurrence Alerting

This repo provides a Databricks-only solution to notify responsible owners about **pending occurrences** stored in a Delta table.

**Business rule**
- `status = false` → pending (must alert)
- `status = true`  → already alerted

The solution uses only Databricks components:
- **Databricks SQL Alerts (v2)** to send email notifications.
- **Databricks Workflows (Jobs)** to orchestrate:
  1) creation/update of one alert per `email_responsavel`
  2) marking occurrences as alerted (`status=true`) once an alert is detected as `TRIGGERED`.

> Note: recipients usually need to exist as users in the Databricks workspace, or you must have an admin-configured notification destination, depending on your workspace setup.

---

## Repository layout

- `sql/01_create_schema_and_tables.sql`  
  Creates the required Delta tables and a helper view.

- `notebooks/00_bootstrap_tables.py`  
  Runs the SQL creation script from a notebook (handy for first-time setup).

- `notebooks/01_sync_sql_alerts_v2.py`  
  Creates/updates **one SQL Alert v2 per responsible email** found in the pending occurrences.

- `notebooks/02_mark_alerted_from_alert_state.py`  
  Polls alerts; when an alert is `TRIGGERED` and newer than `last_processed_at`, it marks occurrences as alerted.

- `notebooks/03_demo_seed_data.py`  
  Optional demo data generator.

- `conf/config.example.json`  
  Example configuration values.

---

## Prerequisites

1) A Unity Catalog catalog+schema you can write to.

2) A running **SQL Warehouse** (the alerts will execute on this warehouse).

3) Databricks SQL **Alerts v2** enabled in your workspace (preview features may require admin enablement).

---

## Setup

### Step 1 — Create tables
Run either:
- the SQL script directly in a SQL editor: `sql/01_create_schema_and_tables.sql`, or
- the notebook `notebooks/00_bootstrap_tables.py`.

### Step 2 — Configure parameters
Copy `conf/config.example.json` to `conf/config.json` (optional) and/or set notebook widgets.

Key settings:
- `catalog`, `schema`
- `warehouse_id`
- `alerts_parent_path`
- alert schedule (Quartz cron + timezone)

### Step 3 — Create a Workflow (Job)
Create a Databricks Workflow with two tasks:

**Task A: Sync Alerts**
- Notebook: `01_sync_sql_alerts_v2.py`
- Schedule: e.g., hourly or daily

**Task B: Mark Alerted**
- Notebook: `02_mark_alerted_from_alert_state.py`
- Schedule: e.g., every 5–10 minutes (depending on how fast you want the status to flip)

Recommended dependency:
- Task B can run independently, but it’s convenient to run Task A at least once before Task B.

---

## How the alert email looks

Each alert query returns:
- a `trigger` column with value `1` (first row), plus
- up to 100 pending occurrences for that `email_responsavel`.

In the alert configuration, the email body uses:
- `{{QUERY_RESULT_TABLE}}` to embed a table of results (up to 100 rows).

---

## Data model

### `ocorrencias_alerta`
Primary table holding occurrences.

Recommended columns include:
- `ocorrencia_id` (identity)
- `created_at`, `updated_at`, `alerted_at` timestamps

### `alert_control`
One row per responsible email with:
- `alert_id` (Databricks SQL alert id)
- `last_processed_at` (latest trigger timestamp already handled)

### `alert_event_log`
Append-only log for audit/troubleshooting.

---

## Notes / Operational tips

- If you do not want to create one alert per email, you can use notification destinations or other routing, but per-email alerts is the simplest Databricks-only approach.
- If you expect duplicates, do not rely on `(nome_ocorrencia, descricao_ocorrencia, email_responsavel)` as a key. Use `ocorrencia_id`.
- Keep `mark_alerted` idempotent: it only flips `status=false → true`.

---

## License
MIT (feel free to change).
