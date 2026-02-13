-- Databricks Occurrence Alerting
-- All comments are in English as requested.

-- =========================================================
-- 0) Set your target catalog and schema (Unity Catalog)
-- =========================================================
-- Replace the placeholders below before running:
--   <CATALOG>.<SCHEMA>

CREATE SCHEMA IF NOT EXISTS <CATALOG>.<SCHEMA>;

-- =========================================================
-- 1) Main table: occurrences
--    status = false -> pending (must alert)
--    status = true  -> already alerted
-- =========================================================
CREATE TABLE IF NOT EXISTS <CATALOG>.<SCHEMA>.ocorrencias_alerta (
  -- Surrogate key to avoid ambiguous updates
  ocorrencia_id BIGINT GENERATED ALWAYS AS IDENTITY,

  nome_ocorrencia      STRING    NOT NULL,
  descricao_ocorrencia STRING    NOT NULL,
  email_responsavel    STRING    NOT NULL,

  status     BOOLEAN   NOT NULL,     -- false=pending, true=alerted
  created_at TIMESTAMP NOT NULL,
  updated_at TIMESTAMP,
  alerted_at TIMESTAMP,

  -- Optional: traceability / grouping
  alert_batch_id STRING
)
USING DELTA
TBLPROPERTIES (
  -- Optional but useful for audit/debug if you later need CDC
  delta.enableChangeDataFeed = true
);

-- =========================================================
-- 2) Control table: one row per email to track processing
-- =========================================================
CREATE TABLE IF NOT EXISTS <CATALOG>.<SCHEMA>.alert_control (
  email_responsavel STRING    NOT NULL,
  alert_id          STRING,               -- SQL Alert v2 id
  active            BOOLEAN   NOT NULL,   -- disable without deleting

  -- The last alert evaluation timestamp already handled by the job
  last_processed_at TIMESTAMP NOT NULL,

  created_at        TIMESTAMP NOT NULL,
  updated_at        TIMESTAMP
)
USING DELTA;

-- =========================================================
-- 3) Event log table: append-only audit trail
-- =========================================================
CREATE TABLE IF NOT EXISTS <CATALOG>.<SCHEMA>.alert_event_log (
  event_id BIGINT GENERATED ALWAYS AS IDENTITY,

  alert_id          STRING,
  email_responsavel STRING NOT NULL,

  alert_state   STRING,        -- OK / TRIGGERED / ERROR / UNKNOWN
  evaluated_at  TIMESTAMP,     -- alert evaluation time
  processed_at  TIMESTAMP,     -- when we updated status=true

  rows_marked   BIGINT,
  notes         STRING
)
USING DELTA;

-- =========================================================
-- 4) Helper view: pending occurrences
-- =========================================================
CREATE OR REPLACE VIEW <CATALOG>.<SCHEMA>.vw_ocorrencias_pendentes AS
SELECT
  ocorrencia_id,
  nome_ocorrencia,
  descricao_ocorrencia,
  email_responsavel,
  created_at
FROM <CATALOG>.<SCHEMA>.ocorrencias_alerta
WHERE status = false;
