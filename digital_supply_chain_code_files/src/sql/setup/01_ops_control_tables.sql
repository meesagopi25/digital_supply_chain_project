-- =====================================================================
-- Operational control tables (watermarks, replay state, DQ results)
-- Placeholder {{catalog}} is replaced by the runner (or by you in the SQL editor)
-- =====================================================================

CREATE TABLE IF NOT EXISTS {{catalog}}.ops.extract_watermark (
  source_system     STRING    COMMENT 'Logical legacy source, e.g. erp_monthly',
  last_batch_month  DATE      COMMENT 'Last business month extracted to the landing zone',
  batches_written   INT,
  updated_at        TIMESTAMP
) COMMENT 'High-water mark for the simulated on-prem legacy extracts';

CREATE TABLE IF NOT EXISTS {{catalog}}.ops.telemetry_replay_state (
  replay_id         STRING,
  cursor_ts         TIMESTAMP COMMENT 'Next source (historical) timestamp to replay',
  batches_sent      BIGINT,
  events_sent       BIGINT,
  updated_at        TIMESTAMP
) COMMENT 'Cursor for the manufacturing telemetry replay simulator';

CREATE TABLE IF NOT EXISTS {{catalog}}.ops.dq_expectation_results (
  pipeline_name     STRING,
  flow_name         STRING,
  expectation       STRING,
  passed_records    BIGINT,
  failed_records    BIGINT,
  update_ts         TIMESTAMP,
  captured_at       TIMESTAMP
) COMMENT 'Data-quality expectation results harvested from the pipeline event logs';

CREATE TABLE IF NOT EXISTS {{catalog}}.ops.query_benchmark_results (
  run_id            STRING,
  query_name        STRING,
  table_variant     STRING COMMENT 'baseline | tuned',
  scale_factor      INT,
  duration_sec      DOUBLE,
  rows_returned     BIGINT,
  captured_at       TIMESTAMP
) COMMENT 'Timings captured by 04_analytics/01_sql_tuning_benchmark';
