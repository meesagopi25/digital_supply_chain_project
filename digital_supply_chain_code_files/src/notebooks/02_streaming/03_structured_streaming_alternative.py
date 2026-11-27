# Databricks notebook source
# MAGIC %md
# MAGIC # 02-03 · (Reference) Same telemetry flow with plain Structured Streaming
# MAGIC The project standard is the declarative pipeline (`src/pipelines/telemetry`). This
# MAGIC notebook shows the imperative equivalent for comparison / interviews:
# MAGIC Auto Loader -> foreachBatch MERGE -> Delta, with an explicit checkpoint.
# MAGIC
# MAGIC **Serverless note:** serverless compute supports `trigger(availableNow=True)` only
# MAGIC (no fixed-interval / continuous triggers) - schedule this notebook in a job to
# MAGIC micro-batch, or use the DLT pipeline in continuous mode.

# COMMAND ----------

dbutils.widgets.text("catalog", "dsc_dev", "Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()

import os
import sys

SRC = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from dsc.common import config as C
from dsc.common.utils import add_audit_columns, normalize_columns
from dsc.transformations.telemetry import classify_delay, enrich_with_cell_reference, silver_telemetry

P = C.LakehousePaths(CATALOG)
TARGET = P.ops("mfg_telemetry_sss_demo")
CHECKPOINT = f"{P.landing_root}/_checkpoints/mfg_telemetry_sss_demo"

spark.sql(f"""CREATE TABLE IF NOT EXISTS {TARGET} (
  event_id STRING, machine_id INT, cell_id STRING, event_ts TIMESTAMP, machine_status STRING,
  error_code STRING, cycle_time_sec DOUBLE, target_cycle_time_sec DOUBLE, is_delay BOOLEAN,
  severity STRING, delay_reason STRING) CLUSTER BY (cell_id)""")

# COMMAND ----------

cells = spark.read.option("header", "true").csv(f"{P.landing(C.FEED_REFERENCE)}/cell_product_line_map.csv")
raw = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "json")
       .option("cloudFiles.schemaLocation", f"{CHECKPOINT}/schema")
       .option("cloudFiles.inferColumnTypes", "false")
       .load(P.landing(C.FEED_TELEMETRY)))
events = classify_delay(enrich_with_cell_reference(silver_telemetry(normalize_columns(add_audit_columns(raw))), cells))


def upsert(batch_df, batch_id):
    (batch_df.dropDuplicates(["event_id"]).createOrReplaceTempView("updates"))
    batch_df.sparkSession.sql(f"""
      MERGE INTO {TARGET} t USING (
        SELECT event_id, machine_id, cell_id, event_ts, machine_status, error_code, cycle_time_sec,
               target_cycle_time_sec, is_delay, severity, delay_reason FROM updates) s
      ON t.event_id = s.event_id
      WHEN NOT MATCHED THEN INSERT *""")


q = (events.writeStream.foreachBatch(upsert)
     .option("checkpointLocation", CHECKPOINT)
     .trigger(availableNow=True).start())
q.awaitTermination()
display(spark.sql(f"SELECT cell_id, count_if(is_delay) delays, count(*) events FROM {TARGET} GROUP BY cell_id ORDER BY cell_id"))
