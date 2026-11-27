# Databricks notebook source
# MAGIC %md
# MAGIC # 03-02 · Data-quality report from the pipeline event logs
# MAGIC Harvests expectation pass/fail counts with the `event_log()` table-valued function and
# MAGIC appends them to `ops.dq_expectation_results` for trending / alerting.

# COMMAND ----------

dbutils.widgets.text("catalog", "dsc_dev", "Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()

# One table per pipeline is enough to reach its event log
PIPELINE_ANCHORS = {
    "dsc_supply_chain_pipeline": f"{CATALOG}.silver.orders",
    "dsc_telemetry_pipeline": f"{CATALOG}.silver.mfg_telemetry",
}

# COMMAND ----------

frames = []
for pipeline, anchor in PIPELINE_ANCHORS.items():
    try:
        frames.append(spark.sql(f"""
          SELECT '{pipeline}'                                   AS pipeline_name,
                 origin.flow_name                               AS flow_name,
                 e.name                                         AS expectation,
                 CAST(e.passed_records AS BIGINT)               AS passed_records,
                 CAST(e.failed_records AS BIGINT)               AS failed_records,
                 timestamp                                      AS update_ts,
                 current_timestamp()                            AS captured_at
          FROM event_log(TABLE({anchor}))
          LATERAL VIEW explode(from_json(details:flow_progress:data_quality:expectations,
               'array<struct<name:string,dataset:string,passed_records:int,failed_records:int>>')) AS e
          WHERE event_type = 'flow_progress'
            AND details:flow_progress:data_quality:expectations IS NOT NULL
            AND timestamp > coalesce((SELECT max(update_ts) FROM {CATALOG}.ops.dq_expectation_results
                                      WHERE pipeline_name = '{pipeline}'), TIMESTAMP'1900-01-01')
        """))
    except Exception as e:  # noqa: BLE001 - pipeline may not have run yet
        print(f"skip {pipeline}: {str(e)[:200]}")

if frames:
    dq = frames[0]
    for f in frames[1:]:
        dq = dq.unionByName(f)
    dq.write.mode("append").saveAsTable(f"{CATALOG}.ops.dq_expectation_results")

# COMMAND ----------

display(spark.sql(f"""
  SELECT pipeline_name, flow_name, expectation,
         sum(passed_records) AS passed, sum(failed_records) AS failed,
         round(sum(failed_records) / nullif(sum(passed_records) + sum(failed_records), 0) * 100, 3) AS failed_pct
  FROM {CATALOG}.ops.dq_expectation_results
  GROUP BY ALL ORDER BY failed DESC"""))

# COMMAND ----------

display(spark.sql(f"""
  SELECT order_item_id, order_id, quantity, sales_amount, order_ts, _source_file, _quarantined_at
  FROM {CATALOG}.silver.orders_quarantine ORDER BY _quarantined_at DESC LIMIT 100"""))
