# Databricks notebook source
# MAGIC %md
# MAGIC # 02-02 · Demand-planning live monitor
# MAGIC What the demand-planning team sees: hardware delays per cell, detection latency and
# MAGIC which product lines / SKUs are exposed. Run after (or while) the telemetry pipeline runs.
# MAGIC The same queries power the AI/BI dashboard (docs/dashboard.md).

# COMMAND ----------

dbutils.widgets.text("catalog", "dsc_dev", "Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()

# COMMAND ----------

# MAGIC %md ### Current cell status (RAG)

# COMMAND ----------

display(spark.sql(f"""
  SELECT plant_id, cell_id, product_line, cell_status, delay_pct, delay_events, critical_events,
         units_produced, avg_cycle_ratio, round(lost_seconds/60,1) AS lost_minutes, last_event_ts
  FROM {CATALOG}.gold.cell_status_current ORDER BY cell_status DESC, delay_pct DESC"""))

# COMMAND ----------

# MAGIC %md ### Latest alerts and end-to-end detection latency

# COMMAND ----------

display(spark.sql(f"""
  SELECT event_ts, alert_ts, detection_latency_sec, plant_id, cell_id, machine_id, product_line,
         severity, delay_reason, cycle_time_sec, target_cycle_time_sec
  FROM {CATALOG}.gold.cell_delay_alerts ORDER BY event_ts DESC LIMIT 50"""))

# COMMAND ----------

# MAGIC %md ### 5-minute window trend

# COMMAND ----------

display(spark.sql(f"""
  SELECT window_start, cell_id, delay_pct, units_produced, avg_cycle_ratio
  FROM {CATALOG}.gold.cell_health_5min ORDER BY window_start DESC, cell_id LIMIT 200"""))

# COMMAND ----------

# MAGIC %md ### Demand exposure (requires the supply-chain pipeline + health-check views)

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {CATALOG}.gold.vw_cell_delay_demand_impact ORDER BY lost_minutes DESC"))
