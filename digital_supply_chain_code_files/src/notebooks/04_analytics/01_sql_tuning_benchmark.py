# Databricks notebook source
# MAGIC %md
# MAGIC # 04-01 · SQL tuning benchmark - Health Check "hours -> seconds"
# MAGIC
# MAGIC Builds two copies of `gold.fact_order_fulfillment`, optionally inflated by
# MAGIC `scale_factor` to make the effect visible on a POC-sized dataset:
# MAGIC
# MAGIC | Variant | Layout |
# MAGIC |---|---|
# MAGIC | `ops.fact_order_fulfillment_baseline` | many small files, random order, no clustering, no stats (typical legacy lift-and-shift) |
# MAGIC | `ops.fact_order_fulfillment_tuned` | **liquid clustering** on `(order_date, market)`, `OPTIMIZE`, column statistics |
# MAGIC
# MAGIC Then runs the same Health Check queries against both and records timings in
# MAGIC `ops.query_benchmark_results`. Open each query's **Query profile** to compare
# MAGIC *files read / files pruned* - that's the real story (timings on tiny data are noisy).
# MAGIC
# MAGIC Free Edition: keep `scale_factor` <= 20 (~4M rows) to stay within daily compute quota.

# COMMAND ----------

dbutils.widgets.text("catalog", "dsc_dev", "Catalog")
dbutils.widgets.text("scale_factor", "10", "Inflate rows x N")
CATALOG = dbutils.widgets.get("catalog").strip()
SF = int(dbutils.widgets.get("scale_factor"))

import time
import uuid

SRC_TABLE = f"{CATALOG}.gold.fact_order_fulfillment"
BASE = f"{CATALOG}.ops.fact_order_fulfillment_baseline"
TUNED = f"{CATALOG}.ops.fact_order_fulfillment_tuned"
RUN_ID = str(uuid.uuid4())[:8]

# COMMAND ----------

# MAGIC %md ## 1 · Build the baseline (untuned) copy

# COMMAND ----------

from pyspark.sql import functions as F

src = spark.read.table(SRC_TABLE)
inflated = (src.withColumn("_copy", F.explode(F.sequence(F.lit(1), F.lit(SF))))
            .withColumn("order_item_id", F.col("order_item_id") * 1000 + F.col("_copy"))
            .withColumn("order_date", F.date_add("order_date", -365 * (F.col("_copy") - 1)))  # spread over years
            .drop("_copy"))
(inflated.repartition(200)            # deliberately fragmented: many small files
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(BASE))
print(f"baseline rows: {spark.read.table(BASE).count():,}")

# COMMAND ----------

# MAGIC %md ## 2 · Build the tuned copy (liquid clustering + OPTIMIZE + statistics)

# COMMAND ----------

spark.sql(f"CREATE OR REPLACE TABLE {TUNED} CLUSTER BY (order_date, market) AS SELECT * FROM {BASE}")
spark.sql(f"OPTIMIZE {TUNED}")
spark.sql(f"ANALYZE TABLE {TUNED} COMPUTE STATISTICS FOR ALL COLUMNS")
display(spark.sql(f"""
  SELECT 'baseline' AS variant, numFiles, round(sizeInBytes/1048576,1) AS size_mb FROM (DESCRIBE DETAIL {BASE})
  UNION ALL
  SELECT 'tuned', numFiles, round(sizeInBytes/1048576,1) FROM (DESCRIBE DETAIL {TUNED})"""))

# COMMAND ----------

# MAGIC %md ## 3 · Benchmark the Health Check queries

# COMMAND ----------

QUERIES = {
    "late_hotspots_90d": """
        SELECT order_region, shipping_mode, count(*) AS lines,
               round(avg(CAST(is_late AS INT))*100,1) AS late_pct
        FROM {t}
        WHERE order_date BETWEEN '2017-07-01' AND '2017-09-30' AND NOT is_cancelled
        GROUP BY order_region, shipping_mode""",
    "market_month_otif": """
        SELECT date_trunc('MONTH', order_date) AS m, count(DISTINCT order_id) AS orders,
               avg(CAST(is_on_time_in_full AS INT)) AS otif
        FROM {t} WHERE market = 'Europe' AND order_date >= '2017-01-01'
        GROUP BY 1""",
    "single_day_drilldown": """
        SELECT * FROM {t} WHERE order_date = '2017-09-15' AND market = 'LATAM'""",
}


def run(sql):
    t0 = time.time()
    n = spark.sql(sql).count()      # force full execution
    return round(time.time() - t0, 3), n


results = []
for name, q in QUERIES.items():
    for variant, table in (("baseline", BASE), ("tuned", TUNED)):
        run(q.format(t=table))                       # warm-up (metadata / plan cache)
        secs, n = run(q.format(t=table))
        results.append((RUN_ID, name, variant, SF, secs, n))
        print(f"{name:<22} {variant:<9} {secs:>7}s  rows={n}")

res = spark.createDataFrame(results, "run_id string, query_name string, table_variant string, scale_factor int, "
                                     "duration_sec double, rows_returned long").withColumn("captured_at", F.current_timestamp())
res.write.mode("append").saveAsTable(f"{CATALOG}.ops.query_benchmark_results")
display(res.groupBy("query_name").pivot("table_variant").sum("duration_sec"))

# COMMAND ----------

# MAGIC %md ## 4 · Prove the pruning
# MAGIC Run the `EXPLAIN` below, then open **View -> Query profile** on the cell above and compare
# MAGIC *Files read* vs *Files pruned* for the two variants.

# COMMAND ----------

print(spark.sql(f"EXPLAIN FORMATTED {QUERIES['single_day_drilldown'].format(t=TUNED)}").first()[0][:3000])
