# Databricks notebook source
# MAGIC %md
# MAGIC # 03-03 · Table maintenance & health
# MAGIC * Pipeline-owned tables (bronze/silver/gold) are maintained automatically by the
# MAGIC   pipeline (OPTIMIZE / VACUUM) and by **predictive optimization** - don't run
# MAGIC   OPTIMIZE on them manually.
# MAGIC * This notebook maintains the tables we own outside the pipelines and reports the
# MAGIC   physical layout of every table (file counts / sizes), the #1 indicator of slow scans.

# COMMAND ----------

dbutils.widgets.text("catalog", "dsc_dev", "Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()

OWNED_TABLES = [
    f"{CATALOG}.gold.supplier_pricing_secure",
    f"{CATALOG}.ops.dq_expectation_results",
    f"{CATALOG}.ops.query_benchmark_results",
]

# COMMAND ----------

for t in OWNED_TABLES:
    try:
        spark.sql(f"OPTIMIZE {t}")
        spark.sql(f"ANALYZE TABLE {t} COMPUTE STATISTICS FOR ALL COLUMNS")
        print(f"optimized + analyzed {t}")
    except Exception as e:  # noqa: BLE001
        print(f"skip {t}: {str(e)[:150]}")

# COMMAND ----------

rows = []
for schema in ("bronze", "silver", "gold", "ops"):
    for r in spark.sql(f"SHOW TABLES IN {CATALOG}.{schema}").collect():
        if r["isTemporary"]:
            continue
        fq = f"{CATALOG}.{schema}.{r['tableName']}"
        try:
            d = spark.sql(f"DESCRIBE DETAIL {fq}").first()
            rows.append((fq, d["numFiles"], round((d["sizeInBytes"] or 0) / 1024 / 1024, 2),
                         ",".join(d["clusteringColumns"] or []) if "clusteringColumns" in d.asDict() else None))
        except Exception:  # noqa: BLE001 - views / MVs without detail
            pass
display(spark.createDataFrame(rows, "table string, num_files long, size_mb double, clustering string")
        .orderBy("table"))
