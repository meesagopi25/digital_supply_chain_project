# Databricks notebook source
# MAGIC %md
# MAGIC # 00-01 · Set up Unity Catalog objects
# MAGIC
# MAGIC Creates the catalog, the medallion schemas, the landing / Kaggle volumes and the
# MAGIC operational control tables.
# MAGIC
# MAGIC | Object | Purpose |
# MAGIC |---|---|
# MAGIC | `<catalog>.raw.landing` (volume) | simulated on-prem extracts, supplier feeds, telemetry |
# MAGIC | `<catalog>.raw.kaggle` (volume) | the Kaggle CSV files you upload |
# MAGIC | `bronze / silver / gold` | medallion layers (owned by the DLT pipelines) |
# MAGIC | `security` | row-filter / column-mask functions + entitlement tables |
# MAGIC | `ops` | watermarks, replay state, data-quality results, tuning benchmarks |
# MAGIC
# MAGIC **Free Edition note:** if `CREATE CATALOG` is not permitted in your workspace, re-run
# MAGIC with the widget `catalog = workspace` (the default catalog every workspace has) and use
# MAGIC the same value for the bundle variable `catalog` (see `databricks.yml`).

# COMMAND ----------

dbutils.widgets.text("catalog", "dsc_dev", "Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()

import os
import sys

SRC = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from dsc.common import config as C
from dsc.common.sql_runner import run_sql_file

P = C.LakehousePaths(CATALOG)
print(f"catalog={CATALOG}  src={SRC}")

# COMMAND ----------

# MAGIC %md ## 1 · Catalog

# COMMAND ----------

existing = [r[0] for r in spark.sql("SHOW CATALOGS").collect()]
if CATALOG in existing:
    print(f"Catalog {CATALOG} already exists")
else:
    try:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG} COMMENT 'Digital Supply Chain Lakehouse POC'")
        print(f"Created catalog {CATALOG}")
    except Exception as e:  # noqa: BLE001
        raise RuntimeError(
            f"Could not create catalog '{CATALOG}': {e}\n"
            "-> Re-run this notebook with catalog = 'workspace' and set the bundle variable "
            "`catalog: workspace` in databricks.yml."
        ) from e

# COMMAND ----------

# MAGIC %md ## 2 · Schemas and volumes

# COMMAND ----------

schema_comments = {
    C.SCHEMA_RAW: "Landing zone volumes (files)",
    C.SCHEMA_BRONZE: "Raw ingested data - append only, as received",
    C.SCHEMA_SILVER: "Cleaned, conformed, de-duplicated entities",
    C.SCHEMA_GOLD: "Business-ready facts, dimensions and KPIs",
    C.SCHEMA_SECURITY: "Row filter / column mask functions and entitlements",
    C.SCHEMA_OPS: "Operational control and monitoring tables",
}
for schema, comment in schema_comments.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema} COMMENT '{comment}'")
    print(f"schema {CATALOG}.{schema}")

for volume in (C.VOLUME_LANDING, C.VOLUME_KAGGLE):
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{C.SCHEMA_RAW}.{volume}")
    print(f"volume /Volumes/{CATALOG}/{C.SCHEMA_RAW}/{volume}")

# COMMAND ----------

# MAGIC %md ## 3 · Landing-zone folder layout

# COMMAND ----------

feeds = [C.FEED_ERP_ORDERS, C.FEED_ERP_CUSTOMERS, C.FEED_ERP_PRODUCTS, C.FEED_LOGISTICS,
         C.FEED_VMI, C.FEED_PRICING, C.FEED_TELEMETRY, C.FEED_REFERENCE]
for feed in feeds:
    dbutils.fs.mkdirs(P.landing(feed))
for sub in ("dataco", "supply_chain_analysis", "azure_pdm"):
    dbutils.fs.mkdirs(f"{P.kaggle_root}/{sub}")
display(dbutils.fs.ls(P.landing_root))

# COMMAND ----------

# MAGIC %md ## 4 · Operational control tables

# COMMAND ----------

log = run_sql_file(spark, os.path.join(SRC, "sql", "setup", "01_ops_control_tables.sql"), {"catalog": CATALOG})
display(spark.createDataFrame(log))
