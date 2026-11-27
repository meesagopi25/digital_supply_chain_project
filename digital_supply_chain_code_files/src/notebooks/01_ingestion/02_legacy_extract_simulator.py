# Databricks notebook source
# MAGIC %md
# MAGIC # 01-02 · Simulate on-prem legacy extracts -> cloud landing zone
# MAGIC
# MAGIC In the real project, legacy ERP / CRM / 3PL systems pushed nightly extracts to Azure
# MAGIC (ADLS) which Databricks then ingested. Here we emulate that hand-off:
# MAGIC the Kaggle files are cut into **business-month batches** and written into the landing
# MAGIC volume exactly as a legacy system would deliver them (legacy column names, CSV/JSON,
# MAGIC one folder per batch). Each run advances a **watermark** in `ops.extract_watermark`,
# MAGIC so repeated runs behave like a nightly incremental feed.
# MAGIC
# MAGIC ```
# MAGIC landing/
# MAGIC   erp_orders/batch_2017_01/part-*.csv
# MAGIC   erp_customers_cdc/batch_2017_01/...
# MAGIC   erp_products/batch_2017_01/...
# MAGIC   logistics_shipments/batch_2017_01/...
# MAGIC   vmi_inventory/batch_2017_01/part-*.json
# MAGIC   supplier_pricing/batch_2017_01/...
# MAGIC ```

# COMMAND ----------

dbutils.widgets.text("catalog", "dsc_dev", "Catalog")
dbutils.widgets.text("months_per_run", "3", "Months to extract this run")
dbutils.widgets.text("bad_record_pct", "0.2", "% of order lines to corrupt (DQ demo)")
dbutils.widgets.dropdown("reset_watermark", "false", ["true", "false"], "Restart from first month")

CATALOG = dbutils.widgets.get("catalog").strip()
MONTHS_PER_RUN = int(dbutils.widgets.get("months_per_run"))
BAD_PCT = float(dbutils.widgets.get("bad_record_pct"))
RESET = dbutils.widgets.get("reset_watermark") == "true"

import os
import sys
from datetime import datetime, timezone

SRC = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from pyspark.sql import functions as F

from dsc.common import config as C
from dsc.simulation import legacy_extract as LX

P = C.LakehousePaths(CATALOG)
WM_TABLE = P.ops("extract_watermark")
SOURCE = "erp_monthly"

# COMMAND ----------

dataco = LX.read_dataco(spark, P.kaggle(C.KAGGLE_DATACO_FILE)).cache()
supply = spark.read.option("header", "true").csv(P.kaggle(C.KAGGLE_SUPPLY_FILE)).cache()
months = LX.batch_months(dataco)
print(f"DataCo rows={dataco.count():,}  months available={len(months)} ({months[0]} .. {months[-1]})")

if RESET:
    spark.sql(f"DELETE FROM {WM_TABLE} WHERE source_system = '{SOURCE}'")

wm = spark.sql(f"SELECT max(last_batch_month) AS m FROM {WM_TABLE} WHERE source_system = '{SOURCE}'").first()["m"]
todo = [m for m in months if wm is None or m > wm][:MONTHS_PER_RUN]
print(f"watermark={wm}  -> extracting {todo}")

# COMMAND ----------


def write(df, feed, month, fmt="csv"):
    path = f"{P.landing(feed)}/batch_{month.strftime('%Y_%m')}"
    w = df.coalesce(1).write.mode("overwrite")
    (w.option("header", "true").csv(path) if fmt == "csv" else w.option("ignoreNullFields", "false").json(path))
    return path


summary = []
for month in todo:
    extract_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    first_batch = (wm is None) and (month == months[0])
    month_df = dataco.filter(F.col("_batch_month") == F.lit(month))
    until_df = dataco.filter(F.col("_batch_month") <= F.lit(month))

    feeds = {
        C.FEED_ERP_ORDERS: (LX.order_extract(month_df, extract_ts, BAD_PCT, seed=month.month), "csv"),
        C.FEED_LOGISTICS: (LX.shipment_extract(month_df, extract_ts), "csv"),
        C.FEED_ERP_PRODUCTS: (LX.product_extract(until_df, extract_ts), "csv"),
        C.FEED_ERP_CUSTOMERS: (LX.customer_cdc_extract(dataco, month, extract_ts, seed=month.month), "csv"),
        C.FEED_VMI: (LX.vmi_snapshots(spark, supply, month, extract_ts, seed=month.month), "json"),
        C.FEED_PRICING: (LX.pricing_extract(supply, month, extract_ts, first_batch, seed=month.month), "csv"),
    }
    for feed, (df, fmt) in feeds.items():
        df = df.cache()
        n = df.count()
        write(df, feed, month, fmt)
        summary.append((str(month), feed, n))
        df.unpersist()

    spark.sql(f"""
        MERGE INTO {WM_TABLE} t
        USING (SELECT '{SOURCE}' AS source_system, DATE'{month}' AS last_batch_month) s
        ON t.source_system = s.source_system
        WHEN MATCHED THEN UPDATE SET last_batch_month = s.last_batch_month,
                                     batches_written = t.batches_written + 1,
                                     updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (source_system, last_batch_month, batches_written, updated_at)
                              VALUES (s.source_system, s.last_batch_month, 1, current_timestamp())
    """)
    print(f"batch {month} written")

if summary:
    display(spark.createDataFrame(summary, "batch_month string, feed string, records long"))
else:
    print("Nothing left to extract - all months delivered. Use reset_watermark=true to start over.")
