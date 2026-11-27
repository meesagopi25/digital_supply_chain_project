# Databricks notebook source
# MAGIC %md
# MAGIC # 00-02 · Seed reference data
# MAGIC Copies the small, version-controlled reference CSVs in `data/reference/` from the
# MAGIC Git folder / bundle into the landing volume so pipelines and SQL can read them.

# COMMAND ----------

dbutils.widgets.text("catalog", "dsc_dev", "Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()

import os
import shutil
import sys

SRC = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
REPO_ROOT = os.path.dirname(SRC)
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from dsc.common import config as C

P = C.LakehousePaths(CATALOG)
ref_src = os.path.join(REPO_ROOT, "data", "reference")
ref_dst = P.landing(C.FEED_REFERENCE)
os.makedirs(ref_dst, exist_ok=True)

for name in sorted(os.listdir(ref_src)):
    if name.endswith(".csv"):
        shutil.copy(os.path.join(ref_src, name), os.path.join(ref_dst, name))
        print(f"copied {name} -> {ref_dst}")

# COMMAND ----------

display(spark.read.option("header", True).csv(f"{ref_dst}/cell_product_line_map.csv"))
