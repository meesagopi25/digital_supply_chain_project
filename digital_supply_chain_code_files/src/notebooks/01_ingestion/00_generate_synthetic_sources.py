# Databricks notebook source
# MAGIC %md
# MAGIC # 01-00 · (Fallback) Generate synthetic source files
# MAGIC Use this **only** if you cannot get the Kaggle files. It writes files with the same
# MAGIC names and headers into `/Volumes/<catalog>/raw/kaggle/...`, so every other notebook
# MAGIC and pipeline runs unchanged. Volumes are deliberately small (POC).

# COMMAND ----------

dbutils.widgets.text("catalog", "dsc_dev", "Catalog")
dbutils.widgets.text("n_orders", "8000", "Number of orders")
dbutils.widgets.dropdown("overwrite", "false", ["true", "false"], "Overwrite existing files")
CATALOG = dbutils.widgets.get("catalog").strip()
N_ORDERS = int(dbutils.widgets.get("n_orders"))
OVERWRITE = dbutils.widgets.get("overwrite") == "true"

import os
import sys

SRC = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from dsc.common import config as C
from dsc.simulation.synthetic import generate_dataco, generate_pdm, generate_supply_chain

P = C.LakehousePaths(CATALOG)


def write(df, rel_path, encoding="utf-8"):
    path = P.kaggle(rel_path)
    if os.path.exists(path) and not OVERWRITE:
        print(f"skip (exists) {path}")
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    df.to_csv(path, index=False, encoding=encoding)
    print(f"wrote {len(df):>8,} rows -> {path}")

# COMMAND ----------

write(generate_dataco(n_orders=N_ORDERS), C.KAGGLE_DATACO_FILE, encoding="latin-1")
write(generate_supply_chain(), C.KAGGLE_SUPPLY_FILE)
for name, df in generate_pdm().items():
    write(df, f"azure_pdm/{name}")
