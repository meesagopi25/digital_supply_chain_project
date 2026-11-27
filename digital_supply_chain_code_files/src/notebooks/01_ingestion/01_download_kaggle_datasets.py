# Databricks notebook source
# MAGIC %md
# MAGIC # 01-01 · Get the public Kaggle datasets into the `kaggle` volume
# MAGIC
# MAGIC | Folder in volume | Kaggle dataset | Used for |
# MAGIC |---|---|---|
# MAGIC | `dataco/` | **DataCo Smart Supply Chain for Big Data Analysis** (`shashwatwork/dataco-smart-supply-chain-for-big-data-analysis`) -> `DataCoSupplyChainDataset.csv` | customer orders, products, customers, global logistics |
# MAGIC | `supply_chain_analysis/` | **Supply Chain Analysis** (`harshsingh2209/supply-chain-analysis`) -> `supply_chain_data.csv` | supplier VMI inventory + supplier pricing |
# MAGIC | `azure_pdm/` | **Microsoft Azure Predictive Maintenance** (`arnabbiswas1/microsoft-azure-predictive-maintenance`) -> `PdM_telemetry.csv`, `PdM_errors.csv`, `PdM_failures.csv`, `PdM_machines.csv` | manufacturing cell telemetry |
# MAGIC
# MAGIC ### Option A (recommended on Free Edition) - manual upload
# MAGIC 1. Download each dataset's ZIP from kaggle.com on your laptop and unzip it.
# MAGIC 2. Catalog Explorer -> `<catalog>` -> `raw` -> `kaggle` -> open the folder -> **Upload to this volume**.
# MAGIC 3. Run the **Validate** cell at the bottom of this notebook.
# MAGIC
# MAGIC ### Option B - Kaggle API from this notebook
# MAGIC Free Edition serverless compute may block outbound internet. If the cell below fails
# MAGIC with a connection error, use Option A. Credentials are read from a secret scope - **never
# MAGIC paste your key into the notebook**:
# MAGIC ```
# MAGIC databricks secrets create-scope dsc
# MAGIC databricks secrets put-secret dsc kaggle_username
# MAGIC databricks secrets put-secret dsc kaggle_key
# MAGIC ```
# MAGIC
# MAGIC ### Option C - no Kaggle at all
# MAGIC Run `00_generate_synthetic_sources` - it writes files with the same names and columns.

# COMMAND ----------

# MAGIC %pip install kaggle --quiet

# COMMAND ----------

dbutils.widgets.text("catalog", "dsc_dev", "Catalog")
dbutils.widgets.dropdown("use_kaggle_api", "false", ["true", "false"], "Download via Kaggle API")
CATALOG = dbutils.widgets.get("catalog").strip()
USE_API = dbutils.widgets.get("use_kaggle_api") == "true"

import os
import shutil
import sys
import tempfile
import zipfile

SRC = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if SRC not in sys.path:
    sys.path.insert(0, SRC)
from dsc.common import config as C

P = C.LakehousePaths(CATALOG)
DATASETS = {
    "dataco": "shashwatwork/dataco-smart-supply-chain-for-big-data-analysis",
    "supply_chain_analysis": "harshsingh2209/supply-chain-analysis",
    "azure_pdm": "arnabbiswas1/microsoft-azure-predictive-maintenance",
}
WANTED = {  # only copy the files the POC needs (keeps the volume small)
    "dataco": ["DataCoSupplyChainDataset.csv"],
    "supply_chain_analysis": ["supply_chain_data.csv"],
    "azure_pdm": ["PdM_telemetry.csv", "PdM_errors.csv", "PdM_failures.csv", "PdM_machines.csv"],
}

if USE_API:
    os.environ["KAGGLE_USERNAME"] = dbutils.secrets.get("dsc", "kaggle_username")
    os.environ["KAGGLE_KEY"] = dbutils.secrets.get("dsc", "kaggle_key")
    from kaggle.api.kaggle_api_extended import KaggleApi

    api = KaggleApi()
    api.authenticate()
    for folder, slug in DATASETS.items():
        tmp = tempfile.mkdtemp()
        print(f"Downloading {slug} ...")
        api.dataset_download_files(slug, path=tmp, unzip=False)
        for z in [f for f in os.listdir(tmp) if f.endswith(".zip")]:
            with zipfile.ZipFile(os.path.join(tmp, z)) as zf:
                zf.extractall(tmp)
        dst = f"{P.kaggle_root}/{folder}"
        os.makedirs(dst, exist_ok=True)
        for root, _, files in os.walk(tmp):
            for f in files:
                if f in WANTED[folder]:
                    shutil.copy(os.path.join(root, f), os.path.join(dst, f))
                    print(f"  -> {dst}/{f}")
else:
    print("use_kaggle_api=false -> upload the files manually (Option A), then run the next cell.")

# COMMAND ----------

# MAGIC %md ## Validate

# COMMAND ----------

required = [C.KAGGLE_DATACO_FILE, C.KAGGLE_SUPPLY_FILE, C.KAGGLE_PDM_TELEMETRY,
            C.KAGGLE_PDM_ERRORS, C.KAGGLE_PDM_FAILURES, C.KAGGLE_PDM_MACHINES]
rows = []
for rel in required:
    path = P.kaggle(rel)
    exists = os.path.exists(path)
    rows.append((rel, exists, round(os.path.getsize(path) / 1024 / 1024, 1) if exists else None))
display(spark.createDataFrame(rows, "file string, present boolean, size_mb double"))
missing = [r[0] for r in rows if not r[1]]
if missing:
    raise FileNotFoundError(f"Missing: {missing}. Upload them or run 00_generate_synthetic_sources.")
print("All source files present.")
