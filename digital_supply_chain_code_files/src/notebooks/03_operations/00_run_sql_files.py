# Databricks notebook source
# MAGIC %md
# MAGIC # 03-00 · Run version-controlled SQL scripts
# MAGIC Executes every `.sql` file in a folder under `src/sql/` (alphabetical order), replacing
# MAGIC `{{catalog}}`. Used by the jobs for security setup and health-check views.

# COMMAND ----------

dbutils.widgets.text("catalog", "dsc_dev", "Catalog")
dbutils.widgets.text("sql_folder", "security", "Folder under src/sql")
dbutils.widgets.text("files", "", "Optional comma-separated file names (default: all)")
dbutils.widgets.dropdown("continue_on_error", "false", ["true", "false"], "Continue on error")

CATALOG = dbutils.widgets.get("catalog").strip()
FOLDER = dbutils.widgets.get("sql_folder").strip()
FILES = [f.strip() for f in dbutils.widgets.get("files").split(",") if f.strip()]
CONTINUE = dbutils.widgets.get("continue_on_error") == "true"

import os
import sys

SRC = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if SRC not in sys.path:
    sys.path.insert(0, SRC)
from dsc.common.sql_runner import run_sql_file

folder = os.path.join(SRC, "sql", FOLDER)
files = FILES or sorted(f for f in os.listdir(folder) if f.endswith(".sql"))

log = []
for f in files:
    print(f"== {FOLDER}/{f}")
    log += run_sql_file(spark, os.path.join(folder, f), {"catalog": CATALOG}, continue_on_error=CONTINUE)
display(spark.createDataFrame(log))
failed = [r for r in log if r["status"] != "OK"]
if failed:
    print(f"{len(failed)} statement(s) failed (continue_on_error={CONTINUE})")
