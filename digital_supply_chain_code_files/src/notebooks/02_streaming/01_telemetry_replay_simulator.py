# Databricks notebook source
# MAGIC %md
# MAGIC # 02-01 · Manufacturing-cell telemetry replay (device simulator)
# MAGIC
# MAGIC Replays the historical **Azure Predictive Maintenance** telemetry (100 machines ->
# MAGIC 10 manufacturing cells) as JSON device messages into
# MAGIC `/Volumes/<catalog>/raw/landing/mfg_telemetry/`, timestamped *now*.
# MAGIC
# MAGIC * Run it **while the telemetry pipeline is running** (continuous mode, or trigger the
# MAGIC   pipeline after each batch) to watch delays appear in `gold.cell_delay_alerts`.
# MAGIC * In the real project this was an IoT gateway / Event Hubs (Kafka) feed; swapping the
# MAGIC   bronze reader to `spark.readStream.format("kafka")` is the only change needed
# MAGIC   (see docs/streaming.md).

# COMMAND ----------

dbutils.widgets.text("catalog", "dsc_dev", "Catalog")
dbutils.widgets.text("num_batches", "5", "Batches to send")
dbutils.widgets.text("hours_per_batch", "6", "Source hours per batch")
dbutils.widgets.text("seconds_per_source_hour", "60", "Event seconds per source hour")
dbutils.widgets.text("sleep_seconds", "20", "Pause between batches (s)")
dbutils.widgets.text("inject_delay_pct", "5", "% random slow cycles to inject")

CATALOG = dbutils.widgets.get("catalog").strip()
NUM_BATCHES = int(dbutils.widgets.get("num_batches"))
HOURS = int(dbutils.widgets.get("hours_per_batch"))
SEC_PER_HOUR = int(dbutils.widgets.get("seconds_per_source_hour"))
SLEEP = int(dbutils.widgets.get("sleep_seconds"))
INJECT = float(dbutils.widgets.get("inject_delay_pct"))

import os
import sys
import time
from datetime import datetime, timedelta, timezone

SRC = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from dsc.common import config as C
from dsc.simulation.telemetry_replay import build_replay_batch, prepare_sources

P = C.LakehousePaths(CATALOG)
STATE = P.ops("telemetry_replay_state")
REPLAY_ID = "azure_pdm"

# COMMAND ----------

read = lambda rel: spark.read.option("header", "true").csv(P.kaggle(rel))  # noqa: E731
src = prepare_sources(read(C.KAGGLE_PDM_TELEMETRY), read(C.KAGGLE_PDM_ERRORS), read(C.KAGGLE_PDM_FAILURES)).cache()
cells = spark.read.option("header", "true").csv(f"{P.landing(C.FEED_REFERENCE)}/cell_product_line_map.csv")
bounds = src.agg({"src_ts": "min"}).first()[0], src.agg({"src_ts": "max"}).first()[0]
print(f"source telemetry {bounds[0]} .. {bounds[1]}")

state = spark.sql(f"SELECT cursor_ts, batches_sent, events_sent FROM {STATE} WHERE replay_id = '{REPLAY_ID}'").first()
cursor = state["cursor_ts"] if state else bounds[0]
batches_sent = state["batches_sent"] if state else 0
events_sent = state["events_sent"] if state else 0

# COMMAND ----------

for i in range(NUM_BATCHES):
    if cursor > bounds[1]:
        print("Reached end of source telemetry - restarting from the beginning")
        cursor = bounds[0]
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    batch = build_replay_batch(src, cells, cursor, HOURS, now, SEC_PER_HOUR, INJECT, seed=batches_sent)
    path = f"{P.landing(C.FEED_TELEMETRY)}/batch_{now.strftime('%Y%m%d_%H%M%S')}"
    batch.coalesce(1).write.mode("overwrite").option("ignoreNullFields", "false").json(path)
    n = spark.read.json(path).count()
    cursor = cursor + timedelta(hours=HOURS)
    batches_sent += 1
    events_sent += n
    spark.sql(f"""
        MERGE INTO {STATE} t
        USING (SELECT '{REPLAY_ID}' AS replay_id, TIMESTAMP'{cursor}' AS cursor_ts) s
        ON t.replay_id = s.replay_id
        WHEN MATCHED THEN UPDATE SET cursor_ts = s.cursor_ts, batches_sent = {batches_sent},
                                     events_sent = {events_sent}, updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (replay_id, cursor_ts, batches_sent, events_sent, updated_at)
                              VALUES (s.replay_id, s.cursor_ts, {batches_sent}, {events_sent}, current_timestamp())
    """)
    print(f"[{now:%H:%M:%S}] batch {i + 1}/{NUM_BATCHES}: {n} events -> {path}")
    if i < NUM_BATCHES - 1:
        time.sleep(SLEEP)
