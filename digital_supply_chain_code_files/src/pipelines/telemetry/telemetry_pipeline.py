# Lakeflow Declarative Pipeline (Delta Live Tables) - MANUFACTURING TELEMETRY (streaming)
# --------------------------------------------------------------------------------------
# Device payloads land as JSON in /Volumes/<catalog>/raw/landing/mfg_telemetry
# (written by src/notebooks/02_streaming/01_telemetry_replay_simulator.py).
#
#   bronze.mfg_telemetry_raw   streaming  Auto Loader, as received
#   silver.mfg_telemetry       streaming  typed, de-duplicated, enriched, delay-classified
#   gold.cell_delay_alerts     streaming  every hardware delay, visible seconds after arrival
#   gold.cell_health_5min      streaming  5-minute tumbling-window health per cell
#   gold.cell_status_current   MV         RED / AMBER / GREEN per cell for demand planning
#
# Run mode: triggered (default, cheap) or continuous (set `continuous: true` in
# resources/pipelines.yml during a live demo - remember to stop it afterwards).
import sys

import dlt
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()
sys.path.append(spark.conf.get("dsc.src_path"))

from dsc.common import config as C  # noqa: E402
from dsc.common import quality as Q  # noqa: E402
from dsc.common.utils import add_audit_columns, normalize_columns  # noqa: E402
from dsc.transformations.telemetry import (  # noqa: E402
    cell_window_health,
    classify_delay,
    enrich_with_cell_reference,
    silver_telemetry,
)

P = C.LakehousePaths(spark.conf.get("dsc.catalog"))
WATERMARK = spark.conf.get("dsc.telemetry_watermark", "10 minutes")
STATUS_LOOKBACK_MIN = int(spark.conf.get("dsc.status_lookback_minutes", "30"))


@dlt.table(name=P.silver("ref_cell_product_line"),
           comment="Reference: manufacturing cell -> plant / product line / target cycle time.")
def ref_cell_product_line():
    return (spark.read.option("header", "true").option("inferSchema", "true")
            .csv(f"{P.landing(C.FEED_REFERENCE)}/cell_product_line_map.csv"))


@dlt.table(name=P.bronze("mfg_telemetry_raw"), comment="Raw manufacturing cell telemetry (JSON).",
           table_properties={"quality": "bronze"})
def mfg_telemetry_raw():
    df = (spark.readStream.format("cloudFiles")
          .option("cloudFiles.format", "json")
          .option("cloudFiles.inferColumnTypes", "false")
          .option("cloudFiles.schemaEvolutionMode", "rescue")
          .option("cloudFiles.maxFilesPerTrigger", "20")
          # guarantee optional fields exist even if the first files never contained them
          .option("cloudFiles.schemaHints", "error_code STRING, machine_status STRING")
          .load(P.landing(C.FEED_TELEMETRY)))
    return normalize_columns(add_audit_columns(df))


@dlt.table(name=P.silver("mfg_telemetry"), comment="Typed, de-duplicated, enriched telemetry.",
           table_properties={"quality": "silver"}, cluster_by=["cell_id", "event_ts"])
@dlt.expect_all_or_drop(Q.TELEMETRY_RULES)
@dlt.expect_all(Q.TELEMETRY_WARN_RULES)
def mfg_telemetry():
    typed = silver_telemetry(spark.readStream.table(P.bronze("mfg_telemetry_raw")))
    deduped = typed.withWatermark("event_ts", WATERMARK).dropDuplicatesWithinWatermark(["event_id"])
    enriched = enrich_with_cell_reference(deduped, spark.read.table(P.silver("ref_cell_product_line")))
    return classify_delay(enriched)


@dlt.table(name=P.gold("cell_delay_alerts"),
           comment="Hardware delay events per manufacturing cell - consumed by demand planning.",
           table_properties={"quality": "gold"})
def cell_delay_alerts():
    return (spark.readStream.table(P.silver("mfg_telemetry"))
            .filter("is_delay")
            .withColumn("alert_ts", F.current_timestamp())
            .withColumn("detection_latency_sec",
                        F.col("alert_ts").cast("long") - F.col("_ingest_ts").cast("long"))
            .select("event_id", "event_ts", "alert_ts", "detection_latency_sec", "plant_id",
                    "plant_region", "cell_id", "machine_id", "product_line", "machine_status",
                    "error_code", "delay_reason", "severity", "cycle_time_sec",
                    "target_cycle_time_sec", "cycle_ratio", "delay_seconds"))


@dlt.table(name=P.gold("cell_health_5min"), comment="5-minute tumbling-window health per cell.",
           table_properties={"quality": "gold"})
def cell_health_5min():
    s = spark.readStream.table(P.silver("mfg_telemetry")).withWatermark("event_ts", WATERMARK)
    return cell_window_health(s, "5 minutes")


@dlt.table(name=P.gold("cell_status_current"),
           comment="Current RAG status per cell over the latest N minutes of telemetry.")
def cell_status_current():
    t = spark.read.table(P.silver("mfg_telemetry"))
    latest = t.agg(F.max("event_ts").alias("max_ts"))
    recent = (t.crossJoin(latest)
              .filter(F.col("event_ts") >= F.col("max_ts") - F.expr(f"INTERVAL {STATUS_LOOKBACK_MIN} MINUTES")))
    agg = (recent.groupBy("plant_id", "plant_region", "cell_id", "product_line")
           .agg(F.max("event_ts").alias("last_event_ts"),
                F.count("*").alias("readings"),
                F.sum(F.col("is_delay").cast("int")).alias("delay_events"),
                F.sum(F.when(F.col("severity") == "CRITICAL", 1).otherwise(0)).alias("critical_events"),
                F.sum("units_produced").alias("units_produced"),
                F.round(F.avg("cycle_ratio"), 3).alias("avg_cycle_ratio"),
                F.sum("delay_seconds").alias("lost_seconds")))
    return (agg.withColumn("delay_pct", F.round(F.col("delay_events") / F.col("readings") * 100, 1))
            .withColumn("cell_status",
                        F.when((F.col("critical_events") > 0) | (F.col("delay_pct") >= 25), "RED")
                        .when(F.col("delay_pct") >= 10, "AMBER").otherwise("GREEN"))
            .withColumn("refreshed_at", F.current_timestamp()))
