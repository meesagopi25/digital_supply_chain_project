"""Turns historical Azure PdM hourly telemetry into a near-real-time device stream.

* Each replayed batch covers `hours_per_batch` source hours.
* Source time is compressed: 1 source hour -> `seconds_per_source_hour` seconds of
  event time, ending "now", so the stream looks live to the pipeline.
* Errors / failures from PdM_errors / PdM_failures become error codes / DOWN status;
  `inject_delay_pct` adds random slow cycles so demos always show alerts.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from dsc.simulation.mappings import cell_for_machine_col


def prepare_sources(telemetry: DataFrame, errors: DataFrame, failures: DataFrame) -> DataFrame:
    t = telemetry.select(
        F.to_timestamp("datetime").alias("src_ts"),
        F.col("machineID").cast("int").alias("machine_id"),
        F.col("volt").cast("double").alias("volt"),
        F.col("rotate").cast("double").alias("rotate"),
        F.col("pressure").cast("double").alias("pressure"),
        F.col("vibration").cast("double").alias("vibration"),
    )
    e = (errors.select(F.to_timestamp("datetime").alias("src_ts"), F.col("machineID").cast("int").alias("machine_id"),
                       F.col("errorID").alias("error_code"))
         .groupBy("src_ts", "machine_id").agg(F.first("error_code").alias("error_code")))
    f = (failures.select(F.to_timestamp("datetime").alias("src_ts"), F.col("machineID").cast("int").alias("machine_id"),
                         F.lit(True).alias("is_failure"))
         .dropDuplicates(["src_ts", "machine_id"]))
    return t.join(e, ["src_ts", "machine_id"], "left").join(f, ["src_ts", "machine_id"], "left")


def build_replay_batch(src: DataFrame, cells: DataFrame, start_ts, hours: int, now_ts,
                       seconds_per_source_hour: int = 60, inject_delay_pct: float = 5.0,
                       seed: int = 13) -> DataFrame:
    """Return device payloads for source window [start_ts, start_ts + hours)."""
    end_ts = F.lit(start_ts) + F.expr(f"INTERVAL {hours} HOURS")
    window = src.filter((F.col("src_ts") >= F.lit(start_ts)) & (F.col("src_ts") < end_ts))
    ref = cells.select(F.upper("cell_id").alias("cell_id"),
                       F.col("target_cycle_time_sec").cast("double").alias("_target"))
    hours_before_end = (end_ts.cast("long") - F.col("src_ts").cast("long")) / 3600.0
    jitter = (F.rand(seed) * seconds_per_source_hour).cast("int")
    event_ts = (F.lit(now_ts).cast("long") - (hours_before_end * seconds_per_source_hour).cast("long") + jitter)
    injected = F.rand(seed + 1) < F.lit(inject_delay_pct / 100.0)
    vib_factor = F.greatest(F.lit(0.9), F.lit(1.0) + (F.col("vibration") - F.lit(40.0)) / F.lit(100.0))
    status = (F.when(F.col("is_failure"), F.lit("DOWN"))
              .when(F.col("error_code").isNotNull() | injected, F.lit("DEGRADED"))
              .otherwise(F.lit("RUNNING")))
    cycle = (F.when(status == "DOWN", F.col("_target") * 4)
             .when(F.col("error_code").isNotNull(), F.col("_target") * 1.6 * vib_factor)
             .when(injected, F.col("_target") * 1.4 * vib_factor)
             .otherwise(F.col("_target") * vib_factor))
    return (
        window.withColumn("cell_id", cell_for_machine_col("machine_id"))
        .join(F.broadcast(ref), "cell_id", "left")
        .withColumn("machine_status", status)
        .withColumn("cycle_time_sec", F.round(cycle, 1))
        .withColumn("units_produced",
                    F.when(F.col("machine_status") == "DOWN", F.lit(0))
                    .otherwise(F.floor(F.lit(600.0) / F.col("cycle_time_sec"))).cast("int"))
        .withColumn("event_ts", F.date_format(F.from_unixtime(event_ts), "yyyy-MM-dd'T'HH:mm:ss"))
        .withColumn("event_id", F.sha2(F.concat_ws("|", F.col("machine_id"), F.col("src_ts").cast("string")), 256))
        .select("event_id", "machine_id", "cell_id", "event_ts",
                F.round("volt", 2).alias("volt"), F.round("rotate", 2).alias("rotate"),
                F.round("pressure", 2).alias("pressure"), F.round("vibration", 2).alias("vibration"),
                "cycle_time_sec", "units_produced", "machine_status", "error_code",
                F.col("src_ts").cast("string").alias("source_ts"))
    )
