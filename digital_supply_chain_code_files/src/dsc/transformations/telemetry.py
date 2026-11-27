"""Manufacturing-cell telemetry: parsing + hardware-delay classification."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from dsc.common.utils import try_cast

SLOW_CYCLE_FACTOR = 1.25      # >25% slower than target cycle time = delay
SEVERE_CYCLE_FACTOR = 1.50    # >50% slower = HIGH severity


def silver_telemetry(df: DataFrame) -> DataFrame:
    """Type the raw device payload (all strings in bronze)."""
    return df.select(
        F.col("event_id").cast("string").alias("event_id"),
        try_cast("machine_id", "INT").alias("machine_id"),
        F.upper(F.col("cell_id")).alias("cell_id"),
        try_cast("event_ts", "TIMESTAMP").alias("event_ts"),
        try_cast("volt", "DOUBLE").alias("volt"),
        try_cast("rotate", "DOUBLE").alias("rotate"),
        try_cast("pressure", "DOUBLE").alias("pressure"),
        try_cast("vibration", "DOUBLE").alias("vibration"),
        try_cast("cycle_time_sec", "DOUBLE").alias("cycle_time_sec"),
        try_cast("units_produced", "INT").alias("units_produced"),
        F.upper(F.coalesce(F.col("machine_status"), F.lit("RUNNING"))).alias("machine_status"),
        F.nullif(F.trim(F.col("error_code")), F.lit("")).alias("error_code"),
        F.col("_ingest_ts"),
    )


def enrich_with_cell_reference(telemetry: DataFrame, cell_ref: DataFrame) -> DataFrame:
    """Stream-static join: adds plant, product line and target cycle time per cell."""
    ref = cell_ref.select(
        F.upper(F.col("cell_id")).alias("cell_id"),
        F.upper(F.col("plant_id")).alias("plant_id"),
        F.col("plant_region"),
        F.lower(F.col("product_line")).alias("product_line"),
        F.col("target_cycle_time_sec").cast("double").alias("target_cycle_time_sec"),
    )
    return telemetry.join(F.broadcast(ref), "cell_id", "left")


def classify_delay(df: DataFrame) -> DataFrame:
    """Adds is_delay / delay_reason / severity / delay_seconds."""
    ratio = F.col("cycle_time_sec") / F.col("target_cycle_time_sec")
    reason = (
        F.when(F.col("machine_status") == "DOWN", F.lit("MACHINE_DOWN"))
        .when(F.col("error_code").isNotNull(), F.concat(F.lit("ERROR_"), F.col("error_code")))
        .when(ratio > SLOW_CYCLE_FACTOR, F.lit("SLOW_CYCLE"))
        .when(F.col("machine_status") == "DEGRADED", F.lit("DEGRADED"))
    )
    severity = (
        F.when(F.col("machine_status") == "DOWN", F.lit("CRITICAL"))
        .when(F.col("error_code").isNotNull() | (ratio > SEVERE_CYCLE_FACTOR), F.lit("HIGH"))
        .when(reason.isNotNull(), F.lit("MEDIUM"))
    )
    return (
        df.withColumn("cycle_ratio", F.round(ratio, 3))
        .withColumn("delay_seconds", F.greatest(F.col("cycle_time_sec") - F.col("target_cycle_time_sec"), F.lit(0.0)))
        .withColumn("delay_reason", reason)
        .withColumn("severity", severity)
        .withColumn("is_delay", reason.isNotNull())
    )


def cell_window_health(df: DataFrame, window: str = "5 minutes") -> DataFrame:
    """Windowed health per cell (works for both batch and streaming inputs)."""
    return (
        df.groupBy(F.window("event_ts", window).alias("w"), "plant_id", "cell_id", "product_line")
        .agg(
            F.count("*").alias("readings"),
            F.sum(F.col("is_delay").cast("int")).alias("delay_events"),
            F.sum("units_produced").alias("units_produced"),
            F.avg("cycle_ratio").alias("avg_cycle_ratio"),
            F.max("vibration").alias("max_vibration"),
            F.sum(F.when(F.col("machine_status") == "DOWN", 1).otherwise(0)).alias("down_events"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "plant_id", "cell_id", "product_line", "readings", "delay_events",
            "down_events", "units_produced",
            F.round("avg_cycle_ratio", 3).alias("avg_cycle_ratio"),
            F.round("max_vibration", 2).alias("max_vibration"),
            F.round(F.col("delay_events") / F.col("readings") * 100, 1).alias("delay_pct"),
        )
    )
