"""Silver transformations for global logistics (shipment) records."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from dsc.common.utils import parse_ts, try_cast
from dsc.transformations.orders import ERP_TS_FORMAT, EXTRACT_TS_FORMAT


def silver_shipments(df: DataFrame) -> DataFrame:
    actual = try_cast("days_for_shipping_real", "INT")
    scheduled = try_cast("days_for_shipment_scheduled", "INT")
    return df.select(
        try_cast("order_id", "BIGINT").alias("order_id"),
        parse_ts("shipping_date_dateorders", ERP_TS_FORMAT).alias("ship_ts"),
        F.trim(F.col("shipping_mode")).alias("shipping_mode"),
        actual.alias("actual_ship_days"),
        scheduled.alias("scheduled_ship_days"),
        (actual - scheduled).alias("ship_delay_days"),
        (actual > scheduled).alias("is_late"),
        F.trim(F.col("delivery_status")).alias("delivery_status"),
        try_cast("late_delivery_risk", "INT").alias("late_delivery_risk"),
        F.trim(F.col("order_region")).alias("destination_region"),
        F.trim(F.col("order_country")).alias("destination_country"),
        try_cast("latitude", "DOUBLE").alias("origin_latitude"),
        try_cast("longitude", "DOUBLE").alias("origin_longitude"),
        parse_ts("extract_ts", EXTRACT_TS_FORMAT).alias("extract_ts"),
        F.col("_ingest_ts"),
    )
