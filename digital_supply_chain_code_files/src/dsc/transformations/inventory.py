"""Supplier VMI (Vendor Managed Inventory) + supplier pricing transformations."""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from dsc.common.utils import parse_ts, try_cast
from dsc.transformations.orders import EXTRACT_TS_FORMAT, MONEY

DEMAND_LOOKBACK_DAYS = 30


def silver_vmi_inventory(df: DataFrame) -> DataFrame:
    return df.select(
        F.upper(F.trim(F.col("sku"))).alias("sku"),
        F.trim(F.col("supplier_name")).alias("supplier_name"),
        F.trim(F.col("supplier_location")).alias("supplier_location"),
        F.lower(F.trim(F.col("product_type"))).alias("product_type"),
        F.to_date(F.col("snapshot_date")).alias("snapshot_date"),
        try_cast("stock_on_hand", "INT").alias("stock_on_hand"),
        try_cast("in_transit_qty", "INT").alias("in_transit_qty"),
        try_cast("reorder_point", "INT").alias("reorder_point"),
        try_cast("safety_stock", "INT").alias("safety_stock"),
        try_cast("lead_time_days", "INT").alias("lead_time_days"),
        try_cast("vmi_managed", "BOOLEAN").alias("vmi_managed"),
        parse_ts("extract_ts", EXTRACT_TS_FORMAT).alias("extract_ts"),
        F.col("_ingest_ts"),
    )


def silver_supplier_pricing(df: DataFrame) -> DataFrame:
    return df.select(
        F.upper(F.trim(F.col("sku"))).alias("sku"),
        F.trim(F.col("supplier_name")).alias("supplier_name"),
        F.trim(F.col("supplier_location")).alias("supplier_location"),
        F.trim(F.col("contract_tier")).alias("contract_tier"),
        F.upper(F.trim(F.col("currency"))).alias("currency"),
        try_cast("unit_price", MONEY).alias("unit_price"),
        try_cast("manufacturing_cost", MONEY).alias("manufacturing_cost"),
        try_cast("shipping_cost", MONEY).alias("shipping_cost"),
        F.to_date(F.col("effective_date")).alias("effective_date"),
        parse_ts("extract_ts", EXTRACT_TS_FORMAT).alias("extract_ts"),
        F.col("_ingest_ts"),
    )


def latest_snapshot(inv: DataFrame) -> DataFrame:
    """Most recent VMI snapshot per (sku, supplier)."""
    w = Window.partitionBy("sku", "supplier_name").orderBy(F.col("snapshot_date").desc())
    return inv.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def daily_demand_by_sku(fact_orders: DataFrame, lookback_days: int = DEMAND_LOOKBACK_DAYS) -> DataFrame:
    """Average daily units ordered per SKU over the last N days of order history.

    The Kaggle order history is historical (2015-2018), so 'today' is the
    latest order_date in the data instead of current_date().
    """
    as_of = fact_orders.agg(F.max("order_date").alias("as_of_date"))
    recent = (
        fact_orders.crossJoin(as_of)
        .filter(F.col("order_date") > F.date_sub(F.col("as_of_date"), lookback_days))
    )
    return recent.groupBy("sku").agg(
        (F.sum("quantity") / F.lit(lookback_days)).cast("DECIMAL(18,2)").alias("avg_daily_demand"),
        F.max("as_of_date").alias("demand_as_of_date"),
    )


def inventory_health(latest_inv: DataFrame, demand: DataFrame) -> DataFrame:
    """Days-of-supply and stock-out risk tier per SKU/supplier."""
    joined = latest_inv.join(demand, "sku", "left")
    available = F.col("stock_on_hand") + F.coalesce(F.col("in_transit_qty"), F.lit(0))
    dos = F.when(F.coalesce(F.col("avg_daily_demand"), F.lit(0)) > 0,
                 (available / F.col("avg_daily_demand")).cast("DECIMAL(18,1)"))
    return (
        joined.withColumn("available_qty", available)
        .withColumn("days_of_supply", dos)
        .withColumn(
            "risk_tier",
            F.when(F.col("stock_on_hand") <= F.col("safety_stock"), F.lit("CRITICAL"))
            .when(F.col("days_of_supply").isNotNull() & (F.col("days_of_supply") < F.col("lead_time_days")), F.lit("CRITICAL"))
            .when(F.col("stock_on_hand") <= F.col("reorder_point"), F.lit("AT_RISK"))
            .otherwise(F.lit("HEALTHY")),
        )
        .withColumn("replenish_now", F.col("risk_tier") != "HEALTHY")
    )
