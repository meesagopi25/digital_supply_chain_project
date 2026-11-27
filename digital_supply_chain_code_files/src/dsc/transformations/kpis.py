"""Gold-layer business logic: order fulfilment fact + KPI aggregates."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from dsc.simulation.mappings import sku_for_product_col


def fact_order_fulfillment(orders: DataFrame, shipments: DataFrame, products: DataFrame) -> DataFrame:
    s = shipments.select(
        "order_id", "ship_ts", "shipping_mode", "actual_ship_days", "scheduled_ship_days",
        "ship_delay_days", "is_late", "delivery_status",
    )
    p = products.select("product_id", "product_name", "category_name", "department_name")
    return (
        orders.join(s, "order_id", "left")
        .join(p, "product_id", "left")
        .withColumn("sku", sku_for_product_col("product_id"))
        .withColumn("is_cancelled", F.col("order_status").isin("CANCELED", "SUSPECTED_FRAUD"))
        .withColumn(
            "is_on_time_in_full",
            (~F.coalesce(F.col("is_late"), F.lit(True))) & (~F.col("is_cancelled")),
        )
        .select(
            "order_item_id", "order_id", "order_date", "order_ts", "customer_id", "product_id",
            "sku", "product_name", "category_name", "department_name", "market", "order_region",
            "order_country", "order_city", "payment_type", "order_status", "shipping_mode",
            "ship_ts", "actual_ship_days", "scheduled_ship_days", "ship_delay_days", "is_late",
            "delivery_status", "is_cancelled", "is_on_time_in_full", "quantity", "unit_price",
            "discount_amount", "sales_amount", "profit_amount",
        )
    )


def daily_fulfillment_kpis(fact: DataFrame) -> DataFrame:
    active = fact.filter(~F.col("is_cancelled"))
    return (
        active.groupBy("order_date", "market", "shipping_mode")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("quantity").alias("units"),
            F.sum("sales_amount").alias("revenue"),
            F.sum("profit_amount").alias("profit"),
            F.avg(F.col("is_on_time_in_full").cast("int")).alias("otif_rate"),
            F.avg(F.col("is_late").cast("int")).alias("late_rate"),
            F.avg("ship_delay_days").alias("avg_delay_days"),
        )
        .withColumn("otif_pct", F.round(F.col("otif_rate") * 100, 2))
        .withColumn("late_pct", F.round(F.col("late_rate") * 100, 2))
        .withColumn("avg_delay_days", F.round("avg_delay_days", 2))
        .drop("otif_rate", "late_rate")
    )
