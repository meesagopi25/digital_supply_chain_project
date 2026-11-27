# Lakeflow Declarative Pipeline (Delta Live Tables) - GOLD layer
# ------------------------------------------------------------------
# Business-ready star schema + KPI aggregates (materialized views).
# Liquid clustering keys are chosen from the Health Check report filters
# (order_date, market, sku) - see docs/sql_tuning.md.
import sys

import dlt
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()
sys.path.append(spark.conf.get("dsc.src_path"))

from dsc.common import config as C  # noqa: E402
from dsc.transformations.inventory import daily_demand_by_sku, inventory_health, latest_snapshot  # noqa: E402
from dsc.transformations.kpis import daily_fulfillment_kpis, fact_order_fulfillment  # noqa: E402

P = C.LakehousePaths(spark.conf.get("dsc.catalog"))
GOLD_PROPS = {"quality": "gold"}


@dlt.table(name=P.gold("dim_customer"), comment="Current customer attributes (from SCD2 history).",
           table_properties=GOLD_PROPS)
def dim_customer():
    return (spark.read.table(P.silver("customers_scd2"))
            .filter("__END_AT IS NULL")
            .select("customer_id", "first_name", "last_name", "customer_segment",
                    "city", "state", "country", F.col("__START_AT").alias("valid_from")))


@dlt.table(name=P.gold("dim_product"), table_properties=GOLD_PROPS)
def dim_product():
    return spark.read.table(P.silver("products")).drop("_ingest_ts", "extract_ts")


@dlt.table(name=P.gold("dim_supplier"), comment="Supplier master derived from VMI feeds.",
           table_properties=GOLD_PROPS)
def dim_supplier():
    return (spark.read.table(P.silver("vmi_inventory"))
            .groupBy("supplier_name", "supplier_location")
            .agg(F.countDistinct("sku").alias("skus_supplied"),
                 F.max("snapshot_date").alias("last_snapshot_date"),
                 F.max(F.col("vmi_managed").cast("int")).cast("boolean").alias("is_vmi_supplier")))


@dlt.table(name=P.gold("fact_order_fulfillment"),
           comment="One row per order line with logistics performance. Grain: order_item_id.",
           table_properties=GOLD_PROPS,
           cluster_by=["order_date", "market"])
def fact_order_fulfillment_mv():
    return fact_order_fulfillment(
        spark.read.table(P.silver("orders")),
        spark.read.table(P.silver("shipments")),
        spark.read.table(P.silver("products")),
    )


@dlt.table(name=P.gold("daily_fulfillment_kpis"),
           comment="Daily OTIF / late-shipment KPIs by market and shipping mode.",
           table_properties=GOLD_PROPS, cluster_by=["order_date"])
def daily_fulfillment_kpis_mv():
    return daily_fulfillment_kpis(spark.read.table(P.gold("fact_order_fulfillment")))


@dlt.table(name=P.gold("vmi_inventory_health"),
           comment="Latest VMI position per SKU/supplier with days-of-supply and stock-out risk.",
           table_properties=GOLD_PROPS, cluster_by=["risk_tier"])
def vmi_inventory_health():
    inv = latest_snapshot(spark.read.table(P.silver("vmi_inventory")))
    demand = daily_demand_by_sku(spark.read.table(P.gold("fact_order_fulfillment")))
    return inventory_health(inv, demand).drop("_ingest_ts", "extract_ts")
