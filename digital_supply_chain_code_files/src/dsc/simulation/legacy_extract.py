"""Simulates nightly/monthly extracts from on-prem legacy systems.

The Kaggle files are a one-off dump. To behave like a real on-prem -> cloud ELT,
we cut them into business-month batches and write each batch as the legacy
system would deliver it (CSV with legacy headers, JSON for the supplier portal).

    ERP (orders, products) ......... CSV  landing/erp_orders, landing/erp_products
    CRM (customer CDC) ............. CSV  landing/erp_customers_cdc  (UPSERT / DELETE)
    3PL logistics .................. CSV  landing/logistics_shipments
    Supplier VMI portal ............ JSON landing/vmi_inventory      (daily snapshots)
    Supplier contract pricing ...... CSV  landing/supplier_pricing   (price changes -> SCD2)
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dsc.simulation.mappings import product_line_col

DATACO_TS_FORMAT = "M/d/yyyy H:mm"

ORDER_COLUMNS = [
    "Order Item Id", "Order Id", "Order Customer Id", "Order Item Cardprod Id", "order date (DateOrders)",
    "Order Item Quantity", "Order Item Product Price", "Order Item Discount", "Order Item Discount Rate",
    "Sales", "Order Item Total", "Order Profit Per Order", "Type", "Order Status", "Market",
    "Order Region", "Order Country", "Order State", "Order City",
]
SHIPMENT_COLUMNS = [
    "Order Id", "shipping date (DateOrders)", "Shipping Mode", "Days for shipping (real)",
    "Days for shipment (scheduled)", "Delivery Status", "Late_delivery_risk", "Order Region",
    "Order Country", "Latitude", "Longitude",
]
CUSTOMER_COLUMNS = [  # Customer Email / Password deliberately NOT extracted (PII minimisation)
    "Customer Id", "Customer Fname", "Customer Lname", "Customer Segment", "Customer Street",
    "Customer City", "Customer State", "Customer Country", "Customer Zipcode",
]
PRODUCT_COLUMNS = [
    "Product Card Id", "Product Name", "Product Category Id", "Category Name", "Department Id",
    "Department Name", "Product Price", "Product Status",
]
SEGMENT_ROTATION = {"Consumer": "Corporate", "Corporate": "Home Office", "Home Office": "Consumer"}


def read_dataco(spark: SparkSession, path: str) -> DataFrame:
    df = (spark.read.option("header", "true").option("encoding", "ISO-8859-1")
          .option("inferSchema", "false").csv(path))
    ts = F.expr(f"try_to_timestamp(`order date (DateOrders)`, '{DATACO_TS_FORMAT}')")
    return df.withColumn("_batch_month", F.trunc(ts, "MM"))


def batch_months(dataco: DataFrame) -> list:
    return [r[0] for r in dataco.select("_batch_month").where("_batch_month IS NOT NULL")
            .distinct().orderBy("_batch_month").collect()]


def _stamp(df: DataFrame, extract_ts: str) -> DataFrame:
    return df.withColumn("EXTRACT_TS", F.lit(extract_ts))


def order_extract(month_df: DataFrame, extract_ts: str, bad_record_pct: float = 0.0, seed: int = 1) -> DataFrame:
    out = _stamp(month_df.select(*ORDER_COLUMNS), extract_ts)
    if bad_record_pct > 0:
        # Corrupt a small sample so the quarantine / expectations have something to catch
        flag = F.rand(seed) < F.lit(bad_record_pct / 100.0)
        out = out.withColumn("Order Item Quantity",
                             F.when(flag, F.lit("-1")).otherwise(F.col("Order Item Quantity")))
    return out


def shipment_extract(month_df: DataFrame, extract_ts: str) -> DataFrame:
    return _stamp(month_df.select(*SHIPMENT_COLUMNS).dropDuplicates(["Order Id"]), extract_ts)


def product_extract(dataco_until_month: DataFrame, extract_ts: str) -> DataFrame:
    return _stamp(dataco_until_month.select(*PRODUCT_COLUMNS).dropDuplicates(["Product Card Id"]), extract_ts)


def customer_cdc_extract(dataco: DataFrame, month, extract_ts: str, change_pct: float = 2.0,
                         seed: int = 7) -> DataFrame:
    """New customers of the month (UPSERT) + a few segment changes for existing ones (SCD2 demo)."""
    first_seen = dataco.groupBy("Customer Id").agg(F.min("_batch_month").alias("_first_month"))
    customers = dataco.select(*CUSTOMER_COLUMNS).dropDuplicates(["Customer Id"]).join(first_seen, "Customer Id")
    new = customers.filter(F.col("_first_month") == F.lit(month)).drop("_first_month")
    changed = (customers.filter(F.col("_first_month") < F.lit(month))
               .filter(F.rand(seed) < F.lit(change_pct / 100.0)).drop("_first_month"))
    rot = F.create_map(*[F.lit(x) for kv in SEGMENT_ROTATION.items() for x in kv])
    changed = changed.withColumn("Customer Segment",
                                 F.coalesce(rot[F.col("Customer Segment")], F.col("Customer Segment")))
    return (_stamp(new.unionByName(changed), extract_ts)
            .withColumn("CDC_OP", F.lit("UPSERT"))
            .withColumn("CHANGE_TS", F.lit(extract_ts)))


def vmi_snapshots(spark: SparkSession, supply: DataFrame, month, extract_ts: str, seed: int = 3) -> DataFrame:
    """Daily supplier-managed inventory snapshot per SKU for every day of the month."""
    days = spark.sql(
        f"SELECT explode(sequence(to_date('{month}'), last_day(to_date('{month}')), interval 1 day)) AS snapshot_date"
    )
    base = supply.select(
        F.col("SKU").alias("sku"),
        F.col("Supplier name").alias("supplier_name"),
        F.col("Location").alias("supplier_location"),
        product_line_col("Product type").alias("product_type"),
        F.col("Stock levels").cast("int").alias("_stock"),
        F.col("Order quantities").cast("int").alias("_order_qty"),
        F.col("Lead time").cast("int").alias("lead_time_days"),
    )
    noise = F.rand(seed)
    return (
        base.crossJoin(days)
        .withColumn("stock_on_hand", F.greatest(F.lit(0), F.round(F.col("_stock") * (F.lit(0.3) + noise * 1.2)).cast("int")))
        .withColumn("in_transit_qty", F.when(F.rand(seed + 1) < 0.3, F.col("_order_qty")).otherwise(F.lit(0)))
        .withColumn("reorder_point", F.round(F.col("_order_qty") * 0.6).cast("int"))
        .withColumn("safety_stock", F.round(F.col("_order_qty") * 0.2).cast("int"))
        .withColumn("vmi_managed", F.col("supplier_name").isin("Supplier 1", "Supplier 2", "Supplier 3"))
        .withColumn("snapshot_date", F.date_format("snapshot_date", "yyyy-MM-dd"))
        .withColumn("extract_ts", F.lit(extract_ts))
        .drop("_stock", "_order_qty")
    )


def pricing_extract(supply: DataFrame, month, extract_ts: str, first_batch: bool,
                    change_pct: float = 10.0, seed: int = 5) -> DataFrame:
    """Full price list on the first batch; afterwards only the SKUs whose price changed."""
    revenue = F.col("Revenue generated").cast("double")
    prices = supply.select(
        F.col("SKU").alias("sku"),
        F.col("Supplier name").alias("supplier_name"),
        F.col("Location").alias("supplier_location"),
        F.when(revenue >= 7000, "STRATEGIC").when(revenue >= 4000, "PREFERRED").otherwise("SPOT").alias("contract_tier"),
        F.lit("USD").alias("currency"),
        F.col("Price").cast("double").alias("unit_price"),
        F.col("Manufacturing costs").cast("double").alias("manufacturing_cost"),
        F.col("Shipping costs").cast("double").alias("shipping_cost"),
    )
    if not first_batch:
        # month-dependent drift so successive batches produce new SCD2 versions
        drift = F.lit(1.0) + (F.rand(seed) - F.lit(0.5)) * F.lit(0.16)
        prices = (prices.filter(F.rand(seed + 1) < F.lit(change_pct / 100.0))
                  .withColumn("unit_price", F.round(F.col("unit_price") * drift, 2)))
    return (prices.withColumn("effective_date", F.lit(str(month)))
            .withColumn("extract_ts", F.lit(extract_ts)))
