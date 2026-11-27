# Lakeflow Declarative Pipeline (Delta Live Tables) - SILVER layer
# ------------------------------------------------------------------
# Clean, typed, de-duplicated, conformed entities.
#   * Data-quality expectations (drop / warn) -> tracked in the pipeline event log
#   * Bad order lines are kept in a quarantine table for triage
#   * AUTO CDC (apply_changes): SCD1 for transactional entities, SCD2 for
#     customers and supplier price lists (full history for audit)
import sys

import dlt
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()
sys.path.append(spark.conf.get("dsc.src_path"))

from dsc.common import config as C  # noqa: E402
from dsc.common import quality as Q  # noqa: E402
from dsc.common.utils import quarantine_predicate  # noqa: E402
from dsc.transformations.inventory import silver_supplier_pricing, silver_vmi_inventory  # noqa: E402
from dsc.transformations.logistics import silver_shipments  # noqa: E402
from dsc.transformations.orders import silver_customers, silver_orders, silver_products  # noqa: E402

P = C.LakehousePaths(spark.conf.get("dsc.catalog"))
SILVER_PROPS = {"quality": "silver"}

# ---------------------------------------------------------------- orders (SCD1)
@dlt.view(name="v_orders_typed")
def v_orders_typed():
    return silver_orders(spark.readStream.table(P.bronze("erp_orders_raw")))


@dlt.view(name="v_orders_clean")
@dlt.expect_all_or_drop(Q.ORDER_RULES)
def v_orders_clean():
    return spark.readStream.table("v_orders_typed")


@dlt.table(name=P.silver("orders_quarantine"), comment="Order lines that failed data-quality rules.",
           table_properties=SILVER_PROPS)
def orders_quarantine():
    return (spark.readStream.table("v_orders_typed")
            .filter(quarantine_predicate(Q.ORDER_RULES))
            .withColumn("_quarantined_at", F.current_timestamp()))


dlt.create_streaming_table(name=P.silver("orders"), comment="Order lines, latest version per order_item_id (SCD1).",
                           table_properties=SILVER_PROPS, cluster_by=["order_date"])
dlt.apply_changes(
    target=P.silver("orders"),
    source="v_orders_clean",
    keys=["order_item_id"],
    sequence_by=F.col("extract_ts"),
    stored_as_scd_type=1,
)

# ---------------------------------------------------------- customers (SCD2)
@dlt.view(name="v_customers_clean")
@dlt.expect_all_or_drop(Q.CUSTOMER_RULES)
def v_customers_clean():
    return silver_customers(spark.readStream.table(P.bronze("erp_customers_cdc_raw")))


dlt.create_streaming_table(name=P.silver("customers_scd2"),
                           comment="Customer master with full history (SCD2: __START_AT / __END_AT).",
                           table_properties=SILVER_PROPS)
dlt.apply_changes(
    target=P.silver("customers_scd2"),
    source="v_customers_clean",
    keys=["customer_id"],
    sequence_by=F.col("change_ts"),
    apply_as_deletes=F.expr("cdc_op = 'DELETE'"),
    except_column_list=["cdc_op", "_ingest_ts"],
    stored_as_scd_type=2,
)

# ------------------------------------------------------------ products (SCD1)
@dlt.view(name="v_products_clean")
@dlt.expect_all_or_drop(Q.PRODUCT_RULES)
def v_products_clean():
    return silver_products(spark.readStream.table(P.bronze("erp_products_raw")))


dlt.create_streaming_table(name=P.silver("products"), table_properties=SILVER_PROPS)
dlt.apply_changes(target=P.silver("products"), source="v_products_clean",
                  keys=["product_id"], sequence_by=F.col("extract_ts"), stored_as_scd_type=1)

# ------------------------------------------------------------ shipments (SCD1)
@dlt.view(name="v_shipments_clean")
@dlt.expect_all_or_drop(Q.SHIPMENT_RULES)
def v_shipments_clean():
    return silver_shipments(spark.readStream.table(P.bronze("logistics_shipments_raw")))


dlt.create_streaming_table(name=P.silver("shipments"), table_properties=SILVER_PROPS)
dlt.apply_changes(target=P.silver("shipments"), source="v_shipments_clean",
                  keys=["order_id"], sequence_by=F.col("extract_ts"), stored_as_scd_type=1)

# ------------------------------------------------------- VMI inventory (SCD1)
@dlt.view(name="v_vmi_clean")
@dlt.expect_all_or_drop(Q.VMI_RULES)
def v_vmi_clean():
    return silver_vmi_inventory(spark.readStream.table(P.bronze("vmi_inventory_raw")))


dlt.create_streaming_table(name=P.silver("vmi_inventory"), table_properties=SILVER_PROPS,
                           cluster_by=["snapshot_date", "sku"])
dlt.apply_changes(target=P.silver("vmi_inventory"), source="v_vmi_clean",
                  keys=["sku", "supplier_name", "snapshot_date"], sequence_by=F.col("extract_ts"),
                  stored_as_scd_type=1)

# --------------------------------------------- supplier pricing (SCD2, SENSITIVE)
@dlt.view(name="v_pricing_clean")
@dlt.expect_all_or_drop(Q.PRICING_RULES)
def v_pricing_clean():
    return silver_supplier_pricing(spark.readStream.table(P.bronze("supplier_pricing_raw")))


dlt.create_streaming_table(name=P.silver("supplier_pricing_history"),
                           comment="SENSITIVE - full supplier price history (SCD2).",
                           table_properties={**SILVER_PROPS, "sensitivity": "confidential"})
dlt.apply_changes(target=P.silver("supplier_pricing_history"), source="v_pricing_clean",
                  keys=["sku", "supplier_name"], sequence_by=F.col("extract_ts"),
                  except_column_list=["_ingest_ts"], stored_as_scd_type=2)


@dlt.table(name=P.silver("supplier_pricing_current"),
           comment="SENSITIVE - current price per SKU/supplier. Exposed to consumers only via "
                   "gold.supplier_pricing_secure (row filter + column masks).",
           table_properties={**SILVER_PROPS, "sensitivity": "confidential"})
def supplier_pricing_current():
    return (spark.read.table(P.silver("supplier_pricing_history"))
            .filter("__END_AT IS NULL")
            .drop("__START_AT", "__END_AT"))
