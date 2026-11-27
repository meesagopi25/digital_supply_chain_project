# Lakeflow Declarative Pipeline (Delta Live Tables) - BRONZE layer
# ------------------------------------------------------------------
# Incrementally ingests the simulated on-prem legacy extracts and supplier
# feeds from the Unity Catalog landing volume using Auto Loader.
#   * schema-on-read: every column lands as STRING, nothing is lost
#   * unexpected columns go to _rescued_data
#   * lineage columns: _source_file, _ingest_ts
import sys

import dlt
from pyspark.sql import SparkSession

spark = SparkSession.getActiveSession()
sys.path.append(spark.conf.get("dsc.src_path"))

from dsc.common import config as C  # noqa: E402
from dsc.common.utils import add_audit_columns, normalize_columns  # noqa: E402

CATALOG = spark.conf.get("dsc.catalog")
P = C.LakehousePaths(CATALOG)
MAX_FILES = spark.conf.get("dsc.max_files_per_trigger", "50")


def autoload(feed: str, fmt: str = "csv"):
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", fmt)
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.maxFilesPerTrigger", MAX_FILES)
        .option("rescuedDataColumn", "_rescued_data")
    )
    if fmt == "csv":
        reader = reader.option("header", "true")
    df = reader.load(P.landing(feed))
    # _metadata must be read before any projection, then normalise column names
    return normalize_columns(add_audit_columns(df))


BRONZE_PROPS = {"quality": "bronze", "delta.enableChangeDataFeed": "true"}


@dlt.table(name=P.bronze("erp_orders_raw"), comment="Legacy ERP order-line extracts (as received).",
           table_properties=BRONZE_PROPS)
def erp_orders_raw():
    return autoload(C.FEED_ERP_ORDERS)


@dlt.table(name=P.bronze("erp_customers_cdc_raw"), comment="Legacy CRM customer change records (UPSERT/DELETE).",
           table_properties=BRONZE_PROPS)
def erp_customers_cdc_raw():
    return autoload(C.FEED_ERP_CUSTOMERS)


@dlt.table(name=P.bronze("erp_products_raw"), comment="Legacy ERP product master extracts.",
           table_properties=BRONZE_PROPS)
def erp_products_raw():
    return autoload(C.FEED_ERP_PRODUCTS)


@dlt.table(name=P.bronze("logistics_shipments_raw"), comment="3PL / global logistics shipment records.",
           table_properties=BRONZE_PROPS)
def logistics_shipments_raw():
    return autoload(C.FEED_LOGISTICS)


@dlt.table(name=P.bronze("vmi_inventory_raw"), comment="Supplier VMI daily inventory snapshots (JSON portal feed).",
           table_properties=BRONZE_PROPS)
def vmi_inventory_raw():
    return autoload(C.FEED_VMI, fmt="json")


@dlt.table(name=P.bronze("supplier_pricing_raw"),
           comment="SENSITIVE - supplier contract price lists. Restricted to procurement + data engineering.",
           table_properties={**BRONZE_PROPS, "sensitivity": "confidential"})
def supplier_pricing_raw():
    return autoload(C.FEED_PRICING)
