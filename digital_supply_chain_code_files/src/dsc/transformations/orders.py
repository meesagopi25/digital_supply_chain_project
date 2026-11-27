"""Silver transformations for legacy ERP order lines, customers and products.

Input  : bronze tables (column names already snake_cased by normalize_columns)
Output : typed, conformed silver DataFrames
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from dsc.common.utils import parse_ts, try_cast

ERP_TS_FORMAT = "M/d/yyyy H:mm"          # DataCo / legacy ERP format e.g. 1/31/2018 22:56
EXTRACT_TS_FORMAT = "yyyy-MM-dd HH:mm:ss"
MONEY = "DECIMAL(18,2)"


def silver_orders(df: DataFrame) -> DataFrame:
    return df.select(
        try_cast("order_item_id", "BIGINT").alias("order_item_id"),
        try_cast("order_id", "BIGINT").alias("order_id"),
        try_cast("order_customer_id", "BIGINT").alias("customer_id"),
        try_cast("order_item_cardprod_id", "BIGINT").alias("product_id"),
        parse_ts("order_date_dateorders", ERP_TS_FORMAT).alias("order_ts"),
        F.to_date(parse_ts("order_date_dateorders", ERP_TS_FORMAT)).alias("order_date"),
        try_cast("order_item_quantity", "INT").alias("quantity"),
        try_cast("order_item_product_price", MONEY).alias("unit_price"),
        try_cast("order_item_discount", MONEY).alias("discount_amount"),
        try_cast("order_item_discount_rate", "DECIMAL(9,4)").alias("discount_rate"),
        try_cast("sales", MONEY).alias("gross_sales_amount"),
        try_cast("order_item_total", MONEY).alias("sales_amount"),
        try_cast("order_profit_per_order", MONEY).alias("profit_amount"),
        F.upper(F.trim(F.col("type"))).alias("payment_type"),
        F.upper(F.trim(F.col("order_status"))).alias("order_status"),
        F.trim(F.col("market")).alias("market"),
        F.trim(F.col("order_region")).alias("order_region"),
        F.trim(F.col("order_country")).alias("order_country"),
        F.trim(F.col("order_state")).alias("order_state"),
        F.trim(F.col("order_city")).alias("order_city"),
        parse_ts("extract_ts", EXTRACT_TS_FORMAT).alias("extract_ts"),
        F.col("_source_file"),
        F.col("_ingest_ts"),
    )


def silver_customers(df: DataFrame) -> DataFrame:
    return df.select(
        try_cast("customer_id", "BIGINT").alias("customer_id"),
        F.initcap(F.trim(F.col("customer_fname"))).alias("first_name"),
        F.initcap(F.trim(F.col("customer_lname"))).alias("last_name"),
        F.trim(F.col("customer_segment")).alias("customer_segment"),
        F.trim(F.col("customer_street")).alias("street"),
        F.trim(F.col("customer_city")).alias("city"),
        F.trim(F.col("customer_state")).alias("state"),
        F.trim(F.col("customer_country")).alias("country"),
        F.trim(F.col("customer_zipcode")).alias("zipcode"),
        F.upper(F.coalesce(F.col("cdc_op"), F.lit("UPSERT"))).alias("cdc_op"),
        parse_ts("change_ts", EXTRACT_TS_FORMAT).alias("change_ts"),
        F.col("_ingest_ts"),
    )


def silver_products(df: DataFrame) -> DataFrame:
    return df.select(
        try_cast("product_card_id", "BIGINT").alias("product_id"),
        F.trim(F.col("product_name")).alias("product_name"),
        try_cast("product_category_id", "INT").alias("category_id"),
        F.trim(F.col("category_name")).alias("category_name"),
        try_cast("department_id", "INT").alias("department_id"),
        F.trim(F.col("department_name")).alias("department_name"),
        try_cast("product_price", MONEY).alias("list_price"),
        try_cast("product_status", "INT").alias("product_status"),
        parse_ts("extract_ts", EXTRACT_TS_FORMAT).alias("extract_ts"),
        F.col("_ingest_ts"),
    )
