"""Deterministic mappings that stitch the independent Kaggle datasets together.

The three public datasets were never designed to join, so the POC uses simple,
documented, deterministic rules (see docs/data_sources.md):

* DataCo product  -> VMI SKU      : SKU{product_id % 100}  (Supply-chain dataset has SKU0..SKU99)
* Azure PdM machine -> mfg cell   : 10 machines per cell -> CELL-01 .. CELL-10
* Cell -> plant / product line    : data/reference/cell_product_line_map.csv
"""
from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

SKU_COUNT = 100
MACHINES_PER_CELL = 10


def sku_for_product(product_id: int) -> str:
    return f"SKU{int(product_id) % SKU_COUNT}"


def sku_for_product_col(product_id_col: str) -> Column:
    return F.concat(F.lit("SKU"), F.pmod(F.col(product_id_col).cast("int"), F.lit(SKU_COUNT)).cast("string"))


def cell_for_machine(machine_id: int) -> str:
    return f"CELL-{((int(machine_id) - 1) // MACHINES_PER_CELL) + 1:02d}"


def cell_for_machine_col(machine_id_col: str) -> Column:
    idx = F.floor((F.col(machine_id_col).cast("int") - 1) / MACHINES_PER_CELL) + 1
    return F.concat(F.lit("CELL-"), F.lpad(idx.cast("string"), 2, "0"))


# Kaggle "Supply Chain Analysis" product types re-labelled to computer product lines
# (mirrors data/reference/product_type_map.csv)
PRODUCT_TYPE_MAP = {"haircare": "laptops", "skincare": "desktops", "cosmetics": "servers"}


def product_line_col(product_type_col: str) -> Column:
    expr = F.lower(F.col(product_type_col))
    out = None
    for src, dst in PRODUCT_TYPE_MAP.items():
        out = (F.when(expr == src, F.lit(dst)) if out is None else out.when(expr == src, F.lit(dst)))
    return out.otherwise(expr)
