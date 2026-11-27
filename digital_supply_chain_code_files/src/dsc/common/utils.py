"""Generic DataFrame helpers shared by all layers."""
from __future__ import annotations

import re
from typing import Iterable

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

_NON_ALNUM = re.compile(r"[^0-9a-zA-Z]+")


def to_snake_case(name: str) -> str:
    """'Days for shipping (real)' -> 'days_for_shipping_real'.

    Legacy ERP extracts and Kaggle files use spaces, brackets and mixed case,
    which Delta does not allow without column mapping. Bronze normalises them.
    """
    cleaned = _NON_ALNUM.sub("_", name.strip()).strip("_").lower()
    return re.sub(r"_+", "_", cleaned)


def normalize_columns(df: DataFrame) -> DataFrame:
    """Rename every column to snake_case (keeps leading '_' audit columns)."""
    renamed = []
    for c in df.columns:
        new = c if c.startswith("_") else to_snake_case(c)
        renamed.append(F.col(f"`{c}`").alias(new))
    return df.select(*renamed)


def try_cast(column: str, data_type: str) -> Column:
    """NULL instead of an exception for bad values (ANSI-safe on serverless)."""
    return F.expr(f"try_cast(`{column}` AS {data_type})")


def parse_ts(column: str, fmt: str) -> Column:
    """Safe timestamp parsing - returns NULL for malformed values."""
    return F.expr(f"try_to_timestamp(`{column}`, '{fmt}')")


def add_audit_columns(df: DataFrame, source_file_col: str | None = "_metadata.file_path") -> DataFrame:
    """Adds _ingest_ts and _source_file lineage columns used throughout bronze."""
    out = df.withColumn("_ingest_ts", F.current_timestamp())
    if source_file_col:
        out = out.withColumn("_source_file", F.col(source_file_col))
    else:
        out = out.withColumn("_source_file", F.lit(None).cast("string"))
    return out


def all_rules(rules: dict[str, str]) -> str:
    """Combine a dict of expectation rules into one SQL predicate."""
    return " AND ".join(f"({r})" for r in rules.values())


def quarantine_predicate(rules: dict[str, str]) -> str:
    """Rows that FAIL at least one rule (NULL-safe)."""
    return f"NOT (coalesce({all_rules(rules)}, false))"


def require_columns(df: DataFrame, columns: Iterable[str]) -> None:
    missing = [c for c in columns if c not in df.columns]
    if missing:
        raise ValueError(f"Missing expected columns: {missing}")
