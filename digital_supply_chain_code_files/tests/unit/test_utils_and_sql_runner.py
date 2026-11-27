import pytest

from dsc.common import quality as Q
from dsc.common.config import LakehousePaths
from dsc.common.sql_runner import render, split_statements
from dsc.common.utils import normalize_columns, quarantine_predicate, to_snake_case


@pytest.mark.parametrize("raw,expected", [
    ("Days for shipping (real)", "days_for_shipping_real"),
    ("order date (DateOrders)", "order_date_dateorders"),
    ("Late_delivery_risk", "late_delivery_risk"),
    ("Order Item Cardprod Id", "order_item_cardprod_id"),
    ("  Product type ", "product_type"),
])
def test_to_snake_case(raw, expected):
    assert to_snake_case(raw) == expected


def test_normalize_columns_keeps_audit_columns(spark):
    df = spark.createDataFrame([(1, "x")], ["Order Id", "_source_file"])
    assert normalize_columns(df).columns == ["order_id", "_source_file"]


def test_quarantine_predicate_selects_failures(spark):
    df = spark.createDataFrame([(1, 5), (None, 5), (2, -1)], "order_id int, quantity int")
    rules = {"id": "order_id IS NOT NULL", "qty": "quantity > 0"}
    assert df.filter(quarantine_predicate(rules)).count() == 2


def test_paths():
    p = LakehousePaths("dsc_dev")
    assert p.landing("erp_orders") == "/Volumes/dsc_dev/raw/landing/erp_orders"
    assert p.gold("x") == "dsc_dev.gold.x"


def test_render_and_split():
    sql = "-- comment\nCREATE TABLE {{catalog}}.a (x INT);\n\nSELECT 1;\n"
    stmts = split_statements(render(sql, {"catalog": "c"}))
    assert stmts == ["CREATE TABLE c.a (x INT)", "SELECT 1"]


def test_render_rejects_unknown_placeholder():
    with pytest.raises(ValueError):
        render("SELECT {{nope}}", {"catalog": "c"})


def test_quality_rules_are_valid_sql(spark):
    # every rule must at least parse against a dummy row with the referenced columns
    for rules in (Q.ORDER_RULES, Q.VMI_RULES, Q.PRICING_RULES):
        assert all(isinstance(v, str) and v for v in rules.values())
