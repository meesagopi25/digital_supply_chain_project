import datetime as dt

from pyspark.sql import functions as F

from dsc.common import quality as Q
from dsc.common.utils import all_rules
from dsc.simulation.mappings import cell_for_machine, cell_for_machine_col, sku_for_product, sku_for_product_col
from dsc.transformations.inventory import inventory_health
from dsc.transformations.telemetry import cell_window_health, classify_delay


def test_mappings_python_and_spark_agree(spark):
    df = spark.createDataFrame([(1,), (10,), (11,), (100,), (365,)], "id int")
    out = df.select("id", sku_for_product_col("id").alias("sku"), cell_for_machine_col("id").alias("cell")).collect()
    for r in out:
        assert r.sku == sku_for_product(r.id)
        assert r.cell == cell_for_machine(r.id)
    assert cell_for_machine(10) == "CELL-01" and cell_for_machine(11) == "CELL-02"


def test_inventory_health_tiers(spark):
    inv = spark.createDataFrame(
        [("SKU1", "S1", 5, 0, 20, 10, 7),     # below safety stock -> CRITICAL
         ("SKU2", "S1", 15, 0, 20, 2, 3),     # below reorder point -> AT_RISK
         ("SKU3", "S1", 500, 0, 20, 2, 3),    # healthy
         ("SKU4", "S1", 30, 0, 20, 2, 30)],   # 30 units / 10 per day = 3 days < 30 lead time -> CRITICAL
        "sku string, supplier_name string, stock_on_hand int, in_transit_qty int, reorder_point int, "
        "safety_stock int, lead_time_days int")
    demand = spark.createDataFrame([("SKU1", 1.0), ("SKU2", 1.0), ("SKU3", 1.0), ("SKU4", 10.0)],
                                   "sku string, avg_daily_demand double")
    tiers = {r.sku: r.risk_tier for r in inventory_health(inv, demand).collect()}
    assert tiers == {"SKU1": "CRITICAL", "SKU2": "AT_RISK", "SKU3": "HEALTHY", "SKU4": "CRITICAL"}


def _telemetry(spark):
    ts = dt.datetime(2026, 1, 1, 10, 0, 0)
    rows = [
        ("e1", "CELL-01", ts, 60.0, 60.0, 10, "RUNNING", None),
        ("e2", "CELL-01", ts, 80.0, 60.0, 7, "RUNNING", None),      # slow cycle
        ("e3", "CELL-01", ts, 240.0, 60.0, 0, "DOWN", None),        # down
        ("e4", "CELL-02", ts, 65.0, 60.0, 9, "DEGRADED", "error3"),  # error
    ]
    schema = ("event_id string, cell_id string, event_ts timestamp, cycle_time_sec double, "
              "target_cycle_time_sec double, units_produced int, machine_status string, error_code string")
    return (spark.createDataFrame(rows, schema)
            .withColumn("plant_id", F.lit("P1"))
            .withColumn("product_line", F.lit("laptops"))
            .withColumn("vibration", F.lit(40.0)))


def test_classify_delay(spark):
    out = {r.event_id: r for r in classify_delay(_telemetry(spark)).collect()}
    assert not out["e1"].is_delay
    assert out["e2"].delay_reason == "SLOW_CYCLE" and out["e2"].severity == "MEDIUM"
    assert out["e3"].delay_reason == "MACHINE_DOWN" and out["e3"].severity == "CRITICAL"
    assert out["e4"].delay_reason == "ERROR_error3" and out["e4"].severity == "HIGH"


def test_cell_window_health(spark):
    out = {r.cell_id: r for r in cell_window_health(classify_delay(_telemetry(spark))).collect()}
    assert out["CELL-01"].readings == 3 and out["CELL-01"].delay_events == 2 and out["CELL-01"].down_events == 1


def test_all_rules_combines():
    assert all_rules({"a": "x > 0", "b": "y IS NOT NULL"}) == "(x > 0) AND (y IS NOT NULL)"
    assert "order_item_id" in all_rules(Q.ORDER_RULES)
