"""End-to-end (local) test of the business logic used by the pipelines:

synthetic Kaggle-shaped files -> legacy extract simulator -> bronze normalisation
-> silver transformations -> gold fact / KPIs / inventory health,
and telemetry replay -> silver -> delay classification.
"""
import datetime as dt

import pytest
from pyspark.sql import functions as F

from dsc.common import quality as Q
from dsc.common.utils import all_rules, normalize_columns, quarantine_predicate
from dsc.simulation import legacy_extract as LX
from dsc.simulation.synthetic import generate_dataco, generate_pdm, generate_supply_chain
from dsc.simulation.telemetry_replay import build_replay_batch, prepare_sources
from dsc.transformations.inventory import (
    daily_demand_by_sku,
    inventory_health,
    latest_snapshot,
    silver_supplier_pricing,
    silver_vmi_inventory,
)
from dsc.transformations.kpis import daily_fulfillment_kpis, fact_order_fulfillment
from dsc.transformations.logistics import silver_shipments
from dsc.transformations.orders import silver_customers, silver_orders, silver_products
from dsc.transformations.telemetry import classify_delay, enrich_with_cell_reference, silver_telemetry

EXTRACT_TS = "2026-01-01 00:00:00"


def _bronze(df):
    """What bronze does: audit columns + snake_case names (all strings, like Auto Loader)."""
    as_str = df.select([F.col(f"`{c}`").cast("string").alias(c) for c in df.columns])
    return normalize_columns(as_str.withColumn("_source_file", F.lit("test")).withColumn("_ingest_ts", F.current_timestamp()))


@pytest.fixture(scope="module")
def sources(spark, tmp_path_factory):
    d = tmp_path_factory.mktemp("kaggle")
    generate_dataco(n_orders=400, days=90).to_csv(d / "dataco.csv", index=False, encoding="latin-1")
    generate_supply_chain().to_csv(d / "supply.csv", index=False)
    dataco = LX.read_dataco(spark, str(d / "dataco.csv")).cache()
    supply = spark.read.option("header", "true").csv(str(d / "supply.csv")).cache()
    return dataco, supply


def test_supply_chain_flow(spark, sources):
    dataco, supply = sources
    months = LX.batch_months(dataco)
    assert len(months) >= 3
    m = months[0]
    month_df = dataco.filter(F.col("_batch_month") == F.lit(m))

    orders_raw = _bronze(LX.order_extract(month_df, EXTRACT_TS, bad_record_pct=5, seed=1))
    typed = silver_orders(orders_raw)
    clean = typed.filter(all_rules(Q.ORDER_RULES))
    bad = typed.filter(quarantine_predicate(Q.ORDER_RULES))
    assert bad.count() > 0, "bad-record injection should be caught by expectations"
    assert clean.count() + bad.count() == typed.count()
    assert clean.filter("order_ts IS NULL OR quantity <= 0").count() == 0

    ships = silver_shipments(_bronze(LX.shipment_extract(month_df, EXTRACT_TS)))
    assert ships.filter(all_rules(Q.SHIPMENT_RULES)).count() == ships.count()
    products = silver_products(_bronze(LX.product_extract(month_df, EXTRACT_TS)))
    customers = silver_customers(_bronze(LX.customer_cdc_extract(dataco, months[1], EXTRACT_TS, change_pct=50)))
    assert customers.filter("change_ts IS NULL").count() == 0
    assert customers.count() > 0

    fact = fact_order_fulfillment(clean, ships, products)
    assert fact.count() == clean.count()
    kpis = daily_fulfillment_kpis(fact).collect()
    assert kpis and all(0 <= r.otif_pct <= 100 for r in kpis)

    vmi = silver_vmi_inventory(_bronze(LX.vmi_snapshots(spark, supply, m, EXTRACT_TS)))
    assert vmi.filter(all_rules(Q.VMI_RULES)).count() == vmi.count() == 100 * 31
    assert set(r.product_type for r in vmi.select("product_type").distinct().collect()) == {"laptops", "desktops", "servers"}
    health = inventory_health(latest_snapshot(vmi), daily_demand_by_sku(fact))
    tiers = {r.risk_tier for r in health.collect()}
    assert tiers <= {"CRITICAL", "AT_RISK", "HEALTHY"} and len(tiers) >= 2

    first = silver_supplier_pricing(_bronze(LX.pricing_extract(supply, m, EXTRACT_TS, first_batch=True)))
    later = silver_supplier_pricing(_bronze(LX.pricing_extract(supply, months[1], EXTRACT_TS, first_batch=False)))
    assert first.count() == 100 and 0 < later.count() < 100
    assert first.filter(all_rules(Q.PRICING_RULES)).count() == 100


def test_telemetry_flow(spark, tmp_path):
    pdm = generate_pdm(n_machines=20, hours=12)
    paths = {}
    for name, df in pdm.items():
        paths[name] = str(tmp_path / name)
        df.to_csv(paths[name], index=False)
    read = lambda n: spark.read.option("header", "true").csv(paths[n])  # noqa: E731
    src = prepare_sources(read("PdM_telemetry.csv"), read("PdM_errors.csv"), read("PdM_failures.csv"))
    cells = spark.read.option("header", "true").option("inferSchema", "true").csv("data/reference/cell_product_line_map.csv")
    start = dt.datetime(2015, 1, 1, 0, 0, 0)
    now = dt.datetime(2026, 1, 1, 12, 0, 0)
    batch = build_replay_batch(src, cells, start, 6, now, 60, inject_delay_pct=20)
    assert batch.count() == 20 * 6
    assert batch.agg(F.max("event_ts")).first()[0] <= "2026-01-01T12:00:00"

    silver = classify_delay(enrich_with_cell_reference(silver_telemetry(_bronze(batch)), cells))
    assert silver.filter(all_rules(Q.TELEMETRY_RULES)).count() == silver.count()
    assert silver.filter("plant_id IS NULL").count() == 0
    assert silver.filter("is_delay").count() > 0
