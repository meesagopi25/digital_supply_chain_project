"""Data-quality rules (Lakeflow / DLT expectations) - one dict per silver entity.

Rules are plain SQL predicates so they can be reused by:
  * @dlt.expect_all_or_drop(...) in the pipelines
  * the quarantine tables (inverse predicate)
  * unit tests
"""

ORDER_RULES = {
    "valid_order_item_id": "order_item_id IS NOT NULL",
    "valid_order_id": "order_id IS NOT NULL",
    "valid_order_ts": "order_ts IS NOT NULL",
    "positive_quantity": "quantity > 0",
    "non_negative_sales": "sales_amount >= 0",
}

CUSTOMER_RULES = {
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_change_ts": "change_ts IS NOT NULL",
}

PRODUCT_RULES = {
    "valid_product_id": "product_id IS NOT NULL",
    "non_negative_price": "list_price >= 0",
}

SHIPMENT_RULES = {
    "valid_order_id": "order_id IS NOT NULL",
    "valid_shipping_mode": "shipping_mode IS NOT NULL",
    "non_negative_days": "actual_ship_days >= 0 AND scheduled_ship_days >= 0",
}

VMI_RULES = {
    "valid_sku": "sku IS NOT NULL",
    "valid_supplier": "supplier_name IS NOT NULL",
    "valid_snapshot_date": "snapshot_date IS NOT NULL",
    "non_negative_stock": "stock_on_hand >= 0",
}

PRICING_RULES = {
    "valid_sku": "sku IS NOT NULL",
    "valid_supplier": "supplier_name IS NOT NULL",
    "positive_unit_price": "unit_price > 0",
    "valid_effective_date": "effective_date IS NOT NULL",
}

TELEMETRY_RULES = {
    "valid_event_id": "event_id IS NOT NULL",
    "valid_machine": "machine_id IS NOT NULL",
    "valid_event_ts": "event_ts IS NOT NULL",
    "plausible_voltage": "volt BETWEEN 0 AND 400",
}

# Warn-only (kept, but tracked in the pipeline event log)
TELEMETRY_WARN_RULES = {
    "known_cell": "plant_id IS NOT NULL"  # cell found in reference map,
}
