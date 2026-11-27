# Data model and table catalogue

```mermaid
flowchart LR
  subgraph bronze
    bo[erp_orders_raw]; bc[erp_customers_cdc_raw]; bp[erp_products_raw]
    bs[logistics_shipments_raw]; bv[vmi_inventory_raw]; bpr[supplier_pricing_raw]; bt[mfg_telemetry_raw]
  end
  subgraph silver
    so[orders]; sq[orders_quarantine]; sc[customers_scd2]; sp[products]; ss[shipments]
    sv[vmi_inventory]; sph[supplier_pricing_history]; spc[supplier_pricing_current]
    st[mfg_telemetry]; sr[ref_cell_product_line]
  end
  subgraph gold
    f[fact_order_fulfillment]; k[daily_fulfillment_kpis]; ih[vmi_inventory_health]
    dc[dim_customer]; dp[dim_product]; ds[dim_supplier]
    a[cell_delay_alerts]; w[cell_health_5min]; cs[cell_status_current]
    sec[supplier_pricing_secure]; hc[vw_supply_chain_health_check]; di[vw_cell_delay_demand_impact]
  end
  bo --> so & sq; bc --> sc; bp --> sp; bs --> ss; bv --> sv; bpr --> sph --> spc --> sec
  bt --> st; sr --> st
  so & ss & sp --> f --> k; sv --> ih; f --> ih; sc --> dc; sp --> dp; sv --> ds
  st --> a & w & cs
  k & ih & cs --> hc; cs & ih --> di
```

## Gold tables

| Table | Grain | Key columns | Clustering | Consumers |
|---|---|---|---|---|
| `fact_order_fulfillment` | order line | order_item_id | order_date, market | analysts, Health Check |
| `daily_fulfillment_kpis` | date x market x shipping mode | n/a | order_date | Health Check, dashboard |
| `vmi_inventory_health` | SKU x supplier (latest snapshot) | sku, supplier_name | risk_tier | demand planning, procurement |
| `dim_customer` / `dim_product` / `dim_supplier` | entity | id | n/a | all |
| `cell_delay_alerts` | delay event | event_id | n/a | demand planning (real time) |
| `cell_health_5min` | cell x 5-minute window | cell_id, window_start | n/a | operations |
| `cell_status_current` | cell | cell_id | n/a | demand planning, Health Check |
| `supplier_pricing_secure` | SKU x supplier | sku, supplier_name | supplier_name, sku | procurement (secured) |
| `vw_supply_chain_health_check` | market | market | view | executives |
| `vw_cell_delay_demand_impact` | product line | product_line | view | demand planning |

## KPI definitions

| KPI | Definition |
|---|---|
| OTIF % | Share of non-cancelled order lines delivered on or before the scheduled ship days |
| Late % | Share of order lines where actual ship days are greater than scheduled ship days |
| Avg delay days | Mean of (actual minus scheduled ship days) |
| Days of supply | (stock on hand + in transit) / average daily demand over the last 30 days of order history |
| Risk tier | CRITICAL if stock is at or below safety stock, or days of supply are under the lead time. AT_RISK if stock is at or below the reorder point. Otherwise HEALTHY |
| Hardware delay | Machine DOWN, or an error code, or cycle time more than 1.25 x target, or DEGRADED |
| Cell status | RED if there is any critical event or 25% or more of readings are delayed. AMBER if 10% or more. Otherwise GREEN, over the last 30 minutes of telemetry |
