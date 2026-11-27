# Business requirement to technical requirement traceability

| ID | Business problem (Global Operations) | Technical requirement | Delivered by |
|---|---|---|---|
| BR-01 | "We find out about late shipments only at month-end." | Daily OTIF / late % by market and mode, with 30-day trend | `gold.daily_fulfillment_kpis`, Health Check Q1 to Q3 |
| BR-02 | "Planners don't know when a line goes down." | Hardware delay visible in under 1 minute, with severity, cell and product line | `gold.cell_delay_alerts`, `cell_status_current`, SQL alert |
| BR-03 | "Supplier stock-outs surprise us." | Days of supply vs supplier lead time per SKU, with a risk tier | `gold.vmi_inventory_health`, Q4 |
| BR-04 | "Which demand is exposed when a cell is down?" | Join live cell status to inventory risk by product line | `gold.vw_cell_delay_demand_impact`, Q6 |
| BR-05 | "Supplier prices leaked in a shared report." | Prices visible only to procurement, scoped by region | Row filter, column masks, `supplier_pricing_secure` |
| BR-06 | "The health check report takes hours." | Under 10 s for the dashboard queries | Gold aggregates, liquid clustering, tuning playbook |
| BR-07 | "Legacy feeds break silently." | DQ rules with quarantine and trend | Expectations, `orders_quarantine`, `ops.dq_expectation_results` |
| BR-08 | "Customer and price history is lost on update." | SCD2 history | `silver.customers_scd2`, `silver.supplier_pricing_history` |
