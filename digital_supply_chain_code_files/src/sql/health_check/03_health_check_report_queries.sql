-- =====================================================================
-- Health Check report queries (used by the AI/BI dashboard - docs/dashboard.md)
-- Each query filters on the liquid-clustering keys (order_date, market) so
-- file skipping prunes most of the table.
-- =====================================================================

-- Q1. Executive health check
SELECT * FROM {{catalog}}.gold.vw_supply_chain_health_check ORDER BY revenue_30d DESC;

-- Q2. Late-shipment hot spots - last 90 days by region & shipping mode
SELECT order_region, shipping_mode,
       count(*)                                      AS order_lines,
       round(avg(CAST(is_late AS INT)) * 100, 1)     AS late_pct,
       round(avg(ship_delay_days), 2)                AS avg_delay_days
FROM {{catalog}}.gold.fact_order_fulfillment
WHERE order_date >= (SELECT date_sub(max(order_date), 90) FROM {{catalog}}.gold.fact_order_fulfillment)
  AND NOT is_cancelled
GROUP BY order_region, shipping_mode
HAVING count(*) > 50
ORDER BY late_pct DESC
LIMIT 20;

-- Q3. OTIF trend (weekly) per market
SELECT date_trunc('WEEK', order_date) AS week, market,
       round(sum(otif_pct * orders) / sum(orders), 2) AS otif_pct,
       sum(orders) AS orders
FROM {{catalog}}.gold.daily_fulfillment_kpis
GROUP BY ALL
ORDER BY week, market;

-- Q4. Inventory positions that need replenishment now
SELECT sku, supplier_name, product_type, stock_on_hand, in_transit_qty, reorder_point,
       avg_daily_demand, days_of_supply, lead_time_days, risk_tier
FROM {{catalog}}.gold.vmi_inventory_health
WHERE replenish_now
ORDER BY risk_tier, days_of_supply NULLS FIRST
LIMIT 50;

-- Q5. Live manufacturing alerts (last 60 minutes of telemetry)
SELECT plant_id, cell_id, product_line, severity, delay_reason,
       count(*) AS alerts, max(event_ts) AS last_alert_ts,
       round(avg(detection_latency_sec), 1) AS avg_detection_latency_sec
FROM {{catalog}}.gold.cell_delay_alerts
WHERE event_ts >= (SELECT max(event_ts) - INTERVAL 60 MINUTES FROM {{catalog}}.gold.cell_delay_alerts)
GROUP BY ALL
ORDER BY alerts DESC;

-- Q6. Demand-planning exposure to manufacturing delays
SELECT * FROM {{catalog}}.gold.vw_cell_delay_demand_impact ORDER BY lost_minutes DESC;
