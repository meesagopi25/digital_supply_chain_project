-- =====================================================================
-- Supply Chain HEALTH CHECK - executive one-pager (per market)
-- Combines: order fulfilment (ERP + logistics), VMI inventory, live cell telemetry.
-- Reads only pre-aggregated / clustered gold tables -> runs in seconds.
-- =====================================================================
CREATE OR REPLACE VIEW {{catalog}}.gold.vw_supply_chain_health_check
COMMENT 'Supply chain health check - last 30 days of fulfilment + current inventory & cell status'
AS
WITH as_of AS (
  SELECT max(order_date) AS as_of_date FROM {{catalog}}.gold.daily_fulfillment_kpis
),
fulfilment AS (
  SELECT k.market,
         sum(k.orders)                                          AS orders_30d,
         sum(k.units)                                           AS units_30d,
         round(sum(k.revenue), 0)                               AS revenue_30d,
         round(sum(k.otif_pct * k.orders) / sum(k.orders), 2)   AS otif_pct_30d,
         round(sum(k.late_pct * k.orders) / sum(k.orders), 2)   AS late_pct_30d,
         round(avg(k.avg_delay_days), 2)                        AS avg_delay_days_30d
  FROM {{catalog}}.gold.daily_fulfillment_kpis k CROSS JOIN as_of a
  WHERE k.order_date > date_sub(a.as_of_date, 30)
  GROUP BY k.market
),
inventory AS (
  SELECT count(*)                                              AS sku_supplier_positions,
         count_if(risk_tier = 'CRITICAL')                       AS critical_positions,
         count_if(risk_tier = 'AT_RISK')                        AS at_risk_positions,
         round(avg(days_of_supply), 1)                          AS avg_days_of_supply
  FROM {{catalog}}.gold.vmi_inventory_health
),
cells AS (
  SELECT count_if(cell_status = 'RED')   AS cells_red,
         count_if(cell_status = 'AMBER') AS cells_amber,
         count_if(cell_status = 'GREEN') AS cells_green,
         max(last_event_ts)              AS telemetry_as_of
  FROM {{catalog}}.gold.cell_status_current
)
SELECT a.as_of_date, f.*, i.*, c.*,
       CASE WHEN f.otif_pct_30d < 40 OR i.critical_positions > 10 OR c.cells_red > 0 THEN 'RED'
            WHEN f.otif_pct_30d < 60 OR i.at_risk_positions > 10 OR c.cells_amber > 0 THEN 'AMBER'
            ELSE 'GREEN' END AS overall_health
FROM fulfilment f CROSS JOIN inventory i CROSS JOIN cells c CROSS JOIN as_of a;
