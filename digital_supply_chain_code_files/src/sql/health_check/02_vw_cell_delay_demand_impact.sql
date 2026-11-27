-- =====================================================================
-- Demand-planning view: which product lines / SKUs are exposed to a
-- live hardware delay in manufacturing, and is inventory able to absorb it?
-- =====================================================================
CREATE OR REPLACE VIEW {{catalog}}.gold.vw_cell_delay_demand_impact
COMMENT 'Live manufacturing delays joined to VMI inventory exposure per product line'
AS
WITH line_status AS (
  SELECT product_line,
         max(CASE cell_status WHEN 'RED' THEN 3 WHEN 'AMBER' THEN 2 ELSE 1 END) AS worst_status_rank,
         sum(delay_events)  AS delay_events,
         sum(lost_seconds)  AS lost_seconds,
         collect_set(CASE WHEN cell_status <> 'GREEN' THEN cell_id END) AS impacted_cells,
         max(last_event_ts) AS last_event_ts
  FROM {{catalog}}.gold.cell_status_current
  GROUP BY product_line
),
inventory AS (
  SELECT product_type AS product_line,
         count(DISTINCT sku)                         AS skus,
         count_if(risk_tier IN ('CRITICAL','AT_RISK')) AS skus_at_risk,
         round(avg(days_of_supply), 1)               AS avg_days_of_supply
  FROM {{catalog}}.gold.vmi_inventory_health
  GROUP BY product_type
)
SELECT l.product_line,
       CASE l.worst_status_rank WHEN 3 THEN 'RED' WHEN 2 THEN 'AMBER' ELSE 'GREEN' END AS line_status,
       l.impacted_cells, l.delay_events, round(l.lost_seconds / 60, 1) AS lost_minutes,
       i.skus, i.skus_at_risk, i.avg_days_of_supply,
       CASE WHEN l.worst_status_rank = 3 AND i.skus_at_risk > 0 THEN 'EXPEDITE / RE-PLAN DEMAND'
            WHEN l.worst_status_rank >= 2 THEN 'MONITOR'
            ELSE 'NO ACTION' END AS planner_action,
       l.last_event_ts
FROM line_status l LEFT JOIN inventory i USING (product_line);
