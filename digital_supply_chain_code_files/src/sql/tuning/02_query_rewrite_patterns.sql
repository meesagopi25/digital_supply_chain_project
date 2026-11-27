-- =====================================================================
-- Query rewrite patterns that took the Health Check from hours to seconds.
-- Each block shows the ANTI-PATTERN first, then the TUNED version.
-- =====================================================================

-- (A) Function on the filter column defeats data skipping
-- ANTI-PATTERN:
SELECT count(*) FROM {{catalog}}.ops.fact_order_fulfillment_baseline
WHERE year(order_date) = 2017 AND month(order_date) = 9;
-- TUNED: sargable range predicate on the clustering key
SELECT count(*) FROM {{catalog}}.ops.fact_order_fulfillment_tuned
WHERE order_date >= '2017-09-01' AND order_date < '2017-10-01';

-- (B) SELECT * + late aggregation over the raw fact
-- ANTI-PATTERN:
SELECT * FROM {{catalog}}.ops.fact_order_fulfillment_baseline WHERE market = 'Europe';
-- TUNED: project only needed columns, aggregate early, or read the KPI materialized view
SELECT order_date, sum(orders) AS orders, round(sum(otif_pct * orders) / sum(orders), 2) AS otif_pct
FROM {{catalog}}.gold.daily_fulfillment_kpis
WHERE market = 'Europe'
GROUP BY order_date;

-- (C) COUNT(DISTINCT) on huge cardinality for a dashboard tile
-- ANTI-PATTERN:
SELECT market, count(DISTINCT order_id) FROM {{catalog}}.ops.fact_order_fulfillment_baseline GROUP BY market;
-- TUNED: approximate distinct is ~2% error and far cheaper for trend tiles
SELECT market, approx_count_distinct(order_id) FROM {{catalog}}.ops.fact_order_fulfillment_tuned GROUP BY market;

-- (D) Join a big fact to a small dimension - make the broadcast explicit
SELECT /*+ BROADCAST(p) */ p.category_name, sum(f.sales_amount) AS revenue
FROM {{catalog}}.ops.fact_order_fulfillment_tuned f
JOIN {{catalog}}.gold.dim_product p USING (product_id)
WHERE f.order_date >= '2017-07-01'
GROUP BY p.category_name;

-- (E) Correlated sub-query per row -> window function
-- ANTI-PATTERN:
SELECT f.order_id, f.sales_amount
FROM {{catalog}}.ops.fact_order_fulfillment_baseline f
WHERE f.sales_amount > (SELECT avg(x.sales_amount) FROM {{catalog}}.ops.fact_order_fulfillment_baseline x WHERE x.market = f.market)
LIMIT 100;
-- TUNED:
SELECT order_id, sales_amount FROM (
  SELECT order_id, sales_amount, avg(sales_amount) OVER (PARTITION BY market) AS market_avg
  FROM {{catalog}}.ops.fact_order_fulfillment_tuned
) WHERE sales_amount > market_avg
LIMIT 100;
