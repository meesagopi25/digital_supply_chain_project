-- =====================================================================
-- SQL tuning playbook for large Delta tables (run step by step in the SQL editor)
-- The benchmark notebook 04_analytics/01_sql_tuning_benchmark automates this.
-- =====================================================================

-- 1) Inspect the physical layout: file count & size drive scan cost
DESCRIBE DETAIL {{catalog}}.ops.fact_order_fulfillment_baseline;
DESCRIBE DETAIL {{catalog}}.ops.fact_order_fulfillment_tuned;

-- 2) Liquid clustering on the columns the Health Check filters/joins on.
--    (Replaces PARTITION BY + ZORDER; keys can change later without a rewrite.)
ALTER TABLE {{catalog}}.ops.fact_order_fulfillment_tuned CLUSTER BY (order_date, market);

-- 3) Compact small files and cluster the data
OPTIMIZE {{catalog}}.ops.fact_order_fulfillment_tuned;

-- 4) Collect statistics so the optimizer picks the right join strategy
ANALYZE TABLE {{catalog}}.ops.fact_order_fulfillment_tuned COMPUTE STATISTICS FOR ALL COLUMNS;

-- 5) Check pruning: look for "files pruned" in the query profile / plan
EXPLAIN FORMATTED
SELECT market, count(*) FROM {{catalog}}.ops.fact_order_fulfillment_tuned
WHERE order_date BETWEEN '2017-09-01' AND '2017-09-30' AND market = 'Europe'
GROUP BY market;

-- 6) Legacy alternative (for comparison / older runtimes): ZORDER on a non-clustered table
-- OPTIMIZE {{catalog}}.ops.fact_order_fulfillment_baseline ZORDER BY (order_date, market);
