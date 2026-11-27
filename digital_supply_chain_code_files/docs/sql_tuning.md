# SQL tuning for the Supply Chain Health Check

**Goal:** Health Check reports over large Delta tables should run in **seconds rather than hours**.

## What made the difference (in order of impact)

| # | Technique | Where in the repo | Why it helps |
|---|---|---|---|
| 1 | **Pre-aggregate in gold** (`daily_fulfillment_kpis`, `cell_status_current`) | `src/pipelines/*/gold*.py` | Reports read thousands of rows instead of millions. Materialized views refresh incrementally |
| 2 | **Liquid clustering** on report filters `(order_date, market)` | `cluster_by=` in pipelines, `tuning/01_*.sql` | Data skipping prunes most files. Keys can change without a rewrite |
| 3 | **Compaction** (`OPTIMIZE`) and avoiding small files | auto in pipelines, `03_table_maintenance` | Fewer, right-sized files mean less per-file overhead |
| 4 | **Statistics** (`ANALYZE TABLE ... FOR ALL COLUMNS`) | benchmark, maintenance | Better join strategy and broadcast decisions |
| 5 | **Sargable predicates** (no functions on filter columns) | `tuning/02_*.sql` (A) | Keeps file skipping working |
| 6 | **Column pruning** (no `SELECT *`) | (B) | Delta is columnar, so read only what you need |
| 7 | **Approximate aggregates** for dashboard tiles | (C) | `approx_count_distinct` avoids a huge shuffle |
| 8 | **Broadcast small dimensions** | (D) | Avoids shuffling the fact table |
| 9 | **Window functions instead of correlated subqueries** | (E) | A single pass instead of N passes |
| 10 | **Photon + serverless SQL warehouse** | default on Free Edition | Vectorised execution, no cluster tuning needed |

## Demonstrating it
`src/notebooks/04_analytics/01_sql_tuning_benchmark.py`:
1. Inflates `gold.fact_order_fulfillment` by `scale_factor` into a **baseline** table (200 small files, no clustering).
2. Creates a **tuned** copy with `CLUSTER BY (order_date, market)`, then `OPTIMIZE` and `ANALYZE`.
3. Times 3 Health Check queries against both and stores the results in `ops.query_benchmark_results`.

At POC scale the absolute numbers are small and serverless caching adds noise. The convincing evidence is in the
**Query profile**: compare *files read* against *files pruned* and *bytes read* for each variant.

## Checklist for any slow query
1. `DESCRIBE DETAIL t`: are there too many files? Is the average file size well under 100 MB? Then OPTIMIZE or cluster.
2. Query profile: is the biggest operator a scan? Then check pruning (clustering keys and predicates). Is it a shuffle or join? Then check stats and broadcast.
3. Could the report read a gold aggregate instead of the fact table?
4. Are there skewed keys? Then use AQE skew handling (on by default), or salt the key.
5. Re-test with the cache cold (run twice and compare the first run).
