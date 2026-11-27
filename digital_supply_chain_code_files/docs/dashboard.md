# Building the "Supply Chain Health Check" AI/BI dashboard

1. **Dashboards > Create dashboard**. Name it `Supply Chain Health Check`. Use the warehouse **Serverless Starter Warehouse**.
2. **Data** tab: add one dataset per query from `src/sql/health_check/03_health_check_report_queries.sql`
   (replace `{{catalog}}` with `dsc_dev`):

| Dataset | Query | Suggested visual |
|---|---|---|
| `health_check` | Q1 | Counter tiles: OTIF % 30d, Late % 30d, critical positions, red cells, and a table by market |
| `late_hotspots` | Q2 | Heatmap of region x shipping mode, coloured by late_pct |
| `otif_trend` | Q3 | Line chart of week x otif_pct, one line per market |
| `replenish_now` | Q4 | Table with conditional colour on risk_tier |
| `live_alerts` | Q5 | Bar chart of alerts by cell, stacked by severity |
| `delay_exposure` | Q6 | Table with planner_action highlighted |
| `dq` | `SELECT * FROM dsc_dev.ops.dq_expectation_results` | Bar chart of failed_records by expectation |

3. Add a global filter on `market`.
4. **Publish**. Optionally set **Schedule > every hour** (keep in mind the Free Edition quota).
5. Optional: create a **Genie space** over the gold tables so planners can ask questions in plain English.

Export the dashboard JSON (`... > Export`) to `dashboards/supply_chain_health_check.lvdash.json` in the repo
if you want it version-controlled and deployed with the bundle (`resources: dashboards:`).
