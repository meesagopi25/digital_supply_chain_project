# Operations runbook

| Situation | Action |
|---|---|
| Run the whole flow once | `databricks bundle run dsc_daily_elt_job -t dev --profile dsc` |
| Load more history | Re-run `01_ingestion/02_legacy_extract_simulator` (each run adds `months_per_run` months) |
| Start the extracts from scratch | Simulator with `reset_watermark=true`. Delete `landing/<feed>/batch_*` folders. Run the pipeline **Full refresh all** |
| Restart the telemetry replay | `DELETE FROM dsc_dev.ops.telemetry_replay_state` |
| A pipeline fails with "table not found" in the gold health-check views | Run both pipelines at least once before `health_check_views` |
| `pipeline_task` fails: "pipeline is continuous" | Switch the telemetry pipeline back to **Triggered** |
| Schema change in a source file | New columns land in `_rescued_data` (bronze). Add them to the silver transformation, then deploy |
| Re-process one table | Pipeline UI > select the table > **Full refresh selection** |
| Too many dropped rows | `03_operations/02_data_quality_report` > inspect `silver.orders_quarantine` |
| Pricing rows are invisible to me | Your entitlement row is missing. Run the last cell of `04_analytics/02_security_demo` (DATA_ENGINEER) |
| Free Edition quota exhausted | Wait for the daily reset. Keep schedules paused and pipelines triggered |
| `CREATE CATALOG` not allowed | Use `catalog: workspace` in `databricks.yml` and the notebook widgets |
| Git "index.lock" / permission errors in OneDrive | Pause OneDrive sync, or move the repo to a non-synced folder |

## Environments
`databricks.yml` defines `dev` (default, development mode: resources prefixed and schedules paused) and `prod`
(production mode, catalog `dsc_prod`). Promote with `databricks bundle deploy -t prod`, ideally from CI using a service principal.
