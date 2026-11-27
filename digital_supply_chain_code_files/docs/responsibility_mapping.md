# Responsibilities to implementation map

| Responsibility | Where it is implemented | How to demonstrate |
|---|---|---|
| Technical bridge between Global Operations and IT, translating supply chain problems into data requirements | `docs/data_model.md` (KPI definitions), `docs/requirements_traceability.md` | Walk through a business question, then the KPI, then the gold table, then the dashboard tile |
| End-to-end ELT/ETL with Spark and Databricks ingestion pipelines, from on-prem legacy systems to the cloud | `01_ingestion/02_legacy_extract_simulator.py`, `src/pipelines/supply_chain/bronze.py` (Auto Loader), `resources/jobs.yml` | Run the extract, then the pipeline. Incremental re-runs process only new files |
| Real-time telemetry streaming from manufacturing cells, so hardware delays are immediately visible to demand planning | `src/pipelines/telemetry/telemetry_pipeline.py`, `02_streaming/*` | Continuous pipeline plus the replay simulator. Watch `cell_delay_alerts` and `detection_latency_sec` |
| Bronze/Silver/Gold medallion architecture | `src/pipelines/supply_chain/{bronze,silver,gold}.py`, `docs/architecture.md` | Pipeline graph, expectations, quarantine, SCD2 history |
| Tuning complex SQL on large Delta tables so Health Check reports run in seconds | `src/sql/tuning/*`, `04_analytics/01_sql_tuning_benchmark.py`, gold KPI views | Benchmark table plus query profile pruning |
| Column- and row-level security with Unity Catalog for supplier pricing | `src/sql/security/*`, `03_operations/01_publish_secure_pricing.py`, `04_analytics/02_security_demo.py` | Switch personas and watch rows and prices appear and disappear |
