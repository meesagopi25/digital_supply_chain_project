# Digital Supply Chain Lakehouse (Databricks POC)

A unified, cloud-native **Databricks Lakehouse** for an end-to-end computer-manufacturing supply chain.
It brings together **supplier VMI inventory**, **manufacturing cell telemetry**, **global logistics** and
**direct customer orders**. It is built to run on **Databricks Free Edition** using only public Kaggle data.

![Architecture](docs/diagrams/architecture.png)

## What it demonstrates

| Capability | Implementation |
|---|---|
| On-prem legacy systems to cloud ELT | Legacy extract simulator (monthly batches + watermark), then UC Volume, then **Auto Loader** |
| Medallion architecture | **Lakeflow Declarative Pipelines (Delta Live Tables)**: Bronze, Silver, Gold |
| Data quality | Expectations, quarantine table, DQ trend from the pipeline event log |
| Change history | AUTO CDC (`apply_changes`): SCD1 and **SCD2** (customers, supplier prices) |
| Real-time streaming | Manufacturing telemetry, delay classification, alerts for demand planning |
| Fast Health Check reporting | Gold KPI views, **liquid clustering**, OPTIMIZE/ANALYZE, query-rewrite playbook, benchmark |
| Fine-grained security | Unity Catalog **row filters + column masks** on supplier pricing, plus a dynamic-view alternative |
| Enterprise delivery | **Databricks Asset Bundle** (jobs + pipelines as code), GitHub Actions CI, unit tests on local Spark |

## Repository layout

```
digital_supply_chain/
├── databricks.yml                  # Asset Bundle: variables + dev/prod targets
├── resources/
│   ├── pipelines.yml               # 2 serverless DLT pipelines
│   └── jobs.yml                    # setup, daily ELT, telemetry stream, SQL benchmark jobs
├── src/
│   ├── dsc/                        # shared, unit-tested PySpark library
│   │   ├── common/                 # config (names/paths), utils, DQ rules, SQL runner
│   │   ├── transformations/        # orders, logistics, inventory, telemetry, KPIs
│   │   └── simulation/             # legacy extract + telemetry replay + synthetic data
│   ├── pipelines/
│   │   ├── supply_chain/           # bronze.py, silver.py, gold.py
│   │   └── telemetry/              # streaming telemetry pipeline
│   ├── notebooks/
│   │   ├── 00_setup/               # catalog/schemas/volumes, reference data
│   │   ├── 01_ingestion/           # Kaggle download, synthetic fallback, legacy extract simulator
│   │   ├── 02_streaming/           # telemetry replay, live monitor, Structured Streaming reference
│   │   ├── 03_operations/          # SQL runner, secure publish, DQ report, maintenance
│   │   └── 04_analytics/           # SQL tuning benchmark, security demo
│   └── sql/
│       ├── setup/                  # ops control tables
│       ├── security/               # entitlements, row filter / mask UDFs, secure table, grants
│       ├── health_check/           # Health Check views + report queries
│       └── tuning/                 # liquid clustering / stats / rewrite patterns
├── data/reference/                 # small seed CSVs (cell map, product lines, supplier regions)
├── tests/unit/                     # pytest on local Spark (33 tests)
├── docs/                           # architecture, guide, data model, security, tuning, runbook
└── .github/workflows/              # CI (lint + tests + bundle validate), manual deploy
```

## Quick start

1. Read **[docs/implementation_guide.md](docs/implementation_guide.md)**. It's the full step-by-step for Free Edition.
2. `databricks bundle deploy -t dev --profile <profile>`
3. Run `dsc_setup_job`, upload the Kaggle files (or run the synthetic generator), then run `dsc_daily_elt_job`.
4. Run the telemetry replay with the telemetry pipeline running, then open the live monitor notebook.
5. Run the security demo and the SQL tuning benchmark.

## Documentation

| Doc | Content |
|---|---|
| [implementation_guide.md](docs/implementation_guide.md) | Phase-by-phase build on Databricks Free Edition |
| [architecture.md](docs/architecture.md) | Diagram, layers, design decisions, production mapping |
| [data_sources.md](docs/data_sources.md) | Kaggle datasets, how they are linked, synthetic fallback |
| [data_model.md](docs/data_model.md) | Lineage, table catalogue, KPI definitions |
| [streaming.md](docs/streaming.md) | Telemetry design, Kafka/Event Hubs switch, alerting |
| [security.md](docs/security.md) | Access matrix, row filters, column masks, dynamic views |
| [sql_tuning.md](docs/sql_tuning.md) | Health Check tuning techniques and benchmark |
| [dashboard.md](docs/dashboard.md) | Building the AI/BI Health Check dashboard |
| [runbook.md](docs/runbook.md) | Operations and troubleshooting |
| [requirements_traceability.md](docs/requirements_traceability.md) | Business problem to technical requirement |
| [responsibility_mapping.md](docs/responsibility_mapping.md) | Each responsibility mapped to code and a demo |

## Local development

```powershell
python -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt     # needs Java 17 for local Spark
ruff check src tests
pytest
```

## Data and licensing
The datasets are **not** stored in this repo. They are public Kaggle datasets that you download yourself (see
[data_sources.md](docs/data_sources.md)) and keep subject to their own licences. Company and product names in the
docs describe the business scenario only. All data is public or synthetic.
