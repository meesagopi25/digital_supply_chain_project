# Technical architecture

![Architecture](diagrams/architecture.png)

Source: [`diagrams/architecture.mmd`](diagrams/architecture.mmd) is Mermaid and renders natively on GitHub. There is also an [SVG](diagrams/architecture.svg).
To re-render the PNG/SVG after editing: `npx -p @mermaid-js/mermaid-cli mmdc -i docs/diagrams/architecture.mmd -o docs/diagrams/architecture.png -s 2`.

```mermaid
flowchart LR
  A[On-prem legacy ERP / CRM / 3PL<br/>Supplier VMI portal] -->|monthly extracts<br/>CSV / JSON| L[(UC Volume<br/>raw.landing)]
  M[Manufacturing cells<br/>IoT telemetry] -->|JSON events| L
  L -->|Auto Loader| B[Bronze]
  B -->|expectations, AUTO CDC| S[Silver]
  S -->|materialized views| G[Gold]
  S -->|restricted| SP[gold.supplier_pricing_secure<br/>row filter + column masks]
  G --> H[Health Check views and dashboard]
  G --> D[Demand planning]
  SP --> P[Procurement officers]
```

## Layers and responsibilities

| Layer | Storage | Owner | Contents | Rules |
|---|---|---|---|---|
| Landing | UC Volume `raw.landing` | Ingestion notebooks | Files exactly as the source system delivers them | Immutable, one folder per batch |
| Bronze | Delta streaming tables | `dsc_supply_chain_pipeline`, `dsc_telemetry_pipeline` | Raw records, all STRING columns, `_rescued_data`, `_source_file`, `_ingest_ts` | Append only, no business logic |
| Silver | Delta streaming tables (AUTO CDC) | Pipelines | Typed, validated, de-duplicated entities with SCD1/SCD2 history | Expectations drop bad rows into quarantine |
| Gold | Materialized views / streaming tables | Pipelines | Star schema facts and dimensions, KPIs, alerts | Liquid clustering on report filters |
| Secure gold | Managed Delta table | Publish job | Supplier pricing with row filter and column masks | Only consumer entry point for prices |
| Security | UC functions + tables | Platform admin | Row filter and mask UDFs, entitlements | Change via PR only |
| Ops | Delta tables | Jobs | Watermarks, replay state, DQ results, benchmarks | n/a |

## Key design decisions

| # | Decision | Why |
|---|---|---|
| 1 | **Lakeflow Declarative Pipelines (DLT)** for all medallion processing | Declarative dependencies, built-in expectations, AUTO CDC, automatic table maintenance, serverless on Free Edition |
| 2 | **Auto Loader with all-string bronze** | Legacy extracts change without warning. Strings plus `_rescued_data` mean nothing is lost and typing happens in silver |
| 3 | **Unity Catalog volumes** as the landing zone | Governed file storage, which replaces a separate ADLS container in the POC |
| 4 | **AUTO CDC (`apply_changes`)**: SCD1 for transactions, SCD2 for customers and prices | Replayed extracts are idempotent, and price history is auditable |
| 5 | **Shared `dsc` Python package** imported by pipelines and notebooks | Business logic is unit tested locally (pytest + local Spark) |
| 6 | **Liquid clustering** instead of partitioning + ZORDER | Better for small/medium tables, and keys can change without a rewrite |
| 7 | **Row filters + column masks** on a published secure table, plus a dynamic-view alternative | Policies live with the data, and BI tools need no special logic |
| 8 | **Entitlement mapping table** next to account groups | Demonstrable on single-user Free Edition. Scales to region-based rules in production |
| 9 | **Databricks Asset Bundles** for jobs and pipelines | Infrastructure as code, reviewable in PRs, same definition for dev and prod |
| 10 | **Simulators** (legacy extract, telemetry replay) | Reproduce the on-prem and IoT behaviour using public data only |

## Mapping to the real (Azure) production design

| POC (Free Edition) | Production equivalent |
|---|---|
| UC Volume `raw.landing` | ADLS Gen2 external location + UC external volume |
| Legacy extract simulator | Self-hosted integration runtime / Lakeflow Connect / ADF copy from on-prem SQL Server and Oracle |
| Telemetry replay to JSON files | Azure IoT Hub / Event Hubs (Kafka endpoint) read with `spark.readStream.format("kafka")` |
| `user_entitlements` table | Entra ID groups synced via SCIM to account groups |
| Manual `bundle deploy` / GitHub Action | Multi-stage release pipeline (dev, test, prod) with service principals |
