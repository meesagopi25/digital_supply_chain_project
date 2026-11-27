# Step-by-step implementation guide (Databricks Free Edition)

This guide takes you from an empty Free Edition workspace to a working supply chain lakehouse.
Follow the phases in order. Each phase lists **what you do**, **what it builds** and **how to check it worked**.

| Phase | Outcome | Approx. time |
|---|---|---|
| 0 | Laptop tools, GitHub repo, Databricks CLI | 30 min |
| 1 | Unity Catalog objects (catalog, schemas, volumes) | 10 min |
| 2 | Kaggle data in the `kaggle` volume | 20 min |
| 3 | Legacy extracts in the landing zone (on-prem to cloud simulation) | 10 min |
| 4 | Bronze / Silver / Gold pipeline (DLT) | 20 min |
| 5 | Real-time manufacturing telemetry stream | 20 min |
| 6 | Unity Catalog row and column security | 20 min |
| 7 | Health Check views, dashboard and SQL tuning | 40 min |
| 8 | Orchestration with jobs, data quality and CI/CD | 30 min |

---

## Free Edition ground rules (read first)

| Limit | What it means for this project | How the code handles it |
|---|---|---|
| **Serverless compute only.** You cannot create clusters. | Notebooks, jobs and pipelines all run on serverless. | No cluster blocks anywhere. Pipelines use `serverless: true`. |
| **One small SQL warehouse** (Serverless Starter Warehouse) | Dashboards and the SQL editor share it. | Health Check reads small, pre-aggregated gold tables. |
| **Daily compute quota.** Work stops for the day once it's used up. | Continuous streaming and big benchmarks eat into it. | The telemetry pipeline is **triggered** by default. All schedules ship **PAUSED**. The benchmark is limited by `scale_factor`. |
| **Restricted outbound internet** from serverless | The Kaggle API may not work from a notebook. | Manual upload is the main path. Synthetic generator as a fallback. |
| **Serverless Structured Streaming** only supports `availableNow` triggers | No fixed-interval triggers in notebooks | Real-time work runs in the DLT pipeline (triggered or continuous). |
| **Single user** | You can't log in as a "procurement officer" | The `security.user_entitlements` table lets you switch persona yourself. |
| **Catalog creation** may be restricted | `CREATE CATALOG dsc_dev` can fail | Set the catalog to `workspace` everywhere (see Phase 1). |

> Free Edition features change over time. If something here differs from what you see, check
> the current docs: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations

---

## Phase 0. Laptop, GitHub and CLI setup

### 0.1 Unzip the project
Unzip `digital_supply_chain.zip` into
`C:\Users\MeesalaGopi\OneDrive - EPAM\Gopi\Databricks\` so you end up with
`...\Databricks\digital_supply_chain\README.md`.

> **OneDrive tip:** OneDrive sync sometimes locks `.git` files. If git reports "permission denied"
> or "index.lock", pause OneDrive syncing while you run git commands, or keep the repo in a
> non-synced folder such as `C:\dev\digital_supply_chain`.

### 0.2 Install tools (Windows, PowerShell)
```powershell
winget install --id Git.Git -e
winget install --id Python.Python.3.11 -e
winget install --id Databricks.DatabricksCLI -e      # Databricks CLI v0.2xx+
# Optional, only for running the unit tests locally:
winget install --id Microsoft.OpenJDK.17 -e
```
Open a **new** PowerShell window and check: `git --version`, `python --version`, `databricks --version`.

### 0.3 Create the GitHub repository and push
1. On github.com create an **empty** repository named `digital_supply_chain` (no README, no .gitignore).
2. In PowerShell:
```powershell
cd "C:\Users\MeesalaGopi\OneDrive - EPAM\Gopi\Databricks\digital_supply_chain"
git init -b main
git add .
git commit -m "Initial commit: digital supply chain lakehouse POC"
git remote add origin https://github.com/<your-github-user>/digital_supply_chain.git
git push -u origin main
```
The `.gitignore` already excludes data files, `.databricks/`, virtual environments and secrets.

### 0.4 Connect the Databricks CLI to your Free Edition workspace
1. In Databricks: click your avatar, then **Settings > Developer > Access tokens > Generate new token**. Copy it.
2. In PowerShell:
```powershell
databricks configure --profile dsc
#  Databricks host: https://<your-workspace>.cloud.databricks.com   (copy it from the browser address bar)
#  Personal access token: <paste>
databricks current-user me --profile dsc
```
The token is stored in `%USERPROFILE%\.databrickscfg`, outside the repo. **Never commit it.**

### 0.5 (Optional) Link the repo as a Databricks Git folder
**Workspace > Create > Git folder**, then paste the GitHub URL. This is handy for browsing and editing code in the UI.
Deployment is done with the Asset Bundle (Phase 0.6), which is the enterprise approach.

### 0.6 Deploy the bundle
```powershell
cd "C:\Users\MeesalaGopi\OneDrive - EPAM\Gopi\Databricks\digital_supply_chain"
databricks bundle validate -t dev --profile dsc
databricks bundle deploy   -t dev --profile dsc
```
This uploads `src/` to `/Workspace/Users/<you>/.bundle/digital_supply_chain/dev/files`. It also creates
**2 pipelines** and **4 jobs**, each prefixed `[dev <your name>]`. You'll find them under **Jobs & Pipelines**.

> If you cannot create catalogs (see Phase 1), set `catalog: workspace` under `targets.dev.variables` in
> `databricks.yml` **before** deploying.

---

## Phase 1. Unity Catalog foundation

**Do:** Run the job `dsc_setup_job`, either from the UI or with:
```powershell
databricks bundle run dsc_setup_job -t dev --profile dsc
```

**It builds:**
- The catalog `dsc_dev`, with schemas `raw`, `bronze`, `silver`, `gold`, `security` and `ops`
- The volumes `raw.landing` (the landing zone) and `raw.kaggle` (for your downloads)
- Control tables `ops.extract_watermark`, `ops.telemetry_replay_state`, `ops.dq_expectation_results` and `ops.query_benchmark_results`
- Reference CSVs, copied into `landing/reference/`
- Security functions, the entitlement tables and the secured table `gold.supplier_pricing_secure` (explained in Phase 6)
- Grants. This step is allowed to fail if the groups don't exist yet.

**Check:** In Catalog Explorer you see `dsc_dev` with 6 schemas and 2 volumes.

> **If `setup_catalog` fails with "permission denied / cannot create catalog":** change the catalog to
> `workspace` in `databricks.yml`, run `bundle deploy` again and re-run the job. Everything else stays the same.

---

## Phase 2. Bring in the public Kaggle datasets

All three datasets are small enough for a POC. See [data_sources.md](data_sources.md) for licences and columns.

| Volume folder | Kaggle dataset | File(s) to upload |
|---|---|---|
| `kaggle/dataco/` | DataCo Smart Supply Chain for Big Data Analysis | `DataCoSupplyChainDataset.csv` (~95 MB, 180k order lines) |
| `kaggle/supply_chain_analysis/` | Supply Chain Analysis | `supply_chain_data.csv` (100 SKUs) |
| `kaggle/azure_pdm/` | Microsoft Azure Predictive Maintenance | `PdM_telemetry.csv`, `PdM_errors.csv`, `PdM_failures.csv`, `PdM_machines.csv` |

**Do (Option A, recommended):**
1. Sign in to kaggle.com, open each dataset page, click **Download** and unzip the files on your laptop.
2. In Databricks open **Catalog > dsc_dev > raw > Volumes > kaggle**, go into the matching folder and click **Upload to this volume**.
3. Open the notebook `src/notebooks/01_ingestion/01_download_kaggle_datasets` and run the **Validate** cell.

**Option B:** the Kaggle API, with credentials in a secret scope. The steps are in the notebook header.
**Option C:** no Kaggle at all. Run `01_ingestion/00_generate_synthetic_sources`, which creates the same file names and columns.

**Check:** The Validate cell shows all 6 files as `present = true`.

---

## Phase 3. On-prem legacy systems to cloud landing zone (ELT extract)

**Story:** The legacy ERP, CRM, 3PL and supplier portal each drop periodic extracts. We simulate them by cutting the Kaggle
files into **monthly business batches**. Each batch is written with the legacy column names into
`raw.landing/<feed>/batch_YYYY_MM/`. A watermark in `ops.extract_watermark` makes every run incremental,
just like a nightly feed.

**Do:** Run `src/notebooks/01_ingestion/02_legacy_extract_simulator`, starting with `months_per_run = 3`.

**It builds:**

| Feed | Format | Simulates | Special behaviour |
|---|---|---|---|
| `erp_orders` | CSV | ERP order lines | 0.2% corrupted rows (negative qty) so you can see quarantine |
| `erp_products` | CSV | ERP product master | full snapshot each batch |
| `erp_customers_cdc` | CSV | CRM change feed | new customers plus a few segment changes, which feed SCD2 |
| `logistics_shipments` | CSV | 3PL shipment records | one per order |
| `vmi_inventory` | JSON | supplier VMI portal | daily snapshot per SKU, product types relabelled laptops / desktops / servers |
| `supplier_pricing` | CSV | contract price lists | full list first, then about 10% price changes per batch, which feed SCD2 |

**Check:** `SELECT * FROM dsc_dev.ops.extract_watermark` shows `last_batch_month`, and the landing folders contain `batch_*` directories.

---

## Phase 4. Medallion pipeline: Bronze / Silver / Gold (Delta Live Tables)

**Do:** Open **Jobs & Pipelines > [dev] dsc_supply_chain_pipeline > Start**. The first run takes about 5 to 8 minutes because serverless needs to start.

**What happens** (code in `src/pipelines/supply_chain/`):

| Layer | Tables | Techniques |
|---|---|---|
| Bronze | `erp_orders_raw`, `erp_customers_cdc_raw`, `erp_products_raw`, `logistics_shipments_raw`, `vmi_inventory_raw`, `supplier_pricing_raw` | Auto Loader (`cloudFiles`), schema-on-read with all strings, `_rescued_data`, lineage columns, Change Data Feed |
| Silver | `orders`, `orders_quarantine`, `customers_scd2`, `products`, `shipments`, `vmi_inventory`, `supplier_pricing_history`, `supplier_pricing_current` | `expect_all_or_drop` expectations, a quarantine table, **AUTO CDC** (`apply_changes`) using SCD1 and SCD2, liquid clustering |
| Gold | `fact_order_fulfillment`, `daily_fulfillment_kpis`, `vmi_inventory_health`, `dim_customer`, `dim_product`, `dim_supplier` | Materialized views, liquid clustering on the report filters |

**Check:**
- The pipeline graph shows all tables in green. Click `silver.orders` and look at the **Data quality** tab: `positive_quantity` shows dropped records.
- `SELECT count(*) FROM dsc_dev.silver.orders_quarantine` is greater than 0.
- `SELECT * FROM dsc_dev.silver.customers_scd2 WHERE customer_id IN (SELECT customer_id FROM dsc_dev.silver.customers_scd2 GROUP BY 1 HAVING count(*) > 1)` shows history rows (`__START_AT`, `__END_AT`). These appear after the 2nd batch of months.

**Incremental proof:** Run the extract simulator again, which loads 3 more months, then click **Start** again.
Only the new files are processed. Check the "rows written" numbers in the pipeline event log.

---

## Phase 5. Real-time manufacturing telemetry (hardware delays shown to demand planning)

**Story:** 100 machines in 10 manufacturing cells send telemetry. A slow cycle, an error or a failure is a
**hardware delay**. It must reach the demand-planning team within seconds.

**Do (live demo):**
1. Open **[dev] dsc_telemetry_pipeline > Settings** and switch the **Pipeline mode** to **Continuous**, then **Start**.
   (Or set `telemetry_continuous: true` in `databricks.yml` and redeploy.)
2. While it runs, open `src/notebooks/02_streaming/01_telemetry_replay_simulator` and run it with `num_batches=5`.
3. Open `02_streaming/02_demand_planning_live_monitor`. Re-run the cells and watch `cell_delay_alerts` grow.
   `detection_latency_sec` shows the seconds from file arrival to alert.
4. **Stop the continuous pipeline when you're done**, because it uses quota. Then switch it back to Triggered.

**Do (cheap, scheduled):** The job `dsc_telemetry_stream_job` replays a few batches and then triggers the pipeline.
Un-pause it only for short periods.

**What happens** (code in `src/pipelines/telemetry/telemetry_pipeline.py`):
`bronze.mfg_telemetry_raw`, then `silver.mfg_telemetry` (watermark dedupe, stream-static join to the cell reference, delay classification),
then `gold.cell_delay_alerts` (streaming), `gold.cell_health_5min` (5-minute windows) and `gold.cell_status_current` (red / amber / green status per cell).

**Check:** `SELECT cell_id, cell_status, delay_pct FROM dsc_dev.gold.cell_status_current` returns 10 cells.

Moving to a real broker such as Kafka or Event Hubs is a one-function change. See [streaming.md](streaming.md).

---

## Phase 6. Fine-grained security with Unity Catalog (row and column level)

**Requirement:** Supplier pricing must be visible only to authorised procurement officers. Regional
procurement officers see only the suppliers their region owns.

**What Phase 1 already created** (`src/sql/security/`):
- `security.fn_supplier_row_filter(region)` is a **row filter**. Procurement officers see their region (or `ALL`). Planners, analysts and engineers see every supplier row. Anyone else sees none.
- `security.fn_mask_price(...)` and `fn_mask_text(...)` are **column masks**. Prices, costs and the contract tier are hidden from everyone except procurement.
- `gold.supplier_pricing_secure` has the row filter and 5 column masks attached. It is refreshed by `03_operations/01_publish_secure_pricing`.
- `gold.v_supplier_pricing_dynamic` is the dynamic-view version, for comparison.

**Do:**
1. Run `03_operations/01_publish_secure_pricing` to fill the secure table. (The daily job does this automatically.)
2. Run `04_analytics/02_security_demo`. It switches **your own** entitlement through 4 personas and shows how the
   visible rows and prices change.
3. (Optional, shows the real-world setup) Under **Settings > Identity and access > Groups**, create the groups `dsc_procurement_officers`,
   `dsc_demand_planners`, `dsc_supply_chain_analysts` and `dsc_data_engineers`. Then re-run the `security_grants` task.
   Group membership is checked by `is_account_group_member()` in the same functions.

**Check:** As `DEMAND_PLANNER`, `unit_price` is NULL and `contract_tier` reads `***REDACTED***`. As `PROCUREMENT_OFFICER / APJ` you see real prices
for APJ suppliers only. Details are in [security.md](security.md).

---

## Phase 7. Health Check reporting and SQL tuning

### 7.1 Health Check views
Run the job task `health_check_views`, or run `03_operations/00_run_sql_files` with `sql_folder = health_check`
and `files = 01_vw_supply_chain_health_check.sql,02_vw_cell_delay_demand_impact.sql`.
This needs both pipelines to have run at least once.

### 7.2 Dashboard
Build the AI/BI dashboard **Supply Chain Health Check** using [dashboard.md](dashboard.md). It takes about 15 minutes and is all clicks.
The queries are in `src/sql/health_check/03_health_check_report_queries.sql`.

### 7.3 Tuning ("hours to seconds")
1. Run the job `dsc_sql_tuning_benchmark_job`, or run the notebook `04_analytics/01_sql_tuning_benchmark` with `scale_factor = 10`.
2. Compare baseline and tuned timings in `ops.query_benchmark_results`. Open the **Query profile** and compare *files read* with *files pruned*.
3. Work through `src/sql/tuning/02_query_rewrite_patterns.sql` in the SQL editor (replace `{{catalog}}`).
   It covers non-sargable predicates, `SELECT *`, `approx_count_distinct`, broadcast hints and correlated subqueries.

The reasoning behind each technique is in [sql_tuning.md](sql_tuning.md).

---

## Phase 8. Orchestration, data quality and CI/CD

### 8.1 Jobs (defined in `resources/jobs.yml`)
| Job | Tasks | Schedule (paused) |
|---|---|---|
| `dsc_setup_job` | catalog, then reference data, then security objects, then grants | manual |
| `dsc_daily_elt_job` | extract, then the supply chain pipeline and telemetry pipeline, then secure publish, health-check views, dynamic view, DQ report, maintenance | daily at 06:00 UTC |
| `dsc_telemetry_stream_job` | replay telemetry, then the telemetry pipeline | every 15 min |
| `dsc_sql_tuning_benchmark_job` | benchmark | manual |

Run `dsc_daily_elt_job` once by hand: `databricks bundle run dsc_daily_elt_job -t dev --profile dsc`.

> The `telemetry_pipeline` task needs the pipeline in **triggered** mode. Switch it back after a continuous demo.

### 8.2 Data quality monitoring
`03_operations/02_data_quality_report` reads the expectation metrics from both pipelines' event logs into
`ops.dq_expectation_results`. It also lists the quarantined rows. Add it to the dashboard as a "DQ" page.

### 8.3 CI/CD with GitHub Actions (`.github/workflows/`)
- `ci.yml` runs on every push and PR. It runs ruff lint and the **pytest** suite on local Spark (33 tests: transformations,
  SQL files, pipeline definitions, an end-to-end flow on synthetic data). If the repository secrets are set, it also runs `databricks bundle validate`.
- `deploy.yml` is a manual "Run workflow" button that deploys the bundle to `dev`.
  It needs the repo secrets `DATABRICKS_HOST` and `DATABRICKS_TOKEN` (**Settings > Secrets and variables > Actions**).

### 8.4 Day-2 operations
See [runbook.md](runbook.md) for re-processing, full refreshes, resetting the simulators and troubleshooting.

---

## Clean-up (to save Free Edition quota)
- Stop any continuous pipeline.
- Keep all job schedules paused.
- To remove everything: `databricks bundle destroy -t dev --profile dsc`, then `DROP CATALOG dsc_dev CASCADE`.
