# Code walkthrough

This document explains the code in every notebook and code file in the repository: what each file does, what it reads and
writes, how the key code works, and why it was written that way. Read it next to the code. File paths are relative to the
repo root.

**Contents**

1. [How the pieces fit together](#1-how-the-pieces-fit-together)
2. [Project configuration files](#2-project-configuration-files)
3. [Shared library `src/dsc/`](#3-shared-library-srcdsc)
4. [Pipelines `src/pipelines/` (Delta Live Tables)](#4-pipelines-srcpipelines-delta-live-tables)
5. [Notebooks `src/notebooks/`](#5-notebooks-srcnotebooks)
6. [SQL scripts `src/sql/`](#6-sql-scripts-srcsql)
7. [Jobs and pipeline definitions `resources/`](#7-jobs-and-pipeline-definitions-resources)
8. [Reference data `data/reference/`](#8-reference-data-datareference)
9. [Tests `tests/`](#9-tests-tests)
10. [CI/CD `.github/`](#10-cicd-github)
11. [Patterns used everywhere](#11-patterns-used-everywhere)

---

## 1. How the pieces fit together

```
Kaggle CSVs (raw.kaggle volume)
   │
   ├─ 01_ingestion/02_legacy_extract_simulator ──► raw.landing/<feed>/batch_YYYY_MM/   (CSV / JSON)
   └─ 02_streaming/01_telemetry_replay_simulator ─► raw.landing/mfg_telemetry/batch_*/ (JSON)
                                                     │
            pipelines/supply_chain/bronze → silver → gold        pipelines/telemetry/telemetry_pipeline
                                                     │
   03_operations/01_publish_secure_pricing ──► gold.supplier_pricing_secure (row filter + masks)
   03_operations/00_run_sql_files (health_check) ──► gold.vw_* views ──► dashboard / planners
   03_operations/02_data_quality_report, 03_table_maintenance ──► ops.*
```

The code has three tiers:

| Tier | Folder | Role |
|---|---|---|
| Library | `src/dsc/` | All business logic as plain PySpark functions. No Databricks-only APIs, so it runs in pytest on a laptop |
| Entry points | `src/pipelines/`, `src/notebooks/` | Thin wrappers. They read inputs, call library functions, and write outputs |
| Orchestration | `databricks.yml`, `resources/*.yml` | Declares the pipelines and jobs that run the entry points |

Pipelines and notebooks find the library by adding `src/` to `sys.path`:

- **Pipelines** get the path from the `dsc.src_path` pipeline setting (set in `resources/pipelines.yml` to `${workspace.file_path}/src`).
- **Notebooks** compute it from their own location. Serverless notebooks run with the notebook's folder as the working directory, so `src/` is two levels up:

```python
SRC = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if SRC not in sys.path:
    sys.path.insert(0, SRC)
```

---

## 2. Project configuration files

| File | What it does |
|---|---|
| `databricks.yml` | The Asset Bundle root. Names the bundle, includes `resources/*.yml`, declares variables (`catalog`, `telemetry_continuous`) and the `dev` / `prod` targets. `dev` uses `mode: development`, which prefixes resource names with `[dev <user>]` and pauses schedules. No host or token is stored here. The CLI profile supplies them |
| `pyproject.toml` | Project metadata, pytest settings (`testpaths = ["tests"]`) and ruff lint rules. Notebooks are excluded from lint because they use Databricks globals (`dbutils`, `display`, `spark`) |
| `requirements-dev.txt` | Packages for local development and CI only: pyspark 4.0.1, pandas, numpy, pyarrow, pytest, ruff. Databricks serverless already has these |
| `.gitignore` | Keeps data files (`*.csv` except `data/reference/`), secrets (`.env`, `kaggle.json`, `.databrickscfg`), bundle state (`.databricks/`) and Python caches out of git |
| `.gitattributes`, `.editorconfig` | Consistent LF line endings and indentation, which matters when editing on Windows |
| `.vscode/extensions.json` | Recommends the Databricks, Python, ruff and YAML extensions for VS Code |
| `CONTRIBUTING.md` | Branching, testing and naming conventions |
| `.github/pull_request_template.md` | PR checklist (tests, bundle validate, docs, no secrets) |

---

## 3. Shared library `src/dsc/`

### 3.1 `dsc/__init__.py` and the `__init__.py` files
These mark the folders as Python packages so `from dsc.common import config` works. The top one also holds `__version__`.

### 3.2 `dsc/common/config.py`: naming conventions
This is the **single source of truth for every physical name**. Nothing else hard-codes a schema, volume or folder.

- Constants for schemas (`raw`, `bronze`, `silver`, `gold`, `security`, `ops`), volumes (`landing`, `kaggle`), landing feeds (`erp_orders`, `vmi_inventory`, `mfg_telemetry` and so on) and the Kaggle file names.
- `LakehousePaths(catalog)` is a frozen dataclass that turns names into paths for one catalog:

```python
P = LakehousePaths("dsc_dev")
P.landing("erp_orders")   # /Volumes/dsc_dev/raw/landing/erp_orders
P.kaggle("dataco/DataCoSupplyChainDataset.csv")
P.silver("orders")        # dsc_dev.silver.orders
```

To switch environments you change only the catalog. The same code then writes to `dsc_dev`, `dsc_prod` or `workspace`.

### 3.3 `dsc/common/utils.py`: generic DataFrame helpers

| Function | What it does | Why |
|---|---|---|
| `to_snake_case(name)` | `"Days for shipping (real)"` becomes `"days_for_shipping_real"` using a regex that replaces non-alphanumerics with `_` | Legacy and Kaggle headers have spaces and brackets, which Delta doesn't allow without column mapping |
| `normalize_columns(df)` | Renames every column to snake_case. Leaves columns that start with `_` (audit columns) untouched | Used by every bronze table |
| `try_cast(column, type)` | Returns `try_cast(col AS type)` as a Column | Serverless runs in ANSI mode, where a normal `cast("int")` on `"abc"` **throws**. `try_cast` returns NULL, and the expectations then catch it |
| `parse_ts(column, fmt)` | `try_to_timestamp(col, fmt)` | Same reason, for dates like `1/31/2018 22:56` |
| `add_audit_columns(df)` | Adds `_ingest_ts = current_timestamp()` and `_source_file = _metadata.file_path` | Lineage: every bronze row records which file it came from and when. `_metadata` is a hidden Auto Loader column, so this must run **before** any `select` |
| `all_rules(rules)` | Joins a dict of SQL predicates into `(r1) AND (r2) ...` | Builds one filter from the DQ rules |
| `quarantine_predicate(rules)` | `NOT coalesce(all_rules, false)` | The exact inverse of the expectations. The `coalesce` makes a NULL result count as a failure, so no row slips through both filters |
| `require_columns(df, cols)` | Raises if columns are missing | Defensive helper for new feeds |

### 3.4 `dsc/common/quality.py`: data-quality rules
One dict per silver entity, mapping rule name to SQL predicate, for example:

```python
ORDER_RULES = {
    "valid_order_item_id": "order_item_id IS NOT NULL",
    "positive_quantity": "quantity > 0",
    ...
}
```

The same dicts feed three places: `@dlt.expect_all_or_drop(...)` in the pipelines, the quarantine table filter, and the unit tests.
The rule names appear in the pipeline UI's **Data quality** tab and in the event log. `TELEMETRY_WARN_RULES` is used with
`@dlt.expect_all`, which records failures but keeps the rows. It flags telemetry from a cell that isn't in the reference map.

### 3.5 `dsc/common/sql_runner.py`: running the `.sql` files
The SQL in `src/sql/` uses a `{{catalog}}` placeholder. This module runs those files from a notebook or job.

| Function | What it does |
|---|---|
| `render(sql, params)` | Replaces `{{key}}` with values, then raises if any placeholder is left. This catches typos before Spark sees them |
| `strip_comments(sql)` | Drops lines that start with `--` |
| `split_statements(sql)` | Splits on a `;` at the end of a line. `spark.sql()` runs one statement at a time |
| `load_statements(path, params)` | Read, render, then split |
| `run_sql_file(spark, path, params, continue_on_error)` | Runs each statement and returns a log of `OK` / `FAILED: ...`. With `continue_on_error=True` it carries on past failures (used for grants when groups don't exist) |

### 3.6 `dsc/transformations/orders.py`: orders, customers, products (silver)
Input is a bronze DataFrame whose columns are all strings with snake_case names. Output is typed silver columns.

- Constants: `ERP_TS_FORMAT = "M/d/yyyy H:mm"` (DataCo's date format), `EXTRACT_TS_FORMAT`, and `MONEY = "DECIMAL(18,2)"`. Money uses DECIMAL, not DOUBLE, to avoid rounding errors.
- `silver_orders(df)` renames the legacy names to business names (`order_item_cardprod_id` becomes `product_id`, `order_item_total` becomes `sales_amount`), types every column with `try_cast` / `parse_ts`, derives `order_date` from `order_ts`, trims and upper-cases codes, and keeps `extract_ts`, `_source_file` and `_ingest_ts`. `extract_ts` later decides which version of a row wins in CDC.
- `silver_customers(df)` does the same for customer columns and adds `cdc_op` (defaults to `UPSERT`) and `change_ts`, the sequencing column for SCD2.
- `silver_products(df)` types the product master.

### 3.7 `dsc/transformations/logistics.py`: shipments (silver)
`silver_shipments(df)` types the 3PL fields and derives two key measures:

```python
(actual - scheduled).alias("ship_delay_days")
(actual > scheduled).alias("is_late")
```

These drive the OTIF and late-percentage KPIs. It reuses the timestamp formats from `orders.py` so the two stay consistent.

### 3.8 `dsc/transformations/inventory.py`: VMI and supplier pricing

| Function | What it does |
|---|---|
| `silver_vmi_inventory(df)` | Types the supplier portal snapshot: quantities to INT, `snapshot_date` to DATE, `vmi_managed` to BOOLEAN |
| `silver_supplier_pricing(df)` | Types the price list. Prices and costs become DECIMAL(18,2) |
| `latest_snapshot(inv)` | Uses `row_number()` over `(sku, supplier_name)` ordered by `snapshot_date desc` and keeps row 1. Gives the current position per SKU and supplier |
| `daily_demand_by_sku(fact, lookback_days=30)` | Average daily units per SKU over the last 30 days. "Today" is the **latest order date in the data**, not `current_date()`, because the Kaggle history ends in 2018 |
| `inventory_health(latest_inv, demand)` | Left-joins demand, then computes `available_qty = on hand + in transit`, `days_of_supply = available / avg daily demand`, a `risk_tier` and `replenish_now` |

The risk tier is evaluated top-down. The first match wins:

```python
F.when(stock_on_hand <= safety_stock, "CRITICAL")
 .when(days_of_supply < lead_time_days, "CRITICAL")   # will run out before the supplier can refill
 .when(stock_on_hand <= reorder_point, "AT_RISK")
 .otherwise("HEALTHY")
```

### 3.9 `dsc/transformations/telemetry.py`: manufacturing telemetry

| Function | What it does |
|---|---|
| `silver_telemetry(df)` | Types the raw device payload. `machine_status` defaults to `RUNNING`, and an empty `error_code` becomes NULL |
| `enrich_with_cell_reference(telemetry, cell_ref)` | A stream-static join to the cell reference table, wrapped in `broadcast()` (10 rows). Adds `plant_id`, `plant_region`, `product_line` and `target_cycle_time_sec` |
| `classify_delay(df)` | The core "hardware delay" logic, explained below |
| `cell_window_health(df, window)` | Groups by `window(event_ts, "5 minutes")` and cell. Counts readings, delay events and down events, and sums units. Works for both batch and streaming inputs |

`classify_delay` computes `cycle_ratio = cycle_time / target`, then:

| Condition (first match wins) | `delay_reason` | `severity` |
|---|---|---|
| `machine_status = DOWN` | `MACHINE_DOWN` | CRITICAL |
| an `error_code` is present | `ERROR_<code>` | HIGH |
| `cycle_ratio > 1.25` | `SLOW_CYCLE` | HIGH if the ratio is above 1.5, otherwise MEDIUM |
| `machine_status = DEGRADED` | `DEGRADED` | MEDIUM |

`is_delay` is true whenever a reason exists. `delay_seconds` is the time lost against the target, never negative.
The thresholds are module constants (`SLOW_CYCLE_FACTOR`, `SEVERE_CYCLE_FACTOR`), so the business can tune them in one place.

### 3.10 `dsc/transformations/kpis.py`: gold business logic

- `fact_order_fulfillment(orders, shipments, products)` left-joins shipments on `order_id` and products on `product_id`. It adds `sku` (via the mapping rule), `is_cancelled` (status `CANCELED` or `SUSPECTED_FRAUD`) and `is_on_time_in_full`, then selects the final column list. Left joins mean an order with no shipment yet is still counted. A missing `is_late` is treated as late, which is the conservative choice.
- `daily_fulfillment_kpis(fact)` excludes cancelled lines and groups by `order_date`, `market` and `shipping_mode`. It computes distinct orders, units, revenue, profit, `otif_pct`, `late_pct` and `avg_delay_days`. Averaging a boolean cast to int gives a rate, which is then multiplied by 100.

### 3.11 `dsc/simulation/mappings.py`: linking the Kaggle datasets
The three datasets were never designed to join. This file holds the deterministic rules, each with a Python version and a Spark Column version that tests prove agree:

- `sku_for_product(id)` returns `SKU{id % 100}` (the VMI dataset has SKU0 to SKU99).
- `cell_for_machine(id)` puts 10 machines in each cell: machine 1 to 10 is `CELL-01`, 11 to 20 is `CELL-02`, and so on.
- `PRODUCT_TYPE_MAP` and `product_line_col()` relabel the Kaggle product types as laptops, desktops and servers. The column version builds a chained `F.when(...)` from the dict.

### 3.12 `dsc/simulation/legacy_extract.py`: on-prem extract logic
This turns the one-off DataCo dump into the batches a legacy system would deliver.

| Function | What it does |
|---|---|
| `read_dataco(spark, path)` | Reads the CSV with `encoding=ISO-8859-1` (the Kaggle file is latin-1) and everything as strings. Adds `_batch_month = trunc(order_ts, "MM")` |
| `batch_months(dataco)` | The sorted list of months in the data |
| `order_extract(month_df, extract_ts, bad_record_pct)` | Selects `ORDER_COLUMNS` with the **original legacy headers** and stamps `EXTRACT_TS`. When `bad_record_pct > 0` it sets the quantity to `-1` on a random sample so the expectations and quarantine have something to catch |
| `shipment_extract` | One row per order (`dropDuplicates(["Order Id"])`) |
| `product_extract` | Distinct products seen up to this month (a full snapshot) |
| `customer_cdc_extract(dataco, month, ...)` | New customers whose first order is this month, as `UPSERT`. Also picks about 2% of earlier customers and rotates their segment (Consumer to Corporate and so on). This creates real changes for SCD2. Email and password are deliberately not extracted |
| `vmi_snapshots(spark, supply, month, ...)` | Cross-joins the 100 SKUs with every day of the month (`sequence(first_day, last_day)`). Generates stock on hand, in transit, reorder point and safety stock from the Kaggle columns plus seeded random noise. Suppliers 1 to 3 are VMI-managed |
| `pricing_extract(supply, month, ..., first_batch)` | First batch sends the full price list. Later batches send only about 10% of SKUs with a ±8% price drift, which creates new SCD2 versions. Contract tier comes from revenue (STRATEGIC, PREFERRED or SPOT) |

Random functions take a `seed`, so a run can be repeated exactly.

### 3.13 `dsc/simulation/telemetry_replay.py`: device stream logic

- `prepare_sources(telemetry, errors, failures)` types the PdM telemetry and left-joins errors and failures on `(src_ts, machine_id)`. Errors are aggregated first so one hour never duplicates a reading.
- `build_replay_batch(src, cells, start_ts, hours, now_ts, seconds_per_source_hour, inject_delay_pct)` does the following:
  1. Takes the source window `[start_ts, start_ts + hours)`.
  2. **Compresses time.** One source hour becomes `seconds_per_source_hour` seconds of event time, with the newest reading landing at "now". Six hours of history arrive as about six minutes of live-looking events, so 5-minute windows have data.
  3. Sets the status: failure gives `DOWN`, an error or a random injected delay gives `DEGRADED`, otherwise `RUNNING`.
  4. Derives `cycle_time_sec` from the cell's target cycle time, scaled by vibration and by 1.6x for errors, 1.4x for injected delays and 4x for DOWN. `units_produced` is 0 when DOWN.
  5. Builds `event_id = sha2(machine_id | src_ts)`. The ID is stable, so a resent event is recognised as a duplicate downstream.

### 3.14 `dsc/simulation/synthetic.py`: fallback data
Pure pandas and numpy generators that write **the same file names and headers** as the Kaggle datasets:

- `generate_dataco(n_orders, start, days, ...)` builds orders with 1 to 4 lines each, markets and regions, shipping modes with scheduled days, actual days with random slippage, about 4% cancellations, and computer-hardware categories. Dates use the DataCo format.
- `generate_supply_chain(n_skus)` builds 100 SKUs with the same 24 columns as the Kaggle file.
- `generate_pdm(n_machines, hours)` builds hourly telemetry with normal-distributed sensors, about 0.25% error rows and fewer failures, plus the machines table.

Both the fallback notebook and the unit tests use it.

---

## 4. Pipelines `src/pipelines/` (Delta Live Tables)

Each pipeline file starts the same way:

```python
import dlt
spark = SparkSession.getActiveSession()
sys.path.append(spark.conf.get("dsc.src_path"))     # find the dsc library
P = C.LakehousePaths(spark.conf.get("dsc.catalog"))  # catalog comes from pipeline settings
```

Tables are named fully qualified (`P.silver("orders")` gives `dsc_dev.silver.orders`), so a single pipeline can publish to bronze, silver
and gold. The pipeline's default `schema: bronze` only applies to unqualified names. Within the pipeline, `spark.readStream.table(...)`
and `spark.read.table(...)` on another pipeline dataset create the dependency graph automatically.

Key DLT building blocks used:

| API | Meaning |
|---|---|
| `@dlt.table` returning `readStream` | **Streaming table**. Processes each new record once (incremental) |
| `@dlt.table` returning `read` (batch) | **Materialized view**. Kept up to date with the result of the query, refreshed incrementally where possible |
| `@dlt.view` | Temporary, not published. Used as a CDC source or an intermediate step |
| `@dlt.expect_all_or_drop(rules)` | Drops failing rows and records the counts |
| `@dlt.expect_all(rules)` | Records failures but keeps the rows |
| `dlt.create_streaming_table` + `dlt.apply_changes` | **AUTO CDC**. Upserts by key in `sequence_by` order, as SCD1 (overwrite) or SCD2 (history) |
| `cluster_by=[...]` | Liquid clustering keys for the table |

### 4.1 `pipelines/supply_chain/bronze.py`
A helper `autoload(feed, fmt)` builds one Auto Loader stream per landing feed:

```python
spark.readStream.format("cloudFiles")
  .option("cloudFiles.format", fmt)                 # csv or json
  .option("cloudFiles.inferColumnTypes", "false")   # everything lands as STRING
  .option("cloudFiles.schemaEvolutionMode", "rescue")
  .option("cloudFiles.maxFilesPerTrigger", MAX_FILES)
  .option("rescuedDataColumn", "_rescued_data")
```

- **All strings** means a bad value never fails ingestion. Typing happens in silver, where bad rows are counted and quarantined.
- **Rescue mode** keeps the schema stable. Unexpected new columns are saved as JSON in `_rescued_data` instead of breaking the stream.
- Auto Loader tracks processed files in the pipeline's checkpoint, so each file is ingested exactly once.
- `normalize_columns(add_audit_columns(df))` adds lineage, then snake-cases the names.

Six streaming tables follow, one per feed: `erp_orders_raw`, `erp_customers_cdc_raw`, `erp_products_raw`, `logistics_shipments_raw`,
`vmi_inventory_raw` (JSON) and `supplier_pricing_raw`. All have `delta.enableChangeDataFeed = true`. The pricing table is tagged `sensitivity = confidential`.

### 4.2 `pipelines/supply_chain/silver.py`
For each entity the pattern is: a **clean view** (type and validate) feeds **AUTO CDC** into a streaming table.

**Orders (SCD1 with quarantine):**

```python
@dlt.view(name="v_orders_typed")             # bronze -> typed
def v_orders_typed(): return silver_orders(spark.readStream.table(P.bronze("erp_orders_raw")))

@dlt.view(name="v_orders_clean")
@dlt.expect_all_or_drop(Q.ORDER_RULES)       # good rows only
def v_orders_clean(): return spark.readStream.table("v_orders_typed")

@dlt.table(name=P.silver("orders_quarantine"))   # bad rows, for triage
def orders_quarantine():
    return spark.readStream.table("v_orders_typed").filter(quarantine_predicate(Q.ORDER_RULES))

dlt.create_streaming_table(name=P.silver("orders"), cluster_by=["order_date"])
dlt.apply_changes(target=P.silver("orders"), source="v_orders_clean",
                  keys=["order_item_id"], sequence_by=F.col("extract_ts"), stored_as_scd_type=1)
```

Every row ends up either in `orders` or in `orders_quarantine`, because the two filters are exact inverses. SCD1 keyed on
`order_item_id` and sequenced by `extract_ts` makes reloads idempotent: if the same file is redelivered, the row is updated, not duplicated.

**Customers (SCD2):** `apply_changes(..., stored_as_scd_type=2, apply_as_deletes=expr("cdc_op = 'DELETE'"), except_column_list=["cdc_op", "_ingest_ts"])`.
DLT adds `__START_AT` and `__END_AT`. The current row has `__END_AT IS NULL`. Technical columns are excluded so they don't create fake versions.

**Products, shipments, VMI inventory (SCD1):** keyed on `product_id`, `order_id` and `(sku, supplier_name, snapshot_date)`.

**Supplier pricing (SCD2, sensitive):** `supplier_pricing_history` keeps every price version for audit. The materialized view
`supplier_pricing_current` filters `__END_AT IS NULL`. Business users never read silver. Prices reach them only through the secured gold table (section 6.2).

### 4.3 `pipelines/supply_chain/gold.py`
All gold tables are materialized views that call library functions:

| Table | Built from | Notes |
|---|---|---|
| `dim_customer` | `customers_scd2` where `__END_AT IS NULL` | `__START_AT` exposed as `valid_from` |
| `dim_product` | `silver.products` | technical columns dropped |
| `dim_supplier` | `silver.vmi_inventory` grouped by supplier | SKU count, last snapshot, VMI flag |
| `fact_order_fulfillment` | `fact_order_fulfillment(orders, shipments, products)` | `cluster_by=["order_date", "market"]`, the Health Check filters |
| `daily_fulfillment_kpis` | `daily_fulfillment_kpis(fact)` | reads the gold fact (MV on MV) |
| `vmi_inventory_health` | `inventory_health(latest_snapshot(vmi), daily_demand_by_sku(fact))` | `cluster_by=["risk_tier"]` |

### 4.4 `pipelines/telemetry/telemetry_pipeline.py`
Settings: `dsc.telemetry_watermark` (default 10 minutes) and `dsc.status_lookback_minutes` (default 30).

| Dataset | Type | Code explained |
|---|---|---|
| `silver.ref_cell_product_line` | MV | Batch read of `cell_product_line_map.csv` from the landing volume |
| `bronze.mfg_telemetry_raw` | streaming | Auto Loader on JSON. `schemaHints` guarantees `error_code` and `machine_status` columns exist even if the first files never had them |
| `silver.mfg_telemetry` | streaming | `silver_telemetry`, then `withWatermark("event_ts", "10 minutes").dropDuplicatesWithinWatermark(["event_id"])`, which removes device retries while keeping state bounded. Then `enrich_with_cell_reference`, then `classify_delay`. Expectations drop invalid rows and warn on unknown cells. Clustered by `(cell_id, event_ts)` |
| `gold.cell_delay_alerts` | streaming | `filter("is_delay")`. It's stateless, so alerts appear as soon as a micro-batch lands. `detection_latency_sec = alert_ts - _ingest_ts` measures the delay end to end |
| `gold.cell_health_5min` | streaming | `cell_window_health` on a watermarked stream. Windows are emitted once the watermark passes, in append mode |
| `gold.cell_status_current` | MV | Last N minutes **relative to the newest event** (so replays work), aggregated per cell. `RED` if there's any critical event or 25% or more delayed. `AMBER` at 10% or more. Otherwise `GREEN` |

---

## 5. Notebooks `src/notebooks/`

All notebooks are Databricks **source format** `.py` files. `# Databricks notebook source` is the header,
`# COMMAND ----------` separates cells, and `# MAGIC %md` lines are markdown cells. They diff cleanly in git and open as notebooks in Databricks.
Every notebook takes a `catalog` widget, and jobs pass the job-level `catalog` parameter into it.

### 5.1 `00_setup/01_setup_catalog.py`
1. Checks `SHOW CATALOGS`. If `catalog` is missing it runs `CREATE CATALOG`. On failure it raises a clear message telling you to use `workspace` (some Free Edition workspaces can't create catalogs).
2. Creates the 6 schemas with comments, plus the `raw.landing` and `raw.kaggle` volumes.
3. `dbutils.fs.mkdirs` creates one folder per landing feed and the 3 Kaggle sub-folders.
4. Runs `sql/setup/01_ops_control_tables.sql` through `run_sql_file` and displays the execution log.

It's idempotent (`IF NOT EXISTS` everywhere), so it's safe to re-run.

### 5.2 `00_setup/02_seed_reference_data.py`
Works out the repo root from the notebook location and copies `data/reference/*.csv` into `landing/reference/` with `shutil.copy`.
Volumes are mounted as a normal file system on serverless. It then displays the cell map to confirm the copy.

### 5.3 `01_ingestion/00_generate_synthetic_sources.py`
The fallback when Kaggle isn't available. Calls the three `synthetic.py` generators and writes the CSVs to the Kaggle volume
with pandas `to_csv`. DataCo is written as latin-1 to match the real file. It skips existing files unless `overwrite = true`.

### 5.4 `01_ingestion/01_download_kaggle_datasets.py`
- The header explains the three options (manual upload, Kaggle API, synthetic).
- `%pip install kaggle` runs first because `%pip` restarts Python, so widgets are defined after it.
- With `use_kaggle_api = true`, credentials come from the `dsc` secret scope (never typed into the notebook). It downloads each dataset to a temp folder, unzips it, and copies **only the files the POC needs** (`WANTED`) into the volume.
- The **Validate** cell checks the 6 required files, shows their size, and raises `FileNotFoundError` listing anything missing.

### 5.5 `01_ingestion/02_legacy_extract_simulator.py`
Widgets: `months_per_run` (default 3), `bad_record_pct` (0.2), `reset_watermark`.

1. Reads DataCo and the supply chain file once and caches them.
2. Reads the watermark: `SELECT max(last_batch_month) FROM ops.extract_watermark WHERE source_system = 'erp_monthly'`. It picks the next `months_per_run` months after it.
3. For each month it builds the six extracts using `legacy_extract.py` and writes each to `landing/<feed>/batch_YYYY_MM/`. `coalesce(1)` produces one file per batch, like a real extract. VMI is written as JSON with `ignoreNullFields=false` so every field is always present.
4. Updates the watermark with a `MERGE` (insert the first time, update afterwards).
5. Displays a summary of records per feed and month.

Because of the watermark, running it again continues where it stopped, which simulates a nightly incremental feed.

### 5.6 `02_streaming/01_telemetry_replay_simulator.py`
Widgets: `num_batches`, `hours_per_batch`, `seconds_per_source_hour`, `sleep_seconds`, `inject_delay_pct`.

1. Loads and joins the PdM sources (`prepare_sources`) and the cell reference.
2. Reads the cursor from `ops.telemetry_replay_state`. On the first run it starts at the earliest telemetry.
3. Loops: builds a batch with `build_replay_batch(..., now)`, writes JSON to `landing/mfg_telemetry/batch_<timestamp>/`, moves the cursor forward, `MERGE`s the state, prints progress and sleeps. When it reaches the end of the history it wraps around to the start.

Run it while the telemetry pipeline is running to see alerts appear live.

### 5.7 `02_streaming/02_demand_planning_live_monitor.py`
Four read-only queries: current red/amber/green status per cell, the latest 50 alerts with detection latency, the 5-minute trend,
and the demand-exposure view. These are the same queries the dashboard uses.

### 5.8 `02_streaming/03_structured_streaming_alternative.py`
A reference version of the telemetry flow **without DLT**, for comparison:
- Auto Loader with an explicit `schemaLocation` and `checkpointLocation`. DLT manages these for you.
- `foreachBatch(upsert)` deduplicates each micro-batch and `MERGE`s into `ops.mfg_telemetry_sss_demo` with `WHEN NOT MATCHED THEN INSERT`, giving idempotent writes.
- `trigger(availableNow=True)` processes everything available, then stops. It's the only trigger serverless supports.

### 5.9 `03_operations/00_run_sql_files.py`
A generic runner used by several job tasks. Widgets: `sql_folder` (a folder under `src/sql`), `files` (an optional comma list, otherwise all files
in alphabetical order) and `continue_on_error`. It calls `run_sql_file` for each file with `{"catalog": CATALOG}` and displays the combined log.

### 5.10 `03_operations/01_publish_secure_pricing.py`
Copies current prices from `silver.supplier_pricing_current` into `gold.supplier_pricing_secure`:

- Joins `security.supplier_region_map` to get `procurement_region`, the column the row filter uses. Suppliers without a mapping get `UNASSIGNED`.
- Derives `landed_cost = manufacturing + shipping` and `gross_margin_pct`. `nullif(unit_price, 0)` prevents division by zero.
- Uses **`INSERT OVERWRITE`**, not `CREATE OR REPLACE`. Replacing the table would drop the row filter and masks. Overwriting keeps the table object and its policies.
- **Fallback:** if the write is refused while policies are attached, it drops the row filter and the 5 masks, writes, and then (in `finally`, so it always happens) re-applies them by running `03_secure_tables.sql`.

### 5.11 `03_operations/02_data_quality_report.py`
Reads expectation metrics from each pipeline's event log using `event_log(TABLE(<any table in the pipeline>))`:

```sql
LATERAL VIEW explode(from_json(details:flow_progress:data_quality:expectations,
     'array<struct<name:string,dataset:string,passed_records:int,failed_records:int>>')) AS e
WHERE event_type = 'flow_progress' AND timestamp > (last captured timestamp)
```

`details` is a JSON string. `details:a:b` is Databricks JSON-path syntax, `from_json` turns the expectations array into
structs, and `explode` gives one row per expectation. Only events newer than the last capture are appended to
`ops.dq_expectation_results`, so it's incremental. Each pipeline is wrapped in `try/except` in case it hasn't run yet.
It then shows failure percentages per rule and the latest quarantined orders.

### 5.12 `03_operations/03_table_maintenance.py`
- Runs `OPTIMIZE` and `ANALYZE TABLE ... COMPUTE STATISTICS FOR ALL COLUMNS` only on tables **we own** (the secure table and ops tables). Pipeline tables are maintained automatically by the pipeline and predictive optimization.
- Loops over every table in bronze, silver, gold and ops, runs `DESCRIBE DETAIL`, and reports file count, size in MB and clustering columns. Many small files is the first sign of slow scans.

### 5.13 `04_analytics/01_sql_tuning_benchmark.py`
1. **Baseline:** inflates the gold fact by `scale_factor` using `explode(sequence(1, SF))`. Each copy gets a new `order_item_id` and is shifted back by a year so dates spread out. It then uses `repartition(200)` to deliberately write many small, unordered files, mimicking a lift-and-shift table.
2. **Tuned:** `CREATE OR REPLACE TABLE ... CLUSTER BY (order_date, market) AS SELECT * FROM baseline`, then `OPTIMIZE` and `ANALYZE`. It shows file counts and sizes side by side.
3. **Benchmark:** runs 3 Health Check style queries against both tables. Each query runs once to warm up and once timed, and `.count()` forces full execution. Results go to `ops.query_benchmark_results` and are shown pivoted (baseline vs tuned).
4. Prints `EXPLAIN FORMATTED` for the tuned drill-down. The query profile's *files pruned* number is the real evidence.

### 5.14 `04_analytics/02_security_demo.py`
- `become(role, region)` deletes your row in `security.user_entitlements` and inserts a new one for the chosen persona. `current_user()` supplies your email.
- `show()` queries the secure table grouped by region, showing row counts, how many prices are visible (`count(unit_price)` ignores masked NULLs) and a sample contract tier.
- It walks through 4 personas: none, demand planner, procurement APJ, procurement ALL. Then `DESCRIBE TABLE EXTENDED` shows the attached policies.
- The last cell leaves you as `DATA_ENGINEER`.

---

## 6. SQL scripts `src/sql/`

All scripts use `{{catalog}}` and are idempotent (`IF NOT EXISTS`, `CREATE OR REPLACE`). Run them with `00_run_sql_files`, or paste them into the SQL editor and replace the placeholder.

### 6.1 `setup/01_ops_control_tables.sql`
Creates the 4 operational tables:

| Table | Used by |
|---|---|
| `ops.extract_watermark` | legacy extract simulator (last month delivered) |
| `ops.telemetry_replay_state` | telemetry replay (cursor, counters) |
| `ops.dq_expectation_results` | DQ report |
| `ops.query_benchmark_results` | tuning benchmark |

### 6.2 `security/` (run in order)

**`01_entitlements.sql`** creates `security.user_entitlements` (`principal`, `role`, `procurement_region`, audit columns) and
`security.supplier_region_map`. It loads the map from the reference CSV using `read_files(..., format => 'csv', header => true)` with `INSERT OVERWRITE`, so re-runs stay in sync with git.

**`02_security_functions.sql`** defines four SQL UDFs:

| Function | Logic |
|---|---|
| `fn_is_procurement_officer()` | `is_account_group_member('dsc_procurement_officers')` **or** a `PROCUREMENT_OFFICER` row for `current_user()` |
| `fn_supplier_row_filter(p_region)` | TRUE if the caller is in any of the 4 groups, **or** has an entitlement row with role planner, analyst or engineer, **or** is a procurement officer whose region is `ALL` or equal to `p_region`. Anyone else gets FALSE, which means no rows |
| `fn_mask_price(p_value DECIMAL(18,2))` | Returns the value for procurement officers, otherwise NULL. The parameter and return type must match the column type exactly |
| `fn_mask_text(p_value STRING)` | Returns the value, or `***REDACTED***` |

Combining group checks with a mapping table means the same functions work in production (groups) and in a single-user demo (the table).

**`03_secure_tables.sql`** creates `gold.supplier_pricing_secure` (`CLUSTER BY (supplier_name, sku)`) and attaches the policies:

```sql
ALTER TABLE ... SET ROW FILTER {{catalog}}.security.fn_supplier_row_filter ON (procurement_region);
ALTER TABLE ... ALTER COLUMN unit_price SET MASK {{catalog}}.security.fn_mask_price;   -- plus 4 more columns
ALTER TABLE ... SET TAGS ('data_classification' = 'confidential', 'domain' = 'procurement');
```

Unity Catalog passes the `procurement_region` value of each row to the filter function. Each masked column's value is passed to its mask function.
The policies apply to everyone, in every tool.

**`04_grants.sql`** sets up role-based access: `USE CATALOG` for the 4 groups, `USE SCHEMA` and `SELECT` on **gold only** for business groups, and
`SELECT`, `MODIFY` and `CREATE TABLE` on all layers plus volume access for data engineers. The job runs it with `continue_on_error` because the groups
may not exist on Free Edition.

**`05_dynamic_view_alternative.sql`** creates `gold.v_supplier_pricing_dynamic`, the same rules written as `CASE WHEN fn_is_procurement_officer() ...`
in the select list and `WHERE fn_supplier_row_filter(region)`. It runs after the pipeline because it reads silver.

### 6.3 `health_check/`

**`01_vw_supply_chain_health_check.sql`** builds `gold.vw_supply_chain_health_check` from four CTEs:
- `as_of` is the latest order date.
- `fulfilment` covers the last 30 days per market. OTIF and late percentages are **weighted by orders** (`sum(pct * orders) / sum(orders)`), not a plain average of daily percentages.
- `inventory` uses `count_if` to count CRITICAL and AT_RISK positions, plus average days of supply.
- `cells` counts red, amber and green cells.

These are cross-joined into one row per market, with an `overall_health` rule set to RED, AMBER or GREEN.

**`02_vw_cell_delay_demand_impact.sql`** builds `gold.vw_cell_delay_demand_impact`. It gives each product line its worst cell status (RED = 3, AMBER = 2, GREEN = 1, then `max`),
the impacted cells (`collect_set`) and lost minutes. It joins VMI risk by product line and sets a `planner_action`: `EXPEDITE / RE-PLAN DEMAND`
when the line is red and SKUs are at risk.

**`03_health_check_report_queries.sql`** holds the 6 dashboard queries: the executive summary, late-shipment hot spots (filtered on the clustering
key `order_date`), weekly OTIF trend, replenish-now list, live alerts in the last 60 minutes, and demand exposure.

### 6.4 `tuning/`
**`01_liquid_clustering_and_stats.sql`** is a step-by-step playbook: `DESCRIBE DETAIL` (file layout), `ALTER TABLE ... CLUSTER BY`,
`OPTIMIZE`, `ANALYZE TABLE`, `EXPLAIN FORMATTED`, and ZORDER commented out as the legacy alternative.

**`02_query_rewrite_patterns.sql`** shows five anti-pattern and fix pairs: (A) `year(order_date) = 2017` becomes a date range, which keeps file skipping working;
(B) `SELECT *` on the fact becomes a read of the KPI view; (C) `count(DISTINCT)` becomes `approx_count_distinct`; (D) a `BROADCAST` hint for a small dimension;
(E) a correlated subquery becomes a window function.

---

## 7. Jobs and pipeline definitions `resources/`

### 7.1 `resources/pipelines.yml`
Defines the 2 pipelines. Key settings:

| Setting | Value | Why |
|---|---|---|
| `serverless: true` | required | Free Edition has no classic clusters |
| `catalog` / `schema` | `${var.catalog}` / `bronze` | Uses the newer publishing mode, which lets tables go to several schemas |
| `continuous` | `false` (supply chain), `${var.telemetry_continuous}` (telemetry) | Triggered by default to save quota |
| `libraries: - file: path:` | the pipeline `.py` files | Plain source files, not notebooks |
| `configuration` | `dsc.catalog`, `dsc.src_path`, plus tuning values | Read in code with `spark.conf.get(...)` |

### 7.2 `resources/jobs.yml`
Four jobs. Each declares a job-level `catalog` parameter that is passed to every notebook widget. Tasks without a cluster run on serverless.

| Job | Task graph |
|---|---|
| `dsc_setup_job` | `setup_catalog`, then `seed_reference_data`, then `security_objects` (files 01 to 03), then `security_grants` (04, continue on error) |
| `dsc_daily_elt_job` | `extract_legacy_sources`, then `supply_chain_pipeline`. `telemetry_pipeline` runs in parallel. Then `publish_secure_pricing`, `health_check_views` (needs both pipelines), `dynamic_view` and `data_quality_report`, then `table_maintenance` |
| `dsc_telemetry_stream_job` | `replay_telemetry`, then `telemetry_pipeline`. Cron every 15 minutes, paused |
| `dsc_sql_tuning_benchmark_job` | `benchmark` (scale factor 10) |

`pipeline_task.pipeline_id: ${resources.pipelines.<name>.id}` refers to the pipeline the bundle creates, so no IDs are hard-coded.
Schedules are `PAUSED` and `max_concurrent_runs: 1` prevents overlapping runs.

---

## 8. Reference data `data/reference/`

| File | Columns | Used by |
|---|---|---|
| `cell_product_line_map.csv` | cell_id, cell_name, plant_id, plant_region, product_line, target_cycle_time_sec, shift_capacity_units | telemetry pipeline (enrichment), replay simulator (cycle time) |
| `product_type_map.csv` | source_product_type, product_line, description | documents `PRODUCT_TYPE_MAP` in `mappings.py` |
| `supplier_region_map.csv` | supplier_location, procurement_region | `security.supplier_region_map` and the row filter |

---

## 9. Tests `tests/`

Run them with `pytest`. They need Java 17 and pyspark from `requirements-dev.txt`. There are 33 tests.

| File | What it checks |
|---|---|
| `conftest.py` | Puts `src/` on the path and creates one local `SparkSession` (`local[2]`, UTC, small shuffle) shared by all tests |
| `unit/test_utils_and_sql_runner.py` | snake_case on real DataCo headers, audit columns kept, the quarantine predicate catches NULLs and negatives, path building, SQL render and split, unknown placeholders rejected |
| `unit/test_sql_files.py` | Every `.sql` file under `src/sql` renders with no leftover placeholders and has at least one statement (parametrised, one test per file) |
| `unit/test_transformations.py` | Python and Spark mapping functions agree, each risk tier case in `inventory_health`, each `classify_delay` reason and severity, window aggregation counts |
| `unit/test_end_to_end_local.py` | Synthetic files, then extract simulator, then bronze normalisation, then silver, then gold, all locally. Checks injected bad rows go to quarantine and good plus bad equals total, KPI ranges, VMI row counts and product lines, pricing SCD2 change batches, and the telemetry replay, enrichment and delay detection |
| `unit/test_pipeline_definitions.py` | Imports every pipeline file with a **stub `dlt` module** that records registered tables, views and CDC flows. Checks every table is in bronze, silver or gold of the configured catalog, and every `apply_changes` source and target exists. This catches typos before deployment |

---

## 10. CI/CD `.github/`

| File | What it does |
|---|---|
| `workflows/ci.yml` | On every push to main and every PR: sets up Java 17 and Python 3.11, installs dev requirements, runs `ruff check` and `pytest`. A second job runs `databricks bundle validate -t dev` **only if** the `DATABRICKS_HOST` / `DATABRICKS_TOKEN` repo secrets exist, and prints a skip notice otherwise |
| `workflows/deploy.yml` | Manual "Run workflow" button with a `dev` / `prod` choice. Validates and deploys the bundle with the repo secrets. The `environment:` setting lets you add approval rules for prod in GitHub |

---

## 11. Patterns used everywhere

| Pattern | Where | Benefit |
|---|---|---|
| Thin entry points, logic in a library | pipelines and notebooks call `dsc.*` | Testable locally, reusable |
| Config in one place | `config.py`, `catalog` widget and parameter | One switch moves dev to prod |
| Strings in bronze, `try_cast` in silver | bronze and transformations | Ingestion never fails on bad data. Bad data is measured instead |
| Rules as data | `quality.py` | Same rules for drop, quarantine and tests |
| Idempotency | AUTO CDC keys, `MERGE` watermarks, `IF NOT EXISTS`, `INSERT OVERWRITE` | Safe to re-run any step |
| Deterministic simulation | seeded `rand`, stable `event_id` | Reproducible demos and tests |
| Policies attached to data | row filters and masks | Security works in every tool without extra code |
| Everything as code | bundle YAML, SQL files, GitHub Actions | Reviewable, repeatable deployments |
