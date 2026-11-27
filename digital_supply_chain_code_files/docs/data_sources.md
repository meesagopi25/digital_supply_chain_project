# Data sources

All data is public (Kaggle) or generated. Volumes are deliberately small for a POC.
**Always check each dataset's licence on its Kaggle page before sharing data.** The repo
only contains code and small reference files, never the datasets themselves.

| # | Dataset (Kaggle) | Slug | Files used | Size | Business role in the POC |
|---|---|---|---|---|---|
| 1 | DataCo Smart Supply Chain for Big Data Analysis | `shashwatwork/dataco-smart-supply-chain-for-big-data-analysis` | `DataCoSupplyChainDataset.csv` (latin-1 encoded) | ~180k order lines, 2015 to 2018 | Direct customer orders, products, customers, global logistics |
| 2 | Supply Chain Analysis | `harshsingh2209/supply-chain-analysis` | `supply_chain_data.csv` | 100 SKUs | Supplier VMI inventory and supplier contract pricing |
| 3 | Microsoft Azure Predictive Maintenance | `arnabbiswas1/microsoft-azure-predictive-maintenance` | `PdM_telemetry.csv`, `PdM_errors.csv`, `PdM_failures.csv`, `PdM_machines.csv` | ~876k hourly readings, 100 machines | Manufacturing cell telemetry (hardware delays) |

If a slug has moved, search Kaggle for the dataset name. The column headers are what matters.

## How the independent datasets are stitched together

They were never designed to join, so the POC uses **documented, deterministic** rules.
These live in `src/dsc/simulation/mappings.py` and `data/reference/`:

| Link | Rule |
|---|---|
| DataCo product to VMI SKU | `SKU{product_id % 100}` |
| Azure PdM machine to manufacturing cell | 10 machines per cell, giving `CELL-01` to `CELL-10` |
| Cell to plant, product line, target cycle time | `data/reference/cell_product_line_map.csv` |
| Kaggle product type to product line | haircare = laptops, skincare = desktops, cosmetics = servers (`product_type_map.csv`) |
| Supplier location to procurement region | `supplier_region_map.csv` (a synthetic assignment that makes the row filter visible) |

## Columns used per feed

| Landing feed | Source columns kept (legacy names) |
|---|---|
| `erp_orders` | Order Item Id, Order Id, Order Customer Id, Order Item Cardprod Id, order date (DateOrders), quantity / price / discount / sales / profit, Type, Order Status, Market, Order Region / Country / State / City |
| `logistics_shipments` | Order Id, shipping date (DateOrders), Shipping Mode, Days for shipping (real), Days for shipment (scheduled), Delivery Status, Late_delivery_risk, Latitude, Longitude |
| `erp_customers_cdc` | Customer Id, Fname, Lname, Segment, Street, City, State, Country, Zipcode, plus CDC_OP and CHANGE_TS. **Email and password are deliberately not extracted** (PII minimisation) |
| `erp_products` | Product Card Id, Product Name, Product Category Id, Category Name, Department Id/Name, Product Price, Product Status |
| `vmi_inventory` | generated daily from Stock levels, Order quantities, Lead time, Supplier name, Location, Product type |
| `supplier_pricing` | Price, Manufacturing costs, Shipping costs, Supplier name, Location, plus a contract tier derived from Revenue generated |
| `mfg_telemetry` | datetime, machineID, volt, rotate, pressure, vibration, plus errors and failures, plus a derived cycle time, units and status |

## Synthetic fallback
`src/notebooks/01_ingestion/00_generate_synthetic_sources.py` (logic in `src/dsc/simulation/synthetic.py`)
writes the same file names and headers at a smaller scale (8k orders, 100 SKUs, 14 days x 100 machines).
The unit tests use the same generator.
