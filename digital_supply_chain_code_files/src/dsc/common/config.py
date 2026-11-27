"""Central naming conventions for catalogs, schemas, volumes and landing folders.

Keep every physical name in ONE place so notebooks, pipelines and SQL agree.
"""
from __future__ import annotations

from dataclasses import dataclass

# Medallion + supporting schemas created by src/notebooks/00_setup/01_setup_catalog.py
SCHEMA_RAW = "raw"            # Unity Catalog volumes (landing zone + Kaggle downloads)
SCHEMA_BRONZE = "bronze"      # raw, append-only, as-received data + audit columns
SCHEMA_SILVER = "silver"      # cleaned, typed, de-duplicated, conformed (SCD1/SCD2)
SCHEMA_GOLD = "gold"          # business-level facts, dimensions, KPIs
SCHEMA_SECURITY = "security"  # row-filter / column-mask functions + entitlement tables
SCHEMA_OPS = "ops"            # control tables, watermarks, DQ results, tuning copies

ALL_SCHEMAS = [SCHEMA_RAW, SCHEMA_BRONZE, SCHEMA_SILVER, SCHEMA_GOLD, SCHEMA_SECURITY, SCHEMA_OPS]

VOLUME_LANDING = "landing"    # simulated on-prem extracts / supplier feeds / telemetry
VOLUME_KAGGLE = "kaggle"      # Kaggle CSVs uploaded or downloaded by the user

# Landing sub-folders (one per source system feed)
FEED_ERP_ORDERS = "erp_orders"
FEED_ERP_CUSTOMERS = "erp_customers_cdc"
FEED_ERP_PRODUCTS = "erp_products"
FEED_LOGISTICS = "logistics_shipments"
FEED_VMI = "vmi_inventory"
FEED_PRICING = "supplier_pricing"
FEED_TELEMETRY = "mfg_telemetry"
FEED_REFERENCE = "reference"

# Kaggle dataset file names (see docs/data_sources.md)
KAGGLE_DATACO_FILE = "dataco/DataCoSupplyChainDataset.csv"
KAGGLE_SUPPLY_FILE = "supply_chain_analysis/supply_chain_data.csv"
KAGGLE_PDM_TELEMETRY = "azure_pdm/PdM_telemetry.csv"
KAGGLE_PDM_ERRORS = "azure_pdm/PdM_errors.csv"
KAGGLE_PDM_FAILURES = "azure_pdm/PdM_failures.csv"
KAGGLE_PDM_MACHINES = "azure_pdm/PdM_machines.csv"


@dataclass(frozen=True)
class LakehousePaths:
    """Resolves every path / table name for a given catalog (dev, test, prod...)."""

    catalog: str

    # ---------- volumes ----------
    @property
    def landing_root(self) -> str:
        return f"/Volumes/{self.catalog}/{SCHEMA_RAW}/{VOLUME_LANDING}"

    @property
    def kaggle_root(self) -> str:
        return f"/Volumes/{self.catalog}/{SCHEMA_RAW}/{VOLUME_KAGGLE}"

    def landing(self, feed: str) -> str:
        return f"{self.landing_root}/{feed}"

    def kaggle(self, relative_file: str) -> str:
        return f"{self.kaggle_root}/{relative_file}"

    # ---------- tables ----------
    def table(self, schema: str, name: str) -> str:
        return f"{self.catalog}.{schema}.{name}"

    def bronze(self, name: str) -> str:
        return self.table(SCHEMA_BRONZE, name)

    def silver(self, name: str) -> str:
        return self.table(SCHEMA_SILVER, name)

    def gold(self, name: str) -> str:
        return self.table(SCHEMA_GOLD, name)

    def ops(self, name: str) -> str:
        return self.table(SCHEMA_OPS, name)

    def security(self, name: str) -> str:
        return self.table(SCHEMA_SECURITY, name)
