-- =====================================================================
-- Unity Catalog fine-grained security - 3/4 : secured consumer table
-- ---------------------------------------------------------------------
-- gold.supplier_pricing_secure is the ONLY place business users read prices from.
-- It is refreshed by src/notebooks/03_operations/01_publish_secure_pricing.py
-- (INSERT OVERWRITE from silver.supplier_pricing_current) so the policies below
-- stay attached across refreshes.
-- =====================================================================

CREATE TABLE IF NOT EXISTS {{catalog}}.gold.supplier_pricing_secure (
  sku                  STRING,
  supplier_name        STRING,
  supplier_location    STRING,
  procurement_region   STRING,
  contract_tier        STRING,
  currency             STRING,
  unit_price           DECIMAL(18,2),
  manufacturing_cost   DECIMAL(18,2),
  shipping_cost        DECIMAL(18,2),
  landed_cost          DECIMAL(18,2),
  gross_margin_pct     DECIMAL(9,2),
  effective_date       DATE,
  published_at         TIMESTAMP
)
CLUSTER BY (supplier_name, sku)
COMMENT 'Supplier pricing with row-level (region) and column-level (price) security'
TBLPROPERTIES ('sensitivity' = 'confidential', 'quality' = 'gold');

ALTER TABLE {{catalog}}.gold.supplier_pricing_secure
  SET ROW FILTER {{catalog}}.security.fn_supplier_row_filter ON (procurement_region);

ALTER TABLE {{catalog}}.gold.supplier_pricing_secure ALTER COLUMN unit_price         SET MASK {{catalog}}.security.fn_mask_price;
ALTER TABLE {{catalog}}.gold.supplier_pricing_secure ALTER COLUMN manufacturing_cost SET MASK {{catalog}}.security.fn_mask_price;
ALTER TABLE {{catalog}}.gold.supplier_pricing_secure ALTER COLUMN shipping_cost      SET MASK {{catalog}}.security.fn_mask_price;
ALTER TABLE {{catalog}}.gold.supplier_pricing_secure ALTER COLUMN landed_cost        SET MASK {{catalog}}.security.fn_mask_price;
ALTER TABLE {{catalog}}.gold.supplier_pricing_secure ALTER COLUMN contract_tier      SET MASK {{catalog}}.security.fn_mask_text;

-- Governed tags make the classification discoverable in Catalog Explorer
ALTER TABLE {{catalog}}.gold.supplier_pricing_secure SET TAGS ('data_classification' = 'confidential', 'domain' = 'procurement');
ALTER TABLE {{catalog}}.gold.supplier_pricing_secure ALTER COLUMN unit_price SET TAGS ('pii_or_sensitive' = 'supplier_pricing');
