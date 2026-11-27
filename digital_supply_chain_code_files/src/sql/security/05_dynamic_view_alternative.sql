-- =====================================================================
-- Unity Catalog fine-grained security - dynamic view alternative
-- Run AFTER the supply-chain pipeline has created silver.supplier_pricing_current.
-- Business users get SELECT on this view but NOT on the silver table.
-- =====================================================================

CREATE OR REPLACE VIEW {{catalog}}.gold.v_supplier_pricing_dynamic
COMMENT 'Dynamic-view alternative to row filters / masks (for comparison)'
AS
SELECT
  p.sku,
  p.supplier_name,
  r.procurement_region,
  CASE WHEN {{catalog}}.security.fn_is_procurement_officer() THEN p.unit_price END         AS unit_price,
  CASE WHEN {{catalog}}.security.fn_is_procurement_officer() THEN p.manufacturing_cost END AS manufacturing_cost,
  p.effective_date
FROM {{catalog}}.silver.supplier_pricing_current p
LEFT JOIN {{catalog}}.security.supplier_region_map r ON p.supplier_location = r.supplier_location
WHERE {{catalog}}.security.fn_supplier_row_filter(r.procurement_region);
