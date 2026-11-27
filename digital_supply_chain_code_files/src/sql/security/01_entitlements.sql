-- =====================================================================
-- Unity Catalog fine-grained security - 1/4 : entitlement tables
-- ---------------------------------------------------------------------
-- Two complementary ways to grant access (both are checked by the functions):
--   1. Account groups      : dsc_procurement_officers, dsc_demand_planners,
--                            dsc_supply_chain_analysts, dsc_data_engineers
--   2. Entitlement table   : per-user role + procurement region
--      (lets you demo everything on Databricks Free Edition with one user)
-- =====================================================================

CREATE TABLE IF NOT EXISTS {{catalog}}.security.user_entitlements (
  principal           STRING COMMENT 'User e-mail as returned by current_user()',
  role                STRING COMMENT 'PROCUREMENT_OFFICER | DEMAND_PLANNER | SUPPLY_CHAIN_ANALYST | DATA_ENGINEER',
  procurement_region  STRING COMMENT 'AMER | EMEA | APJ | ALL (only used for PROCUREMENT_OFFICER)',
  granted_by          STRING,
  granted_at          TIMESTAMP
) COMMENT 'Row/column security entitlements (mapping-table pattern)';

CREATE TABLE IF NOT EXISTS {{catalog}}.security.supplier_region_map (
  supplier_location   STRING,
  procurement_region  STRING
) COMMENT 'Supplier location -> owning procurement office region';

INSERT OVERWRITE {{catalog}}.security.supplier_region_map
SELECT supplier_location, procurement_region
FROM read_files('/Volumes/{{catalog}}/raw/landing/reference/supplier_region_map.csv',
                format => 'csv', header => true);
