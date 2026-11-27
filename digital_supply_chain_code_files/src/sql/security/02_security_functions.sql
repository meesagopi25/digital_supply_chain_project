-- =====================================================================
-- Unity Catalog fine-grained security - 2/4 : row-filter & column-mask UDFs
-- =====================================================================

-- Is the caller an authorised procurement officer?
CREATE OR REPLACE FUNCTION {{catalog}}.security.fn_is_procurement_officer()
RETURNS BOOLEAN
COMMENT 'TRUE when the caller may see supplier pricing'
RETURN
  is_account_group_member('dsc_procurement_officers')
  OR EXISTS (
    SELECT 1 FROM {{catalog}}.security.user_entitlements e
    WHERE e.principal = current_user() AND e.role = 'PROCUREMENT_OFFICER'
  );

-- ROW FILTER: procurement officers only see suppliers owned by their region;
-- planners / analysts / engineers see every supplier row (prices are masked below);
-- everybody else sees nothing.
CREATE OR REPLACE FUNCTION {{catalog}}.security.fn_supplier_row_filter(p_region STRING)
RETURNS BOOLEAN
COMMENT 'Row filter for supplier pricing tables'
RETURN
  is_account_group_member('dsc_procurement_officers')          -- global procurement group
  OR is_account_group_member('dsc_demand_planners')
  OR is_account_group_member('dsc_supply_chain_analysts')
  OR is_account_group_member('dsc_data_engineers')
  OR EXISTS (
    SELECT 1 FROM {{catalog}}.security.user_entitlements e
    WHERE e.principal = current_user()
      AND (   e.role IN ('DEMAND_PLANNER', 'SUPPLY_CHAIN_ANALYST', 'DATA_ENGINEER')
           OR (e.role = 'PROCUREMENT_OFFICER' AND e.procurement_region IN ('ALL', p_region)))
  );

-- COLUMN MASK (money): real value for procurement, NULL for everyone else
CREATE OR REPLACE FUNCTION {{catalog}}.security.fn_mask_price(p_value DECIMAL(18,2))
RETURNS DECIMAL(18,2)
COMMENT 'Column mask for supplier prices / costs'
RETURN CASE WHEN {{catalog}}.security.fn_is_procurement_officer() THEN p_value ELSE NULL END;

-- COLUMN MASK (text): contract tier is commercially sensitive too
CREATE OR REPLACE FUNCTION {{catalog}}.security.fn_mask_text(p_value STRING)
RETURNS STRING
COMMENT 'Column mask for sensitive supplier contract attributes'
RETURN CASE WHEN {{catalog}}.security.fn_is_procurement_officer() THEN p_value ELSE '***REDACTED***' END;
