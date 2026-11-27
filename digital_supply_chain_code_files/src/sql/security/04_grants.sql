-- =====================================================================
-- Unity Catalog fine-grained security - 4/4 : object privileges (RBAC)
-- ---------------------------------------------------------------------
-- Requires the four account groups to exist (see docs/security.md).
-- Run with continue_on_error = true on Free Edition if a group is missing.
-- =====================================================================

-- Everybody can browse the catalog
GRANT USE CATALOG ON CATALOG {{catalog}} TO `dsc_procurement_officers`;
GRANT USE CATALOG ON CATALOG {{catalog}} TO `dsc_demand_planners`;
GRANT USE CATALOG ON CATALOG {{catalog}} TO `dsc_supply_chain_analysts`;
GRANT USE CATALOG ON CATALOG {{catalog}} TO `dsc_data_engineers`;

-- Business consumers: GOLD only
GRANT USE SCHEMA, SELECT ON SCHEMA {{catalog}}.gold TO `dsc_procurement_officers`;
GRANT USE SCHEMA, SELECT ON SCHEMA {{catalog}}.gold TO `dsc_demand_planners`;
GRANT USE SCHEMA, SELECT ON SCHEMA {{catalog}}.gold TO `dsc_supply_chain_analysts`;

-- Data engineers: build + operate every layer
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA {{catalog}}.bronze   TO `dsc_data_engineers`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA {{catalog}}.silver   TO `dsc_data_engineers`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA {{catalog}}.gold     TO `dsc_data_engineers`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA {{catalog}}.ops      TO `dsc_data_engineers`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME {{catalog}}.raw.landing              TO `dsc_data_engineers`;

-- Security schema: nobody but the owner/admins may change policies
GRANT USE SCHEMA ON SCHEMA {{catalog}}.security TO `dsc_data_engineers`;
