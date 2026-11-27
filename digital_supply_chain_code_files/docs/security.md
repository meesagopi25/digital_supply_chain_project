# Fine-grained security with Unity Catalog

## Requirement
Sensitive supplier pricing (unit price, manufacturing and shipping cost, contract tier) must only be visible to
**authorised procurement officers**. Regional officers see only the suppliers their region owns. Everyone else
can still analyse supplier and SKU volumes without seeing prices.

## Access matrix

| Persona | Group | Entitlement row | Supplier rows | Price / cost columns | Contract tier |
|---|---|---|---|---|---|
| Global procurement officer | `dsc_procurement_officers` | or `PROCUREMENT_OFFICER / ALL` | all | visible | visible |
| Regional procurement officer | n/a | `PROCUREMENT_OFFICER / APJ` | APJ only | visible | visible |
| Demand planner | `dsc_demand_planners` | or `DEMAND_PLANNER` | all | NULL | `***REDACTED***` |
| Supply chain analyst | `dsc_supply_chain_analysts` | or `SUPPLY_CHAIN_ANALYST` | all | NULL | `***REDACTED***` |
| Data engineer | `dsc_data_engineers` | or `DATA_ENGINEER` | all | NULL | `***REDACTED***` |
| Anyone else | n/a | n/a | **none** | n/a | n/a |

## Layers of defence
1. **Object privileges (RBAC)** in `src/sql/security/04_grants.sql`. Business groups only get `SELECT` on the `gold` schema.
   Bronze and silver (where raw prices live) are limited to data engineers.
2. **Row filter** `security.fn_supplier_row_filter(procurement_region)` on `gold.supplier_pricing_secure`.
3. **Column masks** `security.fn_mask_price` (DECIMAL) and `security.fn_mask_text` (STRING) on 5 columns.
4. **Tags** (`data_classification = confidential`) so sensitive assets can be found in Catalog Explorer.
5. **PII minimisation at extract.** Customer email and password are never landed.

## How it works
```sql
ALTER TABLE dsc_dev.gold.supplier_pricing_secure
  SET ROW FILTER dsc_dev.security.fn_supplier_row_filter ON (procurement_region);
ALTER TABLE dsc_dev.gold.supplier_pricing_secure
  ALTER COLUMN unit_price SET MASK dsc_dev.security.fn_mask_price;
```
The functions combine **group membership** (`is_account_group_member`) with a **mapping table**
(`security.user_entitlements`, matched on `current_user()`). The mapping-table pattern is what makes region-level rules
manageable at scale, and it lets you demo every persona on a single-user Free Edition workspace.

The secure table is refreshed with `INSERT OVERWRITE`, which keeps the table object and its policies. If a runtime refuses the write while
policies are attached, the publish notebook detaches the policies, writes and re-applies them from the version-controlled SQL.

## Alternative: dynamic view
`gold.v_supplier_pricing_dynamic` (`05_dynamic_view_alternative.sql`) applies the same logic inside a view.

| | Row filter + masks | Dynamic view |
|---|---|---|
| Policy follows the table everywhere (SQL, notebooks, BI, Delta Sharing) | yes | only through the view |
| Users can query the base table directly | yes, safely | no, needs a separate base table |
| Best for | governed gold tables | quick prototypes, complex per-query logic |

## Pipeline-native option (for reference)
Lakeflow pipelines can attach policies directly to a materialized view or streaming table:
```python
@dlt.table(
    name="dsc_dev.gold.supplier_pricing_policy_mv",
    schema="""sku STRING, supplier_name STRING, procurement_region STRING,
              unit_price DECIMAL(18,2) MASK dsc_dev.security.fn_mask_price""",
    row_filter="ROW FILTER dsc_dev.security.fn_supplier_row_filter ON (procurement_region)",
)
```
The POC uses the published-table approach because it works the same on every edition. Switch if your workspace supports the native option.

## Demo
Run `src/notebooks/04_analytics/02_security_demo.py`. It switches your own entitlement through 4 personas.

## Setting up real groups (optional on Free Edition)
**Settings > Identity and access > Groups > Add group** for the 4 `dsc_*` groups. Add users, then run the
`security_grants` task of `dsc_setup_job`. In production these groups come from Entra ID through SCIM.
