# Databricks notebook source
# MAGIC %md
# MAGIC # 04-02 · Fine-grained security demo (row filters + column masks)
# MAGIC Free Edition gives you one user, so we switch *your own* entitlement in
# MAGIC `security.user_entitlements` and re-query `gold.supplier_pricing_secure` each time.
# MAGIC In a real workspace you'd add people to the account groups instead (docs/security.md).
# MAGIC
# MAGIC | Persona | Rows visible | Prices |
# MAGIC |---|---|---|
# MAGIC | no entitlement | none | - |
# MAGIC | DEMAND_PLANNER | all suppliers | masked (NULL / REDACTED) |
# MAGIC | PROCUREMENT_OFFICER, region APJ | APJ suppliers only | visible |
# MAGIC | PROCUREMENT_OFFICER, region ALL | all suppliers | visible |

# COMMAND ----------

dbutils.widgets.text("catalog", "dsc_dev", "Catalog")
CATALOG = dbutils.widgets.get("catalog").strip()
ME = spark.sql("SELECT current_user()").first()[0]
ENT = f"{CATALOG}.security.user_entitlements"
SECURE = f"{CATALOG}.gold.supplier_pricing_secure"
print("current user:", ME)


def become(role=None, region=None):
    spark.sql(f"DELETE FROM {ENT} WHERE principal = '{ME}'")
    if role:
        spark.sql(f"""INSERT INTO {ENT} VALUES ('{ME}', '{role}', {f"'{region}'" if region else 'NULL'},
                       'security_demo', current_timestamp())""")
    print(f"--> now acting as: {role or 'NO ENTITLEMENT'} {region or ''}")


def show():
    display(spark.sql(f"""
      SELECT procurement_region, count(*) AS rows, count(unit_price) AS visible_prices,
             max(contract_tier) AS sample_tier, round(avg(unit_price),2) AS avg_unit_price
      FROM {SECURE} GROUP BY procurement_region ORDER BY 1"""))

# COMMAND ----------

become(None)
show()

# COMMAND ----------

become("DEMAND_PLANNER")
show()

# COMMAND ----------

become("PROCUREMENT_OFFICER", "APJ")
show()

# COMMAND ----------

become("PROCUREMENT_OFFICER", "ALL")
show()

# COMMAND ----------

# MAGIC %md ### Inspect the policies attached to the table

# COMMAND ----------

display(spark.sql(f"DESCRIBE TABLE EXTENDED {SECURE}"))

# COMMAND ----------

# Leave yourself as a data engineer so scheduled jobs keep working
become("DATA_ENGINEER")
