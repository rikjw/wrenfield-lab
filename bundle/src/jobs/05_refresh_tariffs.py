# Databricks notebook source
# MAGIC %md
# MAGIC # Tariff refresh (a separate job, called by the nightly job with a "Run job" task)
# MAGIC Reloads tariffs and rebuilds the current-rate dimension.

# COMMAND ----------

dbutils.widgets.text("catalog", "wrenfield_dev")
catalog = dbutils.widgets.get("catalog")

spark.sql(f"""CREATE OR REPLACE TABLE {catalog}.bronze.tariffs AS
             SELECT *, _metadata.file_name AS source_file, current_timestamp() AS loaded_at
             FROM read_files('/Volumes/{catalog}/landing/raw/tariffs/', format => 'csv', header => true)""")
spark.sql(f"""CREATE OR REPLACE TABLE {catalog}.gold.dim_tariff COMMENT 'Current tariff rates' AS
             SELECT tariff_code, tariff_name, CAST(unit_rate_p AS DECIMAL(6,2)) AS unit_rate_p,
                    CAST(standing_charge_p AS DECIMAL(6,2)) AS standing_charge_p
             FROM {catalog}.bronze.tariffs WHERE valid_to = '9999-12-31'""")
dbutils.notebook.exit(str(spark.table(f"{catalog}.gold.dim_tariff").count()) + " tariffs")
