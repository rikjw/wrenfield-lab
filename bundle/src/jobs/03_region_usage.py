# Databricks notebook source
# MAGIC %md
# MAGIC # Nightly billing 3/4: usage for one region
# MAGIC Parameters `run_date` and `region`. The job runs this once per region (a for-each task).

# COMMAND ----------

import json
dbutils.widgets.text("catalog", "wrenfield_dev")
catalog = dbutils.widgets.get("catalog")
dbutils.widgets.text("run_date", "2024-03-21")
dbutils.widgets.text("region", "NORTH")
run_date, region = dbutils.widgets.get("run_date"), dbutils.widgets.get("region")

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {catalog}.gold.region_usage_daily
             (region STRING, usage_date DATE, meters BIGINT, kwh DECIMAL(14,3), updated_at TIMESTAMP)""")
spark.sql(f"""
  MERGE INTO {catalog}.gold.region_usage_daily AS t
  USING (SELECT region, to_date(read_at) AS usage_date, count(DISTINCT meter_id) AS meters, sum(kwh) AS kwh
         FROM {catalog}.silver.readings_clean
         WHERE region = '{region}' AND to_date(read_at) = DATE'{run_date}'
         GROUP BY ALL) AS s
  ON t.region = s.region AND t.usage_date = s.usage_date
  WHEN MATCHED THEN UPDATE SET meters = s.meters, kwh = s.kwh, updated_at = current_timestamp()
  WHEN NOT MATCHED THEN INSERT (region, usage_date, meters, kwh, updated_at)
    VALUES (s.region, s.usage_date, s.meters, s.kwh, current_timestamp())""")
dbutils.notebook.exit(json.dumps({"status": "OK", "region": region}))
