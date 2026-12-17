# Databricks notebook source
# MAGIC %md
# MAGIC # Nightly billing 2/4: clean the day's readings into silver
# MAGIC Valid rows only, one per meter per half hour. MERGE makes a rerun safe (no duplicates).

# COMMAND ----------

import json
dbutils.widgets.text("catalog", "wrenfield_dev")
catalog = dbutils.widgets.get("catalog")
dbutils.widgets.text("run_date", "2024-03-21")
run_date = dbutils.widgets.get("run_date")

# COMMAND ----------

spark.sql(f"""
  MERGE INTO {catalog}.silver.readings_clean AS t
  USING (
    SELECT meter_id, region, CAST(read_at AS TIMESTAMP_NTZ) AS read_at, coalesce(kwh, kwh_import) AS kwh, source_file, loaded_at
    FROM {catalog}.bronze.readings_daily
    WHERE to_date(read_at) = DATE'{run_date}' AND meter_id IS NOT NULL AND coalesce(kwh, kwh_import) BETWEEN 0 AND 50
    QUALIFY row_number() OVER (PARTITION BY meter_id, read_at ORDER BY loaded_at) = 1
  ) AS s
  ON t.meter_id = s.meter_id AND t.read_at = s.read_at
  WHEN NOT MATCHED THEN INSERT (meter_id, region, read_at, kwh, source_file, loaded_at)
    VALUES (s.meter_id, s.region, s.read_at, s.kwh, s.source_file, s.loaded_at)""")
rows = spark.sql(f"SELECT count(*) AS n FROM {catalog}.silver.readings_clean WHERE to_date(read_at) = DATE'{run_date}'").first()["n"]
dbutils.notebook.exit(json.dumps({"status": "OK", "run_date": run_date, "silver_rows": rows}))
