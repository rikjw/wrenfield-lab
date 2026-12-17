# Databricks notebook source
# MAGIC %md
# MAGIC # Nightly billing 1/4: load the day's meter file into bronze
# MAGIC Parameter `run_date` (yyyy-MM-dd, or `latest` for the newest file in the folder).
# MAGIC Loads only that day's file with COPY INTO, so a rerun loads nothing twice.
# MAGIC Passes `run_date` and `rows_loaded` to later tasks as **task values**.

# COMMAND ----------

import json
dbutils.widgets.text("catalog", "wrenfield_dev")
catalog = dbutils.widgets.get("catalog")
dbutils.widgets.text("run_date", "2024-03-21")
run_date = dbutils.widgets.get("run_date")
folder = f"/Volumes/{catalog}/landing/raw/meters/"

# COMMAND ----------

# Is the file there? If not, finish cleanly and tell the next tasks there's nothing to do
files = [f.name for f in dbutils.fs.ls(folder)]
if run_date == "latest":   # the newest day in the folder; if it's already loaded, COPY INTO loads 0 rows
    days = sorted(n[9:19] for n in files if n.startswith("readings_"))
    run_date = days[-1] if days else "none"
dbutils.jobs.taskValues.set("run_date", run_date)
if not any(name.startswith(f"readings_{run_date}") for name in files):
    dbutils.jobs.taskValues.set("rows_loaded", 0)
    dbutils.notebook.exit(json.dumps({"status": "NO_FILE", "run_date": run_date, "rows": 0}))

# COMMAND ----------

result = spark.sql(f"""
  COPY INTO {catalog}.bronze.readings_daily
  FROM (SELECT meter_id, region, CAST(read_at AS TIMESTAMP) AS read_at, CAST(kwh AS DECIMAL(9,3)) AS kwh,
               _metadata.file_name AS source_file, current_timestamp() AS loaded_at
        FROM '{folder}')
  FILEFORMAT = CSV
  PATTERN = 'readings_{run_date}*.csv'
  FORMAT_OPTIONS ('header' = 'true')""").first()
rows = int(result["num_inserted_rows"])
dbutils.jobs.taskValues.set("rows_loaded", rows)
dbutils.notebook.exit(json.dumps({"status": "OK", "run_date": run_date, "rows": rows}))
