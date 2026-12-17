# Databricks notebook source
# MAGIC %md
# MAGIC # Nightly billing 4/4: each customer's charge for the day
# MAGIC kWh x unit rate + the standing charge, using the customer's tariff. Money is DECIMAL.

# COMMAND ----------

import json
dbutils.widgets.text("catalog", "wrenfield_dev")
catalog = dbutils.widgets.get("catalog")
dbutils.widgets.text("run_date", "2024-03-21")
run_date = dbutils.widgets.get("run_date")

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {catalog}.gold.daily_charges
             (customer_id STRING, charge_date DATE, kwh DECIMAL(10,3), tariff_code STRING,
              energy_gbp DECIMAL(10,2), standing_gbp DECIMAL(10,2), total_gbp DECIMAL(10,2), updated_at TIMESTAMP)""")
spark.sql(f"""
  MERGE INTO {catalog}.gold.daily_charges AS t
  USING (
    SELECT c.customer_id, DATE'{run_date}' AS charge_date, sum(r.kwh) AS kwh, c.tariff_code,
           CAST(round(sum(r.kwh) * t.unit_rate_p / 100, 2) AS DECIMAL(10,2)) AS energy_gbp,
           CAST(round(t.standing_charge_p / 100, 2) AS DECIMAL(10,2)) AS standing_gbp
    FROM {catalog}.silver.readings_clean r
    JOIN {catalog}.silver.customers c ON c.meter_id = r.meter_id
    JOIN {catalog}.gold.dim_tariff t ON t.tariff_code = c.tariff_code
    WHERE to_date(r.read_at) = DATE'{run_date}'
    GROUP BY c.customer_id, c.tariff_code, t.unit_rate_p, t.standing_charge_p
  ) AS s
  ON t.customer_id = s.customer_id AND t.charge_date = s.charge_date
  WHEN MATCHED THEN UPDATE SET kwh = s.kwh, energy_gbp = s.energy_gbp, standing_gbp = s.standing_gbp,
                               total_gbp = s.energy_gbp + s.standing_gbp, updated_at = current_timestamp()
  WHEN NOT MATCHED THEN INSERT (customer_id, charge_date, kwh, tariff_code, energy_gbp, standing_gbp, total_gbp, updated_at)
    VALUES (s.customer_id, s.charge_date, s.kwh, s.tariff_code, s.energy_gbp, s.standing_gbp, s.energy_gbp + s.standing_gbp, current_timestamp())""")
n = spark.sql(f"SELECT count(*) n, sum(total_gbp) gbp FROM {catalog}.gold.daily_charges WHERE charge_date = DATE'{run_date}'").first()
dbutils.notebook.exit(json.dumps({"status": "OK", "customers": n["n"], "total_gbp": str(n["gbp"])}))
