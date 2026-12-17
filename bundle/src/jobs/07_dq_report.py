# Databricks notebook source
# MAGIC %md
# MAGIC # Daily data-quality record (a scheduled job)

# COMMAND ----------

dbutils.widgets.text("catalog", "wrenfield_dev")
catalog = dbutils.widgets.get("catalog")

spark.sql(f"CREATE TABLE IF NOT EXISTS {catalog}.ops.dq_results (checked_at TIMESTAMP, table_name STRING, check_name STRING, failed_rows BIGINT)")
spark.sql(f"""INSERT INTO {catalog}.ops.dq_results
  SELECT current_timestamp(), 'silver.readings_clean', 'unique meter_id + read_at',
         (SELECT count(*) FROM (SELECT meter_id, read_at FROM {catalog}.silver.readings_clean GROUP BY ALL HAVING count(*) > 1))
  UNION ALL
  SELECT current_timestamp(), 'silver.readings_clean', '48 readings per meter per day',
         (SELECT count(*) FROM (SELECT meter_id, to_date(read_at) FROM {catalog}.silver.readings_clean GROUP BY ALL HAVING count(*) <> 48))""")
