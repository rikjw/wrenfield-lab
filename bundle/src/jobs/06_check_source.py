# Databricks notebook source
# MAGIC %md
# MAGIC # Check the meter vendor's feed (flaky on purpose)
# MAGIC The first attempt of each run fails, like a source that times out now and then. A task retry succeeds.

# COMMAND ----------

dbutils.widgets.text("catalog", "wrenfield_dev")
catalog = dbutils.widgets.get("catalog")

dbutils.widgets.text("attempt_marker", f"/Volumes/{catalog}/ops/checkpoints/flaky_source_marker")
marker = dbutils.widgets.get("attempt_marker")
try:
    dbutils.fs.ls(marker)
    dbutils.fs.rm(marker)
    print("Source answered on this attempt")
except Exception:
    dbutils.fs.put(marker, "first attempt failed", overwrite=True)
    raise TimeoutError("Meter vendor feed did not answer (simulated) - a retry should work")
