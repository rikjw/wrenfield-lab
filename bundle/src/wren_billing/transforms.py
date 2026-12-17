"""Pure DataFrame-in, DataFrame-out functions used by the billing notebooks and pipelines."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

MAX_KWH_PER_HALF_HOUR = 50


def clean_readings(readings: DataFrame) -> DataFrame:
    """Valid readings only, one row per meter per half hour (the earliest loaded wins)."""
    w = Window.partitionBy("meter_id", "read_at").orderBy("loaded_at")
    return (readings
            .filter(F.col("meter_id").isNotNull())
            .filter(F.col("kwh").between(0, MAX_KWH_PER_HALF_HOUR))
            .withColumn("_rn", F.row_number().over(w))
            .filter("_rn = 1").drop("_rn"))


def daily_charges(readings: DataFrame, customers: DataFrame, tariffs: DataFrame) -> DataFrame:
    """One row per customer per day: kWh x unit rate + the standing charge, in pounds, as DECIMAL(10,2)."""
    usage = (readings.groupBy("meter_id", F.to_date("read_at").alias("charge_date"))
             .agg(F.sum("kwh").alias("kwh")))
    joined = usage.join(customers.select("customer_id", "meter_id", "tariff_code"), "meter_id") \
                  .join(tariffs.select("tariff_code", "unit_rate_p", "standing_charge_p"), "tariff_code")
    energy = F.round(F.col("kwh") * F.col("unit_rate_p") / 100, 2).cast("decimal(10,2)")
    standing = F.round(F.col("standing_charge_p") / 100, 2).cast("decimal(10,2)")
    return joined.select("customer_id", "charge_date", "tariff_code", "kwh",
                         energy.alias("energy_gbp"), standing.alias("standing_gbp"),
                         (energy + standing).cast("decimal(10,2)").alias("total_gbp"))


def ev_cost(sessions: DataFrame, unit_rate_p: float) -> DataFrame:
    """Capstone: daily EV charging cost per customer at one unit rate (pence per kWh)."""
    return (sessions.groupBy("customer_id", F.to_date("started_at").alias("charge_date"))
            .agg(F.count("*").alias("sessions"), F.sum("kwh").alias("kwh"))
            .withColumn("cost_gbp", F.round(F.col("kwh") * F.lit(unit_rate_p) / 100, 2).cast("decimal(10,2)")))
