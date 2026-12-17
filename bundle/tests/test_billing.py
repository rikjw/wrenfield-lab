"""Unit tests for the billing maths. Run:  pytest -q   (from the bundle folder)"""
from datetime import datetime
from decimal import Decimal

from wren_billing.transforms import clean_readings, daily_charges

READ_SCHEMA = "meter_id string, read_at timestamp, kwh decimal(9,3), loaded_at timestamp"
T0 = datetime(2024, 3, 1, 0, 0)
L1, L2 = datetime(2024, 3, 2, 6, 0), datetime(2024, 3, 3, 6, 0)


def test_clean_readings_drops_duplicates_nulls_and_impossible_values(spark):
    rows = [("M1", T0, Decimal("0.200"), L1),
            ("M1", T0, Decimal("0.200"), L2),      # duplicate sent again later
            (None, T0, Decimal("0.300"), L1),      # no meter id
            ("M2", T0, Decimal("9999.000"), L1)]   # impossible reading
    out = clean_readings(spark.createDataFrame(rows, READ_SCHEMA)).collect()
    assert [(r.meter_id, r.loaded_at) for r in out] == [("M1", L1)]


def test_daily_charge_is_units_times_rate_plus_standing_charge(spark):
    readings = spark.createDataFrame([("M1", T0, Decimal("10.000"), L1), ("M1", datetime(2024, 3, 1, 0, 30), Decimal("2.000"), L1)], READ_SCHEMA)
    customers = spark.createDataFrame([("C1", "M1", "FLEX1")], "customer_id string, meter_id string, tariff_code string")
    tariffs = spark.createDataFrame([("FLEX1", Decimal("24.86"), Decimal("60.10"))],
                                    "tariff_code string, unit_rate_p decimal(6,2), standing_charge_p decimal(6,2)")
    row = daily_charges(readings, customers, tariffs).collect()[0]
    assert row.energy_gbp == Decimal("2.98")      # 12 kWh x 24.86p = 298.32p
    assert row.standing_gbp == Decimal("0.60")    # 60.10p a day
    assert row.total_gbp == Decimal("3.58")


def test_money_is_decimal_not_double(spark):
    readings = spark.createDataFrame([("M1", T0, Decimal("0.100"), L1), ("M1", datetime(2024, 3, 1, 0, 30), Decimal("0.200"), L1)], READ_SCHEMA)
    customers = spark.createDataFrame([("C1", "M1", "FLEX1")], "customer_id string, meter_id string, tariff_code string")
    tariffs = spark.createDataFrame([("FLEX1", Decimal("100.00"), Decimal("0.00"))],
                                    "tariff_code string, unit_rate_p decimal(6,2), standing_charge_p decimal(6,2)")
    out = daily_charges(readings, customers, tariffs)
    assert dict(out.dtypes)["total_gbp"] == "decimal(10,2)"
    assert out.collect()[0].total_gbp == Decimal("0.30")   # with DOUBLE this is 0.30000000000000004 before rounding
