-- Wrenfield readings pipeline, as code in the bundle.
-- The catalog and schema come from the pipeline settings (bundle variables), so the same code runs in dev and prod.
-- ${landing_meters} is a pipeline configuration value set in resources/readings_pipeline.pipeline.yml.

CREATE OR REFRESH STREAMING TABLE bronze_meter_readings
COMMENT 'Meter readings, loaded incrementally by Auto Loader'
AS SELECT meter_id, region, CAST(read_at AS TIMESTAMP) AS read_at, CAST(kwh AS DECIMAL(9,3)) AS kwh,
          _metadata.file_name AS source_file, current_timestamp() AS loaded_at
   FROM STREAM read_files('${landing_meters}', format => 'csv', header => true,
                          schemaHints => 'meter_id STRING, region STRING, read_at STRING, kwh STRING');

CREATE OR REFRESH MATERIALIZED VIEW silver_meter_readings (
  CONSTRAINT has_meter_id  EXPECT (meter_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT kwh_in_range  EXPECT (kwh BETWEEN 0 AND 50) ON VIOLATION DROP ROW
)
COMMENT 'Valid, deduplicated readings'
AS SELECT DISTINCT meter_id, region, read_at, kwh FROM bronze_meter_readings;

CREATE OR REFRESH MATERIALIZED VIEW gold_region_daily_kwh
COMMENT 'Daily kWh per region'
AS SELECT region, to_date(read_at) AS usage_date, count(DISTINCT meter_id) AS meters, sum(kwh) AS kwh
   FROM silver_meter_readings GROUP BY region, to_date(read_at);
