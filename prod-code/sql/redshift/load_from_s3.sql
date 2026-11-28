-- ============================================================================
-- Enterprise Solar Fleet Data Platform
-- Redshift Data Loading from S3 Gold Published Layer
-- Resolves: DEF-27 (Redshift COPY manifest loading), DEF-44 (Idempotent replay & history preservation)
--
-- Note: Redshift Serverless supports IAM_ROLE default (configured on the namespace).
-- When loading Parquet files, COPY reads the partition prefix directly or via MANIFEST:
-- Option A (Prefix): FROM 's3://${S3_BUCKET}/gold/published/<table_name>/run_${RUN_ID}/data/' FORMAT AS PARQUET;
-- Option B (Manifest): FROM 's3://${S3_BUCKET}/gold/published/<table_name>/run_${RUN_ID}/manifest.json' FORMAT AS PARQUET MANIFEST;
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. Load Dimensions (Immutable Replay & SCD2 History Preservation)
-- ----------------------------------------------------------------------------

-- Load dim_date (Atomic Staging Swap - Zero TRUNCATE on Serving)
CREATE TEMP TABLE staging_dim_date (LIKE solar_analytics.dim_date);

COPY staging_dim_date
FROM 's3://${S3_BUCKET}/gold/published/dim_date/run_${RUN_ID}/data/'
IAM_ROLE default
FORMAT AS PARQUET;

BEGIN TRANSACTION;
DELETE FROM solar_analytics.dim_date
USING staging_dim_date
WHERE solar_analytics.dim_date.date_key = staging_dim_date.date_key;

INSERT INTO solar_analytics.dim_date
SELECT * FROM staging_dim_date;
END TRANSACTION;

DROP TABLE staging_dim_date;

-- Load dim_site (SCD Type 2 merge preserving historical versions)
CREATE TEMP TABLE staging_dim_site (LIKE solar_analytics.dim_site);

COPY staging_dim_site
FROM 's3://${S3_BUCKET}/gold/published/dim_site/run_${RUN_ID}/data/'
IAM_ROLE default
FORMAT AS PARQUET;

BEGIN TRANSACTION;
DELETE FROM solar_analytics.dim_site
USING staging_dim_site
WHERE solar_analytics.dim_site.site_key = staging_dim_site.site_key
  AND solar_analytics.dim_site.effective_from = staging_dim_site.effective_from;

INSERT INTO solar_analytics.dim_site
SELECT * FROM staging_dim_site;
END TRANSACTION;

DROP TABLE staging_dim_site;

-- Load dim_equipment
CREATE TEMP TABLE staging_dim_equipment (LIKE solar_analytics.dim_equipment);

COPY staging_dim_equipment
FROM 's3://${S3_BUCKET}/gold/published/dim_equipment/run_${RUN_ID}/data/'
IAM_ROLE default
FORMAT AS PARQUET;

BEGIN TRANSACTION;
DELETE FROM solar_analytics.dim_equipment
USING staging_dim_equipment
WHERE solar_analytics.dim_equipment.equipment_key = staging_dim_equipment.equipment_key;

INSERT INTO solar_analytics.dim_equipment
SELECT * FROM staging_dim_equipment;
END TRANSACTION;

DROP TABLE staging_dim_equipment;

-- Load bridge_site_weather_location (Deterministic Multi-Site Mapping)
CREATE TEMP TABLE staging_bridge_site_weather_location (LIKE solar_analytics.bridge_site_weather_location);

COPY staging_bridge_site_weather_location
FROM 's3://${S3_BUCKET}/gold/published/bridge_site_weather_location/run_${RUN_ID}/data/'
IAM_ROLE default
FORMAT AS PARQUET;

BEGIN TRANSACTION;
DELETE FROM solar_analytics.bridge_site_weather_location
USING staging_bridge_site_weather_location
WHERE solar_analytics.bridge_site_weather_location.site_key = staging_bridge_site_weather_location.site_key
  AND solar_analytics.bridge_site_weather_location.weather_location_key = staging_bridge_site_weather_location.weather_location_key
  AND solar_analytics.bridge_site_weather_location.effective_from = staging_bridge_site_weather_location.effective_from;

INSERT INTO solar_analytics.bridge_site_weather_location
SELECT * FROM staging_bridge_site_weather_location;
END TRANSACTION;

DROP TABLE staging_bridge_site_weather_location;

-- ----------------------------------------------------------------------------
-- 2. Load Fact Tables (Idempotent Staging Table & Delete-Insert Fact Grain Merge)
-- Merges on exact business fact grains to allow partial intra-day intervals and replay safety.
-- ----------------------------------------------------------------------------

-- Load fact_plant_daily (Grain: site_key + date_key)
CREATE TEMP TABLE staging_fact_plant_daily (LIKE solar_analytics.fact_plant_daily);

COPY staging_fact_plant_daily
FROM 's3://${S3_BUCKET}/gold/published/fact_plant_daily/run_${RUN_ID}/data/'
IAM_ROLE default
FORMAT AS PARQUET;

BEGIN TRANSACTION;
DELETE FROM solar_analytics.fact_plant_daily
USING staging_fact_plant_daily
WHERE solar_analytics.fact_plant_daily.site_key = staging_fact_plant_daily.site_key
  AND solar_analytics.fact_plant_daily.date_key = staging_fact_plant_daily.date_key;

INSERT INTO solar_analytics.fact_plant_daily
SELECT * FROM staging_fact_plant_daily;
END TRANSACTION;

DROP TABLE staging_fact_plant_daily;

-- Load fact_energy_loss (Grain: site_key + date_key)
CREATE TEMP TABLE staging_fact_energy_loss (LIKE solar_analytics.fact_energy_loss);

COPY staging_fact_energy_loss
FROM 's3://${S3_BUCKET}/gold/published/fact_energy_loss/run_${RUN_ID}/data/'
IAM_ROLE default
FORMAT AS PARQUET;

BEGIN TRANSACTION;
DELETE FROM solar_analytics.fact_energy_loss
USING staging_fact_energy_loss
WHERE solar_analytics.fact_energy_loss.site_key = staging_fact_energy_loss.site_key
  AND solar_analytics.fact_energy_loss.date_key = staging_fact_energy_loss.date_key;

INSERT INTO solar_analytics.fact_energy_loss
SELECT * FROM staging_fact_energy_loss;
END TRANSACTION;

DROP TABLE staging_fact_energy_loss;

-- Load fact_equipment_performance (Grain: equipment_key + date_key)
CREATE TEMP TABLE staging_fact_equipment_performance (LIKE solar_analytics.fact_equipment_performance);

COPY staging_fact_equipment_performance
FROM 's3://${S3_BUCKET}/gold/published/fact_equipment_performance/run_${RUN_ID}/data/'
IAM_ROLE default
FORMAT AS PARQUET;

BEGIN TRANSACTION;
DELETE FROM solar_analytics.fact_equipment_performance
USING staging_fact_equipment_performance
WHERE (solar_analytics.fact_equipment_performance.equipment_key = staging_fact_equipment_performance.equipment_key
       OR (solar_analytics.fact_equipment_performance.equipment_key IS NULL AND staging_fact_equipment_performance.equipment_key IS NULL))
  AND solar_analytics.fact_equipment_performance.date_key = staging_fact_equipment_performance.date_key;

INSERT INTO solar_analytics.fact_equipment_performance
SELECT * FROM staging_fact_equipment_performance;
END TRANSACTION;

DROP TABLE staging_fact_equipment_performance;

-- Load fact_weather_hourly (Grain: weather_location_key + event_timestamp_utc)
CREATE TEMP TABLE staging_fact_weather_hourly (LIKE solar_analytics.fact_weather_hourly);

COPY staging_fact_weather_hourly
FROM 's3://${S3_BUCKET}/gold/published/fact_weather_hourly/run_${RUN_ID}/data/'
IAM_ROLE default
FORMAT AS PARQUET;

BEGIN TRANSACTION;
DELETE FROM solar_analytics.fact_weather_hourly
USING staging_fact_weather_hourly
WHERE solar_analytics.fact_weather_hourly.weather_location_key = staging_fact_weather_hourly.weather_location_key
  AND solar_analytics.fact_weather_hourly.event_timestamp_utc = staging_fact_weather_hourly.event_timestamp_utc;

INSERT INTO solar_analytics.fact_weather_hourly
SELECT * FROM staging_fact_weather_hourly;
END TRANSACTION;

DROP TABLE staging_fact_weather_hourly;

-- Load fact_generation_interval (Grain: site_key + equipment_key + event_timestamp_utc)
CREATE TEMP TABLE staging_fact_generation_interval (LIKE solar_analytics.fact_generation_interval);

COPY staging_fact_generation_interval
FROM 's3://${S3_BUCKET}/gold/published/fact_generation_interval/run_${RUN_ID}/data/'
IAM_ROLE default
FORMAT AS PARQUET;

BEGIN TRANSACTION;
DELETE FROM solar_analytics.fact_generation_interval
USING staging_fact_generation_interval
WHERE solar_analytics.fact_generation_interval.site_key = staging_fact_generation_interval.site_key
  AND solar_analytics.fact_generation_interval.event_timestamp_utc = staging_fact_generation_interval.event_timestamp_utc
  AND (solar_analytics.fact_generation_interval.equipment_key = staging_fact_generation_interval.equipment_key 
       OR (solar_analytics.fact_generation_interval.equipment_key IS NULL AND staging_fact_generation_interval.equipment_key IS NULL));

INSERT INTO solar_analytics.fact_generation_interval
SELECT * FROM staging_fact_generation_interval;
END TRANSACTION;

DROP TABLE staging_fact_generation_interval;

-- Load fact_eia_state_monthly (Grain: state_code + year_month + sector_id + fuel_type_id)
CREATE TEMP TABLE staging_fact_eia_state_monthly (LIKE solar_analytics.fact_eia_state_monthly);

COPY staging_fact_eia_state_monthly
FROM 's3://${S3_BUCKET}/gold/published/fact_eia_state_monthly/run_${RUN_ID}/manifest.json'
IAM_ROLE default
FORMAT AS PARQUET
MANIFEST;

BEGIN TRANSACTION;
DELETE FROM solar_analytics.fact_eia_state_monthly
USING staging_fact_eia_state_monthly
WHERE solar_analytics.fact_eia_state_monthly.state_code = staging_fact_eia_state_monthly.state_code
  AND solar_analytics.fact_eia_state_monthly.year_month = staging_fact_eia_state_monthly.year_month
  AND solar_analytics.fact_eia_state_monthly.sector_id = staging_fact_eia_state_monthly.sector_id
  AND solar_analytics.fact_eia_state_monthly.fuel_type_id = staging_fact_eia_state_monthly.fuel_type_id;

INSERT INTO solar_analytics.fact_eia_state_monthly
SELECT * FROM staging_fact_eia_state_monthly;
END TRANSACTION;

DROP TABLE staging_fact_eia_state_monthly;

-- Load fact_utility_rates_monthly (Grain: state_code + year_month + sector_id)
CREATE TEMP TABLE staging_fact_utility_rates_monthly (LIKE solar_analytics.fact_utility_rates_monthly);

COPY staging_fact_utility_rates_monthly
FROM 's3://${S3_BUCKET}/gold/published/fact_utility_rates_monthly/run_${RUN_ID}/manifest.json'
IAM_ROLE default
FORMAT AS PARQUET
MANIFEST;

BEGIN TRANSACTION;
DELETE FROM solar_analytics.fact_utility_rates_monthly
USING staging_fact_utility_rates_monthly
WHERE solar_analytics.fact_utility_rates_monthly.state_code = staging_fact_utility_rates_monthly.state_code
  AND solar_analytics.fact_utility_rates_monthly.year_month = staging_fact_utility_rates_monthly.year_month
  AND solar_analytics.fact_utility_rates_monthly.sector_id = staging_fact_utility_rates_monthly.sector_id;

INSERT INTO solar_analytics.fact_utility_rates_monthly
SELECT * FROM staging_fact_utility_rates_monthly;
END TRANSACTION;

DROP TABLE staging_fact_utility_rates_monthly;

