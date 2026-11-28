-- ============================================================================
-- Enterprise Solar Fleet Data Platform
-- Automated Data Quality & Integrity Validation Queries
-- Resolves: DEF-30 (Validation SQL scripts are empty or incomplete)
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. Check for NULLs in Primary & Surrogate Keys
-- ----------------------------------------------------------------------------

-- Key columns in fact_generation_interval
SELECT 'fact_generation_interval_null_keys' AS check_name, COUNT(*) AS violation_count
FROM solar_analytics.fact_generation_interval
WHERE site_key IS NULL OR date_key IS NULL OR event_timestamp_utc IS NULL;

-- Key columns in fact_plant_daily
SELECT 'fact_plant_daily_null_keys' AS check_name, COUNT(*) AS violation_count
FROM solar_analytics.fact_plant_daily
WHERE site_key IS NULL OR date_key IS NULL;

-- Key columns in fact_energy_loss
SELECT 'fact_energy_loss_null_keys' AS check_name, COUNT(*) AS violation_count
FROM solar_analytics.fact_energy_loss
WHERE site_key IS NULL OR date_key IS NULL;

-- Key columns in fact_weather_hourly
SELECT 'fact_weather_hourly_null_keys' AS check_name, COUNT(*) AS violation_count
FROM solar_analytics.fact_weather_hourly
WHERE weather_location_key IS NULL OR date_key IS NULL OR event_timestamp_utc IS NULL;


-- ----------------------------------------------------------------------------
-- 2. Referential Integrity Checks (Orphan Records)
-- ----------------------------------------------------------------------------

-- Check orphan site keys in fact_plant_daily
SELECT 'orphan_sites_in_plant_daily' AS check_name, COUNT(*) AS violation_count
FROM solar_analytics.fact_plant_daily p
LEFT JOIN solar_analytics.dim_site s ON p.site_key = s.site_key
WHERE s.site_key IS NULL;

-- Check orphan date keys in fact_plant_daily
SELECT 'orphan_dates_in_plant_daily' AS check_name, COUNT(*) AS violation_count
FROM solar_analytics.fact_plant_daily p
LEFT JOIN solar_analytics.dim_date d ON p.date_key = d.date_key
WHERE d.date_key IS NULL;

-- Check orphan equipment keys in fact_equipment_performance
SELECT 'orphan_equipment_in_performance' AS check_name, COUNT(*) AS violation_count
FROM solar_analytics.fact_equipment_performance ep
LEFT JOIN solar_analytics.dim_equipment e ON ep.equipment_key = e.equipment_key
WHERE e.equipment_key IS NULL;


-- ----------------------------------------------------------------------------
-- 3. Uniqueness Checks (Primary Grain Uniqueness)
-- ----------------------------------------------------------------------------

-- Uniqueness in fact_plant_daily (Grain: site_key + date_key)
SELECT
    'duplicate_grain_plant_daily' AS check_name,
    site_key,
    date_key,
    COUNT(*) AS occurrences
FROM solar_analytics.fact_plant_daily
GROUP BY site_key, date_key
HAVING COUNT(*) > 1;

-- Uniqueness in fact_energy_loss (Grain: site_key + date_key)
SELECT
    'duplicate_grain_energy_loss' AS check_name,
    site_key,
    date_key,
    COUNT(*) AS occurrences
FROM solar_analytics.fact_energy_loss
GROUP BY site_key, date_key
HAVING COUNT(*) > 1;

-- Uniqueness in fact_generation_interval (Grain: site_key + equipment_key + timestamp)
SELECT
    'duplicate_grain_generation_interval' AS check_name,
    site_key,
    equipment_key,
    event_timestamp_utc,
    COUNT(*) AS occurrences
FROM solar_analytics.fact_generation_interval
GROUP BY site_key, equipment_key, event_timestamp_utc
HAVING COUNT(*) > 1;


-- ----------------------------------------------------------------------------
-- 4. Physical & Domain Range Boundary Checks
-- ----------------------------------------------------------------------------

-- Out-of-bounds Performance Ratio (PR must be within [0.0, 1.2])
SELECT 'out_of_bounds_pr' AS check_name, COUNT(*) AS violation_count
FROM solar_analytics.fact_plant_daily
WHERE performance_ratio < 0.0 OR performance_ratio > 1.20;

-- Out-of-bounds Inverter Efficiency (Efficiency must be within [0.0, 1.0])
SELECT 'out_of_bounds_inverter_eff' AS check_name, COUNT(*) AS violation_count
FROM solar_analytics.fact_generation_interval
WHERE inverter_efficiency IS NOT NULL AND (inverter_efficiency < 0.0 OR inverter_efficiency > 1.0);

-- Negative Generation or Loss (Energy cannot be negative)
SELECT 'negative_generation_or_loss' AS check_name, COUNT(*) AS violation_count
FROM solar_analytics.fact_energy_loss
WHERE expected_generation_kwh < 0.0 OR actual_generation_kwh < 0.0 OR energy_loss_kwh < 0.0;

-- Impossible Irradiance (GHI/POA > 1500 W/m² or < 0 W/m²)
SELECT 'impossible_irradiance' AS check_name, COUNT(*) AS violation_count
FROM solar_analytics.fact_generation_interval
WHERE poa_irradiance < 0.0 OR poa_irradiance > 1500.0;

-- Future timestamps
SELECT 'future_timestamps_detected' AS check_name, COUNT(*) AS violation_count
FROM solar_analytics.fact_generation_interval
WHERE event_timestamp_utc > SYSDATE;
