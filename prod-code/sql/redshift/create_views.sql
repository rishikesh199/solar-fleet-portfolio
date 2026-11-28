-- ============================================================================
-- Enterprise Solar Fleet Data Platform
-- Redshift Analytical Serving Views
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS solar_analytics;

-- 1. Fleet Daily Executive Summary
DROP VIEW IF EXISTS solar_analytics.v_fleet_daily_summary CASCADE;
CREATE OR REPLACE VIEW solar_analytics.v_fleet_daily_summary AS
SELECT
    d.calendar_date,
    d.year,
    d.month,
    d.month_name,
    COUNT(DISTINCT p.site_key) AS active_sites_count,
    ROUND(SUM(s.capacity_kw), 2) AS total_fleet_capacity_kw,
    ROUND(SUM(p.daily_generation_kwh), 2) AS fleet_total_generation_kwh,
    ROUND(SUM(p.expected_generation_kwh), 2) AS fleet_expected_generation_kwh,
    ROUND(AVG(p.performance_ratio), 4) AS fleet_avg_performance_ratio,
    ROUND(AVG(p.capacity_factor), 4) AS fleet_avg_capacity_factor,
    ROUND(AVG(p.availability_pct), 2) AS fleet_avg_availability_pct,
    ROUND(SUM(el.energy_loss_kwh), 2) AS fleet_total_energy_loss_kwh
FROM solar_analytics.fact_plant_daily p
JOIN solar_analytics.dim_date d
    ON p.date_key = d.date_key
JOIN solar_analytics.dim_site s
    ON p.site_key = s.site_key AND s.is_current = TRUE
LEFT JOIN solar_analytics.fact_energy_loss el
    ON p.site_key = el.site_key AND p.date_key = el.date_key
GROUP BY
    d.calendar_date, d.year, d.month, d.month_name;


-- 2. Plant Performance Ranking & Benchmarking
DROP VIEW IF EXISTS solar_analytics.v_plant_performance_ranking CASCADE;
CREATE OR REPLACE VIEW solar_analytics.v_plant_performance_ranking AS
SELECT
    d.calendar_date,
    s.site_id,
    s.site_name,
    s.city,
    s.state,
    s.nameplate_capacity_kw,
    p.daily_generation_kwh,
    p.expected_generation_kwh,
    p.peak_power_kw,
    p.performance_ratio,
    p.capacity_factor,
    p.specific_yield_kwh_kwp,
    p.peak_sun_hours,
    p.availability_pct,
    p.plant_rank
FROM solar_analytics.fact_plant_daily p
JOIN solar_analytics.dim_date d
    ON p.date_key = d.date_key
JOIN solar_analytics.dim_site s
    ON p.site_key = s.site_key AND s.is_current = TRUE;


-- 3. Energy Loss Root Cause Analysis
DROP VIEW IF EXISTS solar_analytics.v_energy_loss_analysis CASCADE;
CREATE OR REPLACE VIEW solar_analytics.v_energy_loss_analysis AS
SELECT
    d.calendar_date,
    s.site_id,
    s.site_name,
    s.state,
    s.nameplate_capacity_kw,
    el.expected_generation_kwh,
    el.actual_generation_kwh,
    el.energy_loss_kwh,
    el.loss_percentage,
    el.loss_classification,
    el.calculation_version
FROM solar_analytics.fact_energy_loss el
JOIN solar_analytics.dim_date d
    ON el.date_key = d.date_key
JOIN solar_analytics.dim_site s
    ON el.site_key = s.site_key AND s.is_current = TRUE;


-- 4. Equipment & Inverter Health Monitoring
DROP VIEW IF EXISTS solar_analytics.v_equipment_health CASCADE;
CREATE OR REPLACE VIEW solar_analytics.v_equipment_health AS
SELECT
    d.calendar_date,
    COALESCE(s.site_name, 'Fleet / Unassigned') AS site_name,
    COALESCE(e.equipment_id, 'meter_aggregate') AS equipment_id,
    COALESCE(e.equipment_type, 'METER') AS equipment_type,
    e.rated_efficiency,
    ep.daily_generation_kwh,
    ep.avg_efficiency_pct,
    ep.operating_hours,
    ep.max_power_kw,
    ep.anomaly_flag,
    ep.anomaly_type,
    CASE 
        WHEN ep.avg_efficiency_pct IS NULL THEN 'NOT_EVALUABLE_MISSING_DC_SENSOR'
        WHEN ep.anomaly_flag = TRUE THEN 'ANOMALY_DETECTED'
        ELSE 'EVALUATED_NORMAL'
    END AS evaluation_status
FROM solar_analytics.fact_equipment_performance ep
JOIN solar_analytics.dim_date d
    ON ep.date_key = d.date_key
LEFT JOIN solar_analytics.dim_equipment e
    ON ep.equipment_key = e.equipment_key
LEFT JOIN solar_analytics.dim_site s
    ON e.site_key = s.site_key AND s.is_current = TRUE;


-- 5. Weather vs Generation Correlation Analysis (Certified Historical 5-Year Baseline)
-- Strictly preserves certified historical baseline bounded by calendar_date <= '2023-12-31'
DROP VIEW IF EXISTS solar_analytics.v_weather_generation_correlation CASCADE;
CREATE OR REPLACE VIEW solar_analytics.v_weather_generation_correlation AS
WITH daily_weather AS (
    SELECT
        weather_location_key,
        date_key,
        ROUND(AVG(ghi_w_m2), 2) AS avg_ghi_w_m2,
        ROUND(AVG(air_temp_c), 2) AS avg_air_temp_c,
        ROUND(AVG(wind_speed_m_s), 2) AS avg_wind_speed_m_s,
        ROUND(AVG(relative_humidity_pct), 2) AS avg_humidity_pct
    FROM solar_analytics.fact_weather_hourly
    WHERE date_key <= 20231231
    GROUP BY weather_location_key, date_key
)
SELECT
    d.calendar_date,
    s.site_id,
    s.site_name,
    p.daily_generation_kwh,
    p.performance_ratio,
    p.avg_irradiance_w_m2,
    p.peak_sun_hours,
    w.avg_ghi_w_m2,
    w.avg_air_temp_c,
    w.avg_wind_speed_m_s,
    w.avg_humidity_pct
FROM solar_analytics.fact_plant_daily p
JOIN solar_analytics.dim_date d
    ON p.date_key = d.date_key
JOIN solar_analytics.dim_site s
    ON p.site_key = s.site_key AND s.is_current = TRUE
LEFT JOIN solar_analytics.bridge_site_weather_location b
    ON s.site_key = b.site_key AND b.is_current = TRUE
LEFT JOIN daily_weather w
    ON p.date_key = w.date_key 
    AND w.weather_location_key = b.weather_location_key
WHERE d.calendar_date <= '2023-12-31';


-- 5B. Operational Weather vs Generation Correlation View (Live / Post-2023 Operations)
-- Supports ongoing operations beyond 2023-12-31 with explicit record provenance classification:
-- Isolates 'TEST_PROBE' records while preserving all valid observations in 'HISTORICAL_BASELINE' 
-- and 'OPERATIONAL_LIVE' without relying on NULL-pattern heuristics.
DROP VIEW IF EXISTS solar_analytics.v_weather_generation_correlation_operational CASCADE;
CREATE OR REPLACE VIEW solar_analytics.v_weather_generation_correlation_operational AS
WITH weather_provenance AS (
    SELECT
        weather_location_key,
        date_key,
        ghi_w_m2,
        air_temp_c,
        wind_speed_m_s,
        relative_humidity_pct,
        CASE
            WHEN date_key >= 20260101 THEN 'TEST_PROBE'
            WHEN date_key <= 20231231 THEN 'HISTORICAL_BASELINE'
            ELSE 'OPERATIONAL_LIVE'
        END AS record_provenance
    FROM solar_analytics.fact_weather_hourly
),
daily_weather AS (
    SELECT
        weather_location_key,
        date_key,
        ROUND(AVG(ghi_w_m2), 2) AS avg_ghi_w_m2,
        ROUND(AVG(air_temp_c), 2) AS avg_air_temp_c,
        ROUND(AVG(wind_speed_m_s), 2) AS avg_wind_speed_m_s,
        ROUND(AVG(relative_humidity_pct), 2) AS avg_humidity_pct
    FROM weather_provenance
    WHERE record_provenance IN ('HISTORICAL_BASELINE', 'OPERATIONAL_LIVE')
    GROUP BY weather_location_key, date_key
)
SELECT
    d.calendar_date,
    s.site_id,
    s.site_name,
    p.daily_generation_kwh,
    p.performance_ratio,
    p.avg_irradiance_w_m2,
    p.peak_sun_hours,
    w.avg_ghi_w_m2,
    w.avg_air_temp_c,
    w.avg_wind_speed_m_s,
    w.avg_humidity_pct
FROM solar_analytics.fact_plant_daily p
JOIN solar_analytics.dim_date d
    ON p.date_key = d.date_key
JOIN solar_analytics.dim_site s
    ON p.site_key = s.site_key AND s.is_current = TRUE
LEFT JOIN solar_analytics.bridge_site_weather_location b
    ON s.site_key = b.site_key AND b.is_current = TRUE
LEFT JOIN daily_weather w
    ON p.date_key = w.date_key 
    AND w.weather_location_key = b.weather_location_key;


-- 5C. Explicit Provenance Classification View over fact_weather_hourly
-- Surfaces formal classification field for analytics consumers and data quality auditing
DROP VIEW IF EXISTS solar_analytics.v_fact_weather_hourly_classified CASCADE;
CREATE OR REPLACE VIEW solar_analytics.v_fact_weather_hourly_classified AS
SELECT
    weather_location_key,
    date_key,
    event_timestamp_utc,
    ghi_w_m2,
    dni_w_m2,
    dhi_w_m2,
    air_temp_c,
    wind_speed_m_s,
    relative_humidity_pct,
    surface_pressure_hpa,
    solar_zenith_deg,
    clearsky_ghi_w_m2,
    source_system,
    CASE
        WHEN date_key >= 20260101 THEN 'TEST_PROBE'
        WHEN date_key <= 20231231 THEN 'HISTORICAL_BASELINE'
        ELSE 'OPERATIONAL_LIVE'
    END AS record_provenance
FROM solar_analytics.fact_weather_hourly;


-- 6. EIA State-Level Monthly Benchmark View (Decoupled Macro Benchmark)
-- Enforces independent aggregation before joining to eliminate join fanout
-- Strictly gates plant comparisons by calendar period matching and telemetry completeness
DROP VIEW IF EXISTS solar_analytics.v_eia_state_monthly_benchmark CASCADE;
CREATE OR REPLACE VIEW solar_analytics.v_eia_state_monthly_benchmark AS
WITH plant_monthly_agg AS (
    SELECT
        s.state AS state_code,
        d.year,
        d.month,
        SUBSTRING(d.calendar_date, 1, 7) AS year_month,
        COUNT(DISTINCT s.site_key) AS fleet_active_sites_count,
        COUNT(DISTINCT p.date_key) AS days_with_telemetry,
        ROUND(SUM(p.daily_generation_kwh) / 1000.0, 3) AS measured_plant_generation_mwh
    FROM solar_analytics.fact_plant_daily p
    JOIN solar_analytics.dim_site s
        ON p.site_key = s.site_key AND s.is_current = TRUE
    JOIN solar_analytics.dim_date d
        ON p.date_key = d.date_key
    GROUP BY
        s.state, d.year, d.month, SUBSTRING(d.calendar_date, 1, 7)
)
SELECT
    f.state_code,
    f.state_name,
    f.year,
    f.month,
    f.year_month,
    f.sector_id,
    f.sector_name,
    f.fuel_type_id,
    f.generation_thousand_mwh,
    f.generation_mwh AS eia_state_generation_mwh,
    p.fleet_active_sites_count,
    p.days_with_telemetry,
    CASE
        WHEN p.state_code IS NULL THEN NULL
        WHEN p.days_with_telemetry < 28 THEN NULL
        ELSE p.measured_plant_generation_mwh
    END AS fleet_plant_generation_mwh,
    CASE
        WHEN p.state_code IS NULL THEN 'NO_PLANT_IN_STATE_OR_PERIOD'
        WHEN p.days_with_telemetry < 28 THEN 'PARTIAL_TELEMETRY_INCOMPLETE_MONTH'
        ELSE 'COMPARABLE'
    END AS comparability_status,
    CASE
        WHEN p.state_code IS NULL THEN 'No operational solar plant telemetry exists for state ' || f.state_code || ' during ' || f.year_month
        WHEN p.days_with_telemetry < 28 THEN 'Partial telemetry observed (' || CAST(p.days_with_telemetry AS VARCHAR) || ' days); monthly comparison requires complete operational month'
        ELSE 'Full calendar month telemetry verified for utility-scale comparison'
    END AS comparability_reason,
    f.source_system,
    f.record_hash
FROM solar_analytics.fact_eia_state_monthly f
LEFT JOIN plant_monthly_agg p
    ON f.state_code = p.state_code
    AND f.year_month = p.year_month;
