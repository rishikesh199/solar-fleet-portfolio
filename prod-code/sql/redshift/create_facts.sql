-- ============================================================================
-- Enterprise Solar Fleet Data Platform
-- Redshift Fact Model DDL (Gold Serving Layer)
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS solar_analytics;

-- Interval Solar Generation Fact Table (Grain: site + equipment + 15-min interval)
CREATE TABLE IF NOT EXISTS solar_analytics.fact_generation_interval (
    site_key INT NOT NULL ENCODE az64,
    system_key INT NOT NULL ENCODE az64,
    equipment_key INT ENCODE az64,
    date_key INT NOT NULL ENCODE az64,
    event_timestamp_utc TIMESTAMP NOT NULL ENCODE az64,
    ac_power_kw FLOAT ENCODE raw,
    dc_power_kw FLOAT ENCODE raw,
    energy_kwh FLOAT ENCODE raw,
    poa_irradiance FLOAT ENCODE raw,
    ambient_temp FLOAT ENCODE raw,
    module_temp FLOAT ENCODE raw,
    inverter_efficiency FLOAT ENCODE raw
)
DISTSTYLE KEY
DISTKEY (site_key)
SORTKEY (date_key, event_timestamp_utc);

-- Hourly Meteorological & Weather Fact Table (Grain: location + hour)
CREATE TABLE IF NOT EXISTS solar_analytics.fact_weather_hourly (
    weather_location_key INT NOT NULL ENCODE az64,
    date_key INT NOT NULL ENCODE az64,
    event_timestamp_utc TIMESTAMP NOT NULL ENCODE az64,
    ghi_w_m2 FLOAT ENCODE raw,
    dni_w_m2 FLOAT ENCODE raw,
    dhi_w_m2 FLOAT ENCODE raw,
    air_temp_c FLOAT ENCODE raw,
    wind_speed_m_s FLOAT ENCODE raw,
    relative_humidity_pct FLOAT ENCODE raw,
    surface_pressure_hpa FLOAT ENCODE raw,
    solar_zenith_deg FLOAT ENCODE raw,
    clearsky_ghi_w_m2 FLOAT ENCODE raw,
    source_system VARCHAR(32) ENCODE zstd
)
DISTSTYLE KEY
DISTKEY (weather_location_key)
SORTKEY (date_key, event_timestamp_utc);

-- Daily Solar Plant Fleet Performance Fact Table (Grain: site + day)
CREATE TABLE IF NOT EXISTS solar_analytics.fact_plant_daily (
    site_key INT NOT NULL ENCODE az64,
    date_key INT NOT NULL ENCODE az64,
    daily_generation_kwh FLOAT ENCODE raw,
    expected_generation_kwh FLOAT ENCODE raw,
    peak_power_kw FLOAT ENCODE raw,
    performance_ratio FLOAT ENCODE raw,
    capacity_factor FLOAT ENCODE raw,
    specific_yield_kwh_kwp FLOAT ENCODE raw,
    avg_irradiance_w_m2 FLOAT ENCODE raw,
    peak_sun_hours FLOAT ENCODE raw,
    availability_pct FLOAT ENCODE raw,
    plant_rank INT ENCODE az64
)
DISTSTYLE KEY
DISTKEY (site_key)
SORTKEY (date_key);

-- Daily Energy Loss & Root-Cause Classification Fact Table (Grain: site + day)
CREATE TABLE IF NOT EXISTS solar_analytics.fact_energy_loss (
    site_key INT NOT NULL ENCODE az64,
    date_key INT NOT NULL ENCODE az64,
    modeled_expected_energy_kwh FLOAT ENCODE raw,
    expected_generation_kwh FLOAT ENCODE raw,
    actual_generation_kwh FLOAT ENCODE raw,
    energy_loss_kwh FLOAT ENCODE raw,
    loss_percentage FLOAT ENCODE raw,
    loss_classification VARCHAR(100) ENCODE lzo,
    calculation_version VARCHAR(20) ENCODE bytedict
)
DISTSTYLE KEY
DISTKEY (site_key)
SORTKEY (date_key);

-- Daily Equipment & Inverter Performance Fact Table (Grain: equipment + day)
CREATE TABLE IF NOT EXISTS solar_analytics.fact_equipment_performance (
    equipment_key INT ENCODE az64,
    date_key INT NOT NULL ENCODE az64,
    daily_generation_kwh FLOAT ENCODE raw,
    avg_efficiency_pct FLOAT ENCODE raw,
    operating_hours FLOAT ENCODE raw,
    max_power_kw FLOAT ENCODE raw,
    anomaly_flag BOOLEAN ENCODE raw,
    anomaly_type VARCHAR(50) ENCODE bytedict
)
DISTSTYLE KEY
DISTKEY (equipment_key)
SORTKEY (date_key);

-- Monthly EIA State Benchmark Fact Table (Grain: state_code + year_month + sector_id + fuel_type_id)
-- Decoupled from 15-minute plant telemetry to maintain dimensional integrity
CREATE TABLE IF NOT EXISTS solar_analytics.fact_eia_state_monthly (
    state_code VARCHAR(10) NOT NULL ENCODE zstd,
    state_name VARCHAR(100) ENCODE zstd,
    year INT NOT NULL ENCODE az64,
    month INT NOT NULL ENCODE az64,
    year_month VARCHAR(7) NOT NULL ENCODE zstd,
    sector_id INT NOT NULL ENCODE az64,
    sector_name VARCHAR(100) ENCODE zstd,
    fuel_type_id VARCHAR(20) NOT NULL ENCODE zstd,
    fuel_type_desc VARCHAR(50) ENCODE zstd,
    generation_thousand_mwh FLOAT ENCODE raw,
    generation_mwh FLOAT ENCODE raw,
    source_key INT NOT NULL ENCODE az64 REFERENCES solar_analytics.dim_source(source_key),
    source_system VARCHAR(32) NOT NULL ENCODE zstd,
    ingestion_run_id VARCHAR(64) ENCODE zstd,
    record_hash VARCHAR(64) ENCODE zstd,
    PRIMARY KEY (state_code, year_month, sector_id, fuel_type_id)
)
DISTSTYLE ALL
SORTKEY (year_month, state_code);

-- Monthly EIA Utility Retail Electricity Rates, Revenue, and Demand Fact Table
-- Decoupled from generation facts to preserve independent dimensional grains
CREATE TABLE IF NOT EXISTS solar_analytics.fact_utility_rates_monthly (
    state_code VARCHAR(10) NOT NULL ENCODE zstd,
    state_name VARCHAR(100) ENCODE zstd,
    year INT NOT NULL ENCODE az64,
    month INT NOT NULL ENCODE az64,
    year_month VARCHAR(7) NOT NULL ENCODE zstd,
    sector_id VARCHAR(20) NOT NULL ENCODE zstd,
    sector_name VARCHAR(100) ENCODE zstd,
    price_cents_per_kwh FLOAT ENCODE raw,
    revenue_million_dollars FLOAT ENCODE raw,
    sales_million_kwh FLOAT ENCODE raw,
    customers_count BIGINT ENCODE az64,
    source_key INT NOT NULL ENCODE az64 REFERENCES solar_analytics.dim_source(source_key),
    source_system VARCHAR(32) NOT NULL ENCODE zstd,
    PRIMARY KEY (state_code, year_month, sector_id)
)
DISTSTYLE ALL
SORTKEY (year_month, state_code);

