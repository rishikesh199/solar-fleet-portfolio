-- ============================================================================
-- Enterprise Solar Fleet Data Platform
-- Redshift Dimensional Model DDL (Gold Serving Layer)
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS solar_analytics;

-- Calendar Date Dimension
CREATE TABLE IF NOT EXISTS solar_analytics.dim_date (
    calendar_date VARCHAR(20) NOT NULL ENCODE lzo,
    date_key BIGINT NOT NULL ENCODE raw,
    day_name VARCHAR(20) ENCODE bytedict,
    day_of_month BIGINT ENCODE az64,
    day_of_week BIGINT ENCODE az64,
    is_leap_year BOOLEAN ENCODE raw,
    is_weekend BOOLEAN ENCODE raw,
    month BIGINT ENCODE az64,
    month_name VARCHAR(20) ENCODE bytedict,
    quarter BIGINT ENCODE az64,
    year BIGINT ENCODE az64,
    PRIMARY KEY (date_key)
)
DISTSTYLE ALL
SORTKEY (date_key);

-- Solar Plant / Site Dimension (SCD Type 2)
CREATE TABLE IF NOT EXISTS solar_analytics.dim_site (
    azimuth_deg FLOAT ENCODE raw,
    city VARCHAR(100) ENCODE lzo,
    install_date VARCHAR(20) ENCODE lzo,
    latitude FLOAT ENCODE raw,
    longitude FLOAT ENCODE raw,
    module_type VARCHAR(50) ENCODE bytedict,
    nameplate_capacity_kw FLOAT ENCODE raw,
    site_id VARCHAR(50) NOT NULL ENCODE lzo,
    site_name VARCHAR(100) NOT NULL ENCODE lzo,
    state VARCHAR(10) ENCODE bytedict,
    tilt_deg FLOAT ENCODE raw,
    tracking_type VARCHAR(50) ENCODE bytedict,
    site_key INT NOT NULL ENCODE raw,
    capacity_kw FLOAT ENCODE raw,
    record_hash VARCHAR(64) ENCODE lzo,
    effective_from TIMESTAMP NOT NULL ENCODE az64,
    effective_to TIMESTAMP NOT NULL ENCODE az64,
    is_current BOOLEAN NOT NULL ENCODE raw,
    PRIMARY KEY (site_key)
)
DISTSTYLE ALL
SORTKEY (site_key, is_current);

-- Solar PV System Dimension
CREATE TABLE IF NOT EXISTS solar_analytics.dim_system (
    site_key BIGINT NOT NULL ENCODE az64,
    system_id VARCHAR(50) NOT NULL ENCODE lzo,
    system_key BIGINT NOT NULL ENCODE raw,
    system_name VARCHAR(100) ENCODE lzo,
    system_type VARCHAR(50) ENCODE bytedict,
    PRIMARY KEY (system_key)
)
DISTSTYLE ALL
SORTKEY (system_key);

-- Equipment / Inverter Dimension
CREATE TABLE IF NOT EXISTS solar_analytics.dim_equipment (
    equipment_id VARCHAR(50) NOT NULL ENCODE lzo,
    equipment_key BIGINT NOT NULL ENCODE raw,
    equipment_type VARCHAR(50) NOT NULL ENCODE bytedict,
    rated_efficiency FLOAT ENCODE raw,
    site_key BIGINT ENCODE az64,
    PRIMARY KEY (equipment_key)
)
DISTSTYLE ALL
SORTKEY (equipment_key);

-- Ingestion Source System Dimension
CREATE TABLE IF NOT EXISTS solar_analytics.dim_source (
    description VARCHAR(255) ENCODE lzo,
    source_key BIGINT NOT NULL ENCODE raw,
    source_name VARCHAR(50) NOT NULL ENCODE bytedict,
    PRIMARY KEY (source_key)
)
DISTSTYLE ALL
SORTKEY (source_key);

-- Geography Dimension
CREATE TABLE IF NOT EXISTS solar_analytics.dim_geography (
    city VARCHAR(100) ENCODE lzo,
    country VARCHAR(50) ENCODE bytedict,
    geography_key BIGINT NOT NULL ENCODE raw,
    latitude FLOAT ENCODE raw,
    longitude FLOAT ENCODE raw,
    state VARCHAR(10) ENCODE bytedict,
    PRIMARY KEY (geography_key)
)
DISTSTYLE ALL
SORTKEY (geography_key);

-- Weather Station / Grid Point Dimension
CREATE TABLE IF NOT EXISTS solar_analytics.dim_weather_location (
    elevation FLOAT ENCODE raw,
    latitude FLOAT ENCODE raw,
    location_id VARCHAR(50) ENCODE lzo,
    longitude FLOAT ENCODE raw,
    source VARCHAR(50) ENCODE bytedict,
    timezone_name VARCHAR(50) ENCODE bytedict,
    weather_location_key BIGINT NOT NULL ENCODE raw,
    PRIMARY KEY (weather_location_key)
)
DISTSTYLE ALL
SORTKEY (weather_location_key);

-- Site to Weather Location Deterministic Bridge Table (Multi-Site Safe)
CREATE TABLE IF NOT EXISTS solar_analytics.bridge_site_weather_location (
    distance_km FLOAT ENCODE raw,
    effective_from VARCHAR(50) NOT NULL ENCODE lzo,
    effective_to VARCHAR(50) NOT NULL ENCODE lzo,
    is_current BOOLEAN NOT NULL ENCODE raw,
    mapping_type VARCHAR(50) NOT NULL ENCODE bytedict,
    site_key BIGINT NOT NULL,
    weather_location_key BIGINT NOT NULL,
    PRIMARY KEY (site_key, weather_location_key, effective_from)
)
DISTSTYLE ALL
SORTKEY (site_key, is_current);


