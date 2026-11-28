-- ============================================================================
-- Enterprise Solar Fleet Data Platform
-- Automated Row Count & Serving Validation Queries
-- Resolves: DEF-30 (Validation SQL scripts are empty or incomplete)
-- ============================================================================

-- 1. Table-level Row Counts across all Serving Entities
SELECT 'dim_date' AS table_name, COUNT(*) AS row_count FROM solar_analytics.dim_date
UNION ALL
SELECT 'dim_site' AS table_name, COUNT(*) AS row_count FROM solar_analytics.dim_site
UNION ALL
SELECT 'dim_equipment' AS table_name, COUNT(*) AS row_count FROM solar_analytics.dim_equipment
UNION ALL
SELECT 'dim_system' AS table_name, COUNT(*) AS row_count FROM solar_analytics.dim_system
UNION ALL
SELECT 'fact_generation_interval' AS table_name, COUNT(*) AS row_count FROM solar_analytics.fact_generation_interval
UNION ALL
SELECT 'fact_weather_hourly' AS table_name, COUNT(*) AS row_count FROM solar_analytics.fact_weather_hourly
UNION ALL
SELECT 'fact_plant_daily' AS table_name, COUNT(*) AS row_count FROM solar_analytics.fact_plant_daily
UNION ALL
SELECT 'fact_energy_loss' AS table_name, COUNT(*) AS row_count FROM solar_analytics.fact_energy_loss
UNION ALL
SELECT 'fact_equipment_performance' AS table_name, COUNT(*) AS row_count FROM solar_analytics.fact_equipment_performance
ORDER BY table_name;

-- 2. Daily Fleet Count Reconciliation (fact_plant_daily vs fact_energy_loss)
-- Each site evaluated on a given date must have both a plant metric and an energy loss row
SELECT
    p.date_key,
    COUNT(DISTINCT p.site_key) AS plant_daily_sites,
    COUNT(DISTINCT el.site_key) AS energy_loss_sites,
    COUNT(DISTINCT p.site_key) - COUNT(DISTINCT el.site_key) AS discrepancy
FROM solar_analytics.fact_plant_daily p
FULL OUTER JOIN solar_analytics.fact_energy_loss el
    ON p.site_key = el.site_key AND p.date_key = el.date_key
GROUP BY p.date_key
HAVING COUNT(DISTINCT p.site_key) - COUNT(DISTINCT el.site_key) != 0;

-- 3. SCD Type 2 Active Record Validation for dim_site
-- Exactly one active record (is_current = TRUE) per unique site_id
SELECT
    site_id,
    COUNT(*) AS total_versions,
    SUM(CASE WHEN is_current = TRUE THEN 1 ELSE 0 END) AS current_versions
FROM solar_analytics.dim_site
GROUP BY site_id
HAVING SUM(CASE WHEN is_current = TRUE THEN 1 ELSE 0 END) != 1;

-- 4. Fact Generation Interval Expected Readings Check
-- Standard 15-minute resolution yields 96 intervals per 24-hour day per site
SELECT
    date_key,
    site_key,
    COUNT(*) AS interval_count,
    CASE
        WHEN COUNT(*) = 96 THEN 'COMPLETE_24H'
        WHEN COUNT(*) >= 40 THEN 'PARTIAL_DAYLIGHT_ONLY'
        ELSE 'LOW_DATA'
    END AS completeness_category
FROM solar_analytics.fact_generation_interval
GROUP BY date_key, site_key
ORDER BY date_key DESC, site_key;
