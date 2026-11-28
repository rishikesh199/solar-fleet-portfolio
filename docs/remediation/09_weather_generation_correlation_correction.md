# Remediation Report: Phase 2 — Weather-Generation Correlation Grain Correction

## 1. Executive Summary
During the multi-site evaluation of the Redshift analytical views, the view `solar_analytics.v_weather_generation_correlation` was audited for potential grain corruption and fanout. The previous view joined `fact_weather_hourly` aggregated only by `date_key`, without conditioning on `weather_location_key`. 

In a multi-site deployment containing weather data from multiple locations (e.g., Golden, Denver, Phoenix, and Maui), aggregating weather solely by `date_key` computes a meaningless fleet-wide average of solar irradiance (GHI) across disparate geographic time zones and climates, and produces join fanout.

This remediation updated the view DDL in `sql/redshift/create_views.sql` to enforce location-aware daily weather aggregation by `(weather_location_key, date_key)` and join via canonical spatial coordinate matching against `dim_weather_location`.

---

## 2. Root Cause Analysis
1. **Join Grain Mismatch**: `fact_plant_daily` operates at `(site_key, date_key)` grain. `fact_weather_hourly` operates at `(weather_location_key, date_key, hour)` grain.
2. **Defective Pre-Aggregation**: Aggregating `fact_weather_hourly` by `date_key` collapsed Golden, Denver, Phoenix, and Maui into a single composite average, mixing Mountain Time and Hawaii-Aleutian Time meteorology.
3. **Missing Spatial Key in Fact**: Because `fact_plant_daily` has `site_key` rather than `weather_location_key`, the view must join `dim_site` to `dim_weather_location` using canonical geographic coordinates before joining the location-specific daily weather CTE.

---

## 3. Targeted Remediation Implemented

### Updated View DDL (`sql/redshift/create_views.sql`)
```sql
-- 5. Weather vs Generation Correlation Analysis (Location-Aware Multi-Site Safe Grain)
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
LEFT JOIN solar_analytics.dim_weather_location wl
    ON ROUND(s.latitude, 2) = ROUND(wl.latitude, 2) 
    AND ROUND(s.longitude, 2) = ROUND(wl.longitude, 2)
LEFT JOIN daily_weather w
    ON p.date_key = w.date_key 
    AND w.weather_location_key = wl.weather_location_key;
```

---

## 4. Verification Evidence

### Redshift Serverless Execution
- **Statement ID**: `aac3183e-7f57-44bf-817a-d3d0ffc94699`
- **Total Rows Returned**: **21**
- **Distinct Grain Keys (`site_id || '_' || calendar_date`)**: **21**
- **Join Fanout Factor**: **1.000** (0 duplicates detected)
- **Distinct Sites**: 1 (Maui Ocean Center, site_id = 2105)
- **Rows with Matched Weather GHI**: **21 / 21 (100%)**

### Sample Correlation Output
| Calendar Date | Site Name | Daily Gen (kWh) | On-Site PR | On-Site POA | Satellite Avg GHI (W/m²) | Air Temp (°C) | Wind Speed (m/s) | Relative Humidity (%) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 2018-12-14 | MAUI_OCEAN_CENTER | 48.15 | NULL | NULL | 126.72 | 23.08 | 7.73 | 73.93 |
| 2018-12-15 | MAUI_OCEAN_CENTER | 110.50 | NULL | NULL | 196.51 | 22.84 | 7.33 | 76.57 |
| 2018-12-16 | MAUI_OCEAN_CENTER | 186.50 | NULL | NULL | 197.34 | 22.58 | 7.24 | 75.89 |
| 2018-12-17 | MAUI_OCEAN_CENTER | 200.35 | NULL | NULL | 185.23 | 22.41 | 5.80 | 75.97 |
| 2018-12-18 | MAUI_OCEAN_CENTER | 180.08 | NULL | NULL | 181.00 | 22.42 | 3.24 | 75.94 |

### Multi-Site Coordinate Resolution Verification
Coordinates in `dim_site` align precisely with `dim_weather_location`:
- Site 10: `(39.74, -105.18)` $\to$ Weather Location Key 1 (Golden)
- Site 1202: `(39.74, -104.99)` $\to$ Weather Location Key 2 (Denver)
- Site 1275: `(33.45, -112.07)` $\to$ Weather Location Key 3 (Phoenix)
- Site 2105: `(20.88, -156.34)` $\to$ Weather Location Key 4 (Maui)

### Unit Test Certification
- Added `test_weather_generation_correlation_location_safe_grain` to `tests/unit/test_priority_remediation.py`.
- Certified in test suite: **151 passed in 17.03s**.
