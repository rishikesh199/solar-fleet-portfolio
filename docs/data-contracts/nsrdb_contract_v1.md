# DATA CONTRACT: NREL NSRDB SOLAR IRRADIANCE & METEOROLOGY
## Source Contract Version 1.2.0

**Contract ID:** `CTR-SRC-NSRDB-001`  
**Dataset:** `solar_weather`  
**Source System:** `NREL NSRDB (National Solar Radiation Database)`  
**Product:** `GOES-aggregated PSM v4.0.0`  
**API Endpoint:** `https://developer.nrel.gov/api/nsrdb/v2/solar/psm3-2-2-download.json`  
**Target Silver Dataset:** `silver/weather`  
**Target Gold Serving:** `solar_analytics.fact_weather_hourly`  

---

## 1. DATASET GRAIN & PRIMARY KEYS

- **Granularity:** One record per geographic weather location per 60-minute interval (hourly).
- **Natural Business Key:** `weather_location_key + date_key + event_timestamp_utc + source_system`
- **Source System Identifier:** Constant `'nsrdb'`.
- **Timezone Semantics:** Retrieved using `utc=true` parameter. Timestamps represent interval half-hour observation timestamps (e.g., `:30:00 UTC`). Local `date_key` derived via native timezone conversion.

---

## 2. API REQUEST & PARAMETER CONTRACT

All upstream ingestion calls to NREL NSRDB developer API must strictly comply with the following parameters:
- `api_key`: Retrieved securely from AWS Secrets Manager (`solar-fleet/nrel-api-key-dev`).
- `wkt`: Well-Known Text POINT coordinate for target fleet site.
- `attributes`: `ghi,dni,dhi,air_temperature,wind_speed,wind_direction,surface_pressure,relative_humidity,solar_zenith_angle,clearsky_ghi`
- `utc`: `true` (Enforces standard UTC reference)
- `interval`: `60` (Hourly resolution)
- `leap_day`: `true` (**MANDATORY RULE**: Must explicitly pass `leap_day=true` to capture Feb 29 leap-year observations in 2020).

---

## 3. ATTRIBUTE CONTRACT

| Column Name | Ingestion Type | Canonical Silver Type | Unit | Nullable | Valid Range | Description |
|---|---|---|---|---|---|---|
| `weather_location_key` | INTEGER | INTEGER | None | NO | `[1, 2, 3, 4]` | Surrogate location key (1=Golden, 2=Denver, 3=Phoenix, 4=Maui) |
| `date_key` | INTEGER | INTEGER | YYYYMMDD | NO | `20190101` to `20231231` | Local solar calendar dimension key |
| `event_timestamp_utc` | STRING | TIMESTAMP | UTC | NO | ISO 8601 UTC | UTC observation timestamp |
| `ghi_w_m2` | DOUBLE | NUMERIC(10,2) | W/m² | NO | `0.0` to `1400.0` | Global Horizontal Irradiance |
| `dni_w_m2` | DOUBLE | NUMERIC(10,2) | W/m² | NO | `0.0` to `1200.0` | Direct Normal Irradiance |
| `dhi_w_m2` | DOUBLE | NUMERIC(10,2) | W/m² | NO | `0.0` to `800.0` | Diffuse Horizontal Irradiance |
| `air_temp_c` | DOUBLE | NUMERIC(10,2) | °C | NO | `-50.0` to `60.0` | 2-meter air temperature |
| `wind_speed_m_s` | DOUBLE | NUMERIC(10,2) | m/s | NO | `0.0` to `50.0` | 10-meter surface wind speed |
| `relative_humidity_pct`| DOUBLE | NUMERIC(10,2) | % | NO | `0.0` to `100.0` | Surface relative humidity |
| `surface_pressure_hpa` | DOUBLE | NUMERIC(10,2) | hPa | NO | `700.0` to `1100.0`| Surface barometric pressure |
| `solar_zenith_deg` | DOUBLE | NUMERIC(10,2) | Degrees | NO | `0.0` to `180.0` | Solar zenith angle (night: > 90°) |
| `clearsky_ghi_w_m2` | DOUBLE | NUMERIC(10,2) | W/m² | NO | `0.0` to `1400.0` | Theoretical clear sky global irradiance |
| `source_system` | STRING | VARCHAR(16) | None | NO | `'nsrdb'` | Source system identifier |

---

## 4. MATHEMATICAL COMPLETENESS INVARIANT

- For a complete 5-year multi-site portfolio (2019–2023, including leap year 2020) across 4 locations:
  $$\text{Expected Total Rows} = 4 \times (365 \times 4 + 366) \times 24 = 4 \times 43,824 = \mathbf{175,296\ rows}$$
- Any deviation indicates unapplied patch data or incomplete spatial coverage.
