# DATA CONTRACT: NASA POWER METEOROLOGICAL TELEMETRY
## Source Contract Version 1.2.0

**Contract ID:** `CTR-SRC-NASA-001`  
**Dataset:** `meteorology`  
**Source System:** `NASA POWER (Prediction of Worldwide Energy Resources)`  
**Endpoint:** `https://power.larc.nasa.gov/api/temporal/hourly/point`  
**Community:** `RE` (Renewable Energy)  
**Target Silver Dataset:** `silver/weather`  
**Target Gold Serving:** `solar_analytics.fact_weather_hourly`  

---

## 1. DATASET GRAIN & PRIMARY KEYS

- **Granularity:** One record per geographic weather coordinate per hour.
- **Natural Business Key:** `weather_location_key + date_key + event_timestamp_utc + source_system`
- **Source System Identifier:** Constant `'nasa_power'`.
- **Timezone Semantics:** NASA POWER hourly timestamps are reported in UTC hour start (e.g. `:00:00 UTC`).

---

## 2. UPSTREAM PHYSICAL PHENOMENON & DUPLICATE TIMESTAMP POLICY

- **Known Physical Source Artifact (768 Duplicate Location-Hours)**:
  - NASA POWER upstream data delivery contains exactly **768 physical duplicate timestamps** over the 5-year observation period (192 records per location).
  - These represent parameter-level sensor revisions delivered in the official NASA POWER hourly archive.
  - **Contract Preservation Rule**: The data platform **MUST NOT mutate or drop** these 768 physical source records from canonical storage. They are preserved in `fact_weather_hourly` (176,064 rows) with operational analytics views (`v_fact_weather_hourly_classified` and `v_weather_generation_correlation_operational`) providing deduplicated presentation layers without mutating historical source facts.

---

## 3. ATTRIBUTE CONTRACT

| Column Name | Ingestion Type | Canonical Silver Type | Unit | Nullable | Valid Range | Description |
|---|---|---|---|---|---|---|
| `weather_location_key` | INTEGER | INTEGER | None | NO | `[1, 2, 3, 4]` | Surrogate location key (Golden, Denver, Phoenix, Maui) |
| `date_key` | INTEGER | INTEGER | YYYYMMDD | NO | `20190101` to `20231231` | Local solar calendar dimension key |
| `event_timestamp_utc` | STRING | TIMESTAMP | UTC | NO | ISO 8601 UTC | UTC observation timestamp |
| `ghi_w_m2` | DOUBLE | NUMERIC(10,2) | W/m² | NO | `0.0` to `1400.0` | Global Horizontal Irradiance (`ALLSKY_SFC_SW_DWN * 1000 / 3600`) |
| `dni_w_m2` | DOUBLE | NUMERIC(10,2) | W/m² | YES | `0.0` to `1200.0` | Direct Normal Irradiance |
| `dhi_w_m2` | DOUBLE | NUMERIC(10,2) | W/m² | YES | `0.0` to `800.0` | Diffuse Horizontal Irradiance |
| `air_temp_c` | DOUBLE | NUMERIC(10,2) | °C | NO | `-50.0` to `60.0` | 2-meter air temperature (`T2M`) |
| `wind_speed_m_s` | DOUBLE | NUMERIC(10,2) | m/s | NO | `0.0` to `50.0` | 10-meter surface wind speed (`WS10M`) |
| `relative_humidity_pct`| DOUBLE | NUMERIC(10,2) | % | NO | `0.0` to `100.0` | 2-meter relative humidity (`RH2M`) |
| `surface_pressure_hpa` | DOUBLE | NUMERIC(10,2) | hPa | NO | `700.0` to `1100.0`| Surface barometric pressure (`PS * 10`) |
| `clearsky_ghi_w_m2` | DOUBLE | NUMERIC(10,2) | W/m² | YES | `0.0` to `1400.0` | Clear sky global horizontal irradiance (`CLRSKY_SFC_SW_DWN`) |
| `source_system` | STRING | VARCHAR(16) | None | NO | `'nasa_power'` | Source system identifier |

---

## 4. SLA & LATENCY

- **Upstream Latency:** 2 to 4 days model assimilation lag.
- **Lookback Window:** Configured to 7 days in DynamoDB control table (`get_overlap_days('nasa_power') = 7`).
- **SLA Freshness Threshold:** 120 hours (5 days).
