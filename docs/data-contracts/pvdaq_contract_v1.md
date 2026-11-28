# DATA CONTRACT: NREL PVDAQ PERFORMANCE TELEMETRY
## Source Contract Version 1.2.0

**Contract ID:** `CTR-SRC-PVDAQ-001`  
**Dataset:** `pv_performance`  
**Source System:** `NREL OEDI PVDAQ`  
**Source Owner:** National Renewable Energy Laboratory (NREL) / Open Energy Data Initiative (OEDI)  
**Ingestion Mechanism:** Direct S3 Object Lake Stream (`s3://oedi-data-lake/pvdaq/`)  
**Target Silver Dataset:** `silver/pv_measurements`  
**Target Gold Serving:** `solar_analytics.fact_generation_interval`, `solar_analytics.fact_plant_daily`  

---

## 1. DATASET GRAIN & PRIMARY KEYS

- **Granularity:** One record per equipment asset (inverter, module array, weather sensor) per 5 to 15-minute measurement interval.
- **Natural Business Key:** `site_id + system_id + equipment_id + event_timestamp_utc`
- **Surrogate Warehouse Keys:** `site_key`, `equipment_key`, `date_key`
- **Timezone Semantics:** Original timestamps reported in local site standard time (e.g., America/Denver, America/Phoenix, Pacific/Honolulu); canonical pipeline normalizes all event timestamps to **UTC (`event_timestamp_utc`)** with date partitioned by local solar `date_key`.

---

## 2. SCHEMA DEFINITION & ATTRIBUTE CONTRACT

| Column Name | Ingestion Type | Canonical Silver Type | Unit | Nullable | Valid Range / Format | Description |
|---|---|---|---|---|---|---|
| `site_id` | STRING | INTEGER | None | NO | `[10, 34, 107, 2105]` | Canonical fleet facility identifier |
| `system_id` | STRING | INTEGER | None | NO | Positive Integer | PVDAQ system identifier |
| `equipment_id` | STRING | VARCHAR(64) | None | NO | Non-empty alphanumeric | Inverter or sensor serial/logical identifier |
| `event_timestamp_utc`| STRING | TIMESTAMP | UTC | NO | `2018-12-15` to `2023-11-15` | Event reading timestamp normalized to UTC |
| `date_key` | INTEGER | INTEGER | YYYYMMDD | NO | `20181215` to `20231115` | Local solar calendar dimension key |
| `ac_power_kw` | DOUBLE | DOUBLE | kW | YES | `0.0` to `5000.0` | Active alternating current power output |
| `dc_power_kw` | DOUBLE | DOUBLE | kW | YES | `0.0` to `6000.0` | Direct current array power output |
| `ac_energy_kwh` | DOUBLE | DOUBLE | kWh | YES | `>= 0.0` | Interval AC electrical energy generation |
| `dc_energy_kwh` | DOUBLE | DOUBLE | kWh | YES | `>= 0.0` | Interval DC electrical energy generation |
| `poa_irradiance` | DOUBLE | DOUBLE | W/m² | YES | `0.0` to `1500.0` | Plane-of-array solar irradiance sensor |
| `ambient_temp_c` | DOUBLE | DOUBLE | °C | YES | `-40.0` to `60.0` | Ambient dry bulb temperature |
| `module_temp_c` | DOUBLE | DOUBLE | °C | YES | `-30.0` to `90.0` | Back-of-module temperature sensor |
| `inverter_efficiency`| DOUBLE | DOUBLE | Ratio | YES | `0.0` to `1.0` | Calculated `ac_power_kw / dc_power_kw` |

---

## 3. PHYSICAL TELEMETRY BOUNDARIES & KNOWN ASSET LIMITATIONS

### Critical Compliance Rule: Maui Asset Physical Sensor Absence
- **Site 2105 (Maui, HI)**: The physical PVDAQ telemetry stream from NREL OEDI contains **NO measured plane-of-array (POA) irradiance sensors** and **NO measured DC array power sensors**.
- **Contract Mandate**:
  1. The data platform **MUST NEVER synthesize, fabricate, or impute** missing POA irradiance or DC array readings for Maui.
  2. For Site 2105, `poa_irradiance`, `dc_power_kw`, `dc_energy_kwh`, and `inverter_efficiency` **MUST REMAIN NULL**.
  3. Consequently, downstream Performance Ratio (PR) which requires measured POA irradiance **MUST REMAIN NULL** for Site 2105. Imputing satellite irradiance into equipment PR is strictly forbidden by this contract.

---

## 4. DATA QUALITY RULES & SLA

1. **Completeness:** `site_id`, `system_id`, `equipment_id`, and `event_timestamp_utc` must have 0% nulls.
2. **Uniqueness:** Zero duplicate business keys per 15-minute interval. Duplicate entries are quarantined to `quarantine/duplicates/`.
3. **Inverter Efficiency Invariant:** For all non-zero generation where both AC and DC power are measured, $0.0 \le \text{efficiency} \le 1.0$. Records exceeding 1.05 are flagged as calibration anomalies.
4. **Freshness SLA:** Baseline historical benchmark archive through 2023-11-15.
