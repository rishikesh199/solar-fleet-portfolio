# REAL-DATA INGESTION & PIPELINE VALIDATION SPECIFICATION

**Project:** Enterprise Solar Fleet Data Platform — Multi-Source Solar Performance & Loss Analytics  
**Environment:** AWS DEV (`us-east-1`, Account ID: `<AWS_ACCOUNT_ID>`)  
**Data Lake S3 Bucket:** `s3://solar-fleet-data-dev-dce2bda6/`  
**Git Branch:** `remediation/master-remediation`  
**Stage:** Real-World Production Data Ingestion & Validation  
**Execution Status:** **`GATED — SCHEDULED AFTER SCALE BENCHMARKS`**  

---

## 1. Objective & Scope

The Real-Data Ingestion phase transitions the platform from synthetic scale stress-testing to genuine real-world solar telemetry and meteorological feeds.

### Strict Governance Principles:
1. **Never Label Synthetic Records as Real Data**: Synthetic benchmark data and genuine source telemetry will never be mixed or co-mingled.
2. **Dedicated S3 Prefixes**: Real data will be ingested strictly into `raw/`, `bronze/`, `silver/`, and `gold/` canonical lakehouse paths, completely separated from `scale-tests/`.
3. **No Volume Inflation**: Real-world telemetry volume will reflect genuine source availability (e.g., actual recorded intervals from NREL PVDAQ). Volume will not be artificially inflated to match benchmark targets.

---

## 2. Source Provenance & Access Specifications

| Source | Access Method | Endpoint / Bucket | Authentication | Available Date Range | Licensing / Terms |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **NREL PVDAQ** | AWS Open Data (S3) / REST API | `s3://oedi-data-lake/pvdaq/` | None (S3 Open Data) / API Key | 2010 – Present (site dependent) | Public Domain / CC0 |
| **NREL NSRDB** | REST API PSM v3 | `https://developer.nrel.gov/api/nsrdb/v2/` | `NREL_API_KEY` | 1998 – 2022 | Public Domain / CC-BY |
| **NASA POWER** | REST API Point Temporal | `https://power.larc.nasa.gov/api/temporal/` | None (Open Access) | 1981 – Present | Public Domain / NASA Open Data |
| **US EIA API v2** | REST API v2 | `https://api.eia.gov/v2/` | `EIA_API_KEY` | Monthly 2001 – Present | Public Domain (U.S. Govt) |

---

## 3. Physical Fleet Data Constraints & Business Invariants

In strict adherence to the project's codified operational rules:

1. **Maui Site 2105 (Sole Generation Telemetry Site)**:
   - Maui Site 2105 is the **only verified operational generation telemetry site** in the active baseline fleet.
   - Golden (CO), Denver (CO), and Phoenix (AZ) are **weather-reference stations**, NOT operational solar generation sites.
2. **Missing Physical Sensor Invariants**:
   - Maui source data does NOT contain measured DC power, on-site POA irradiance, ambient temperature, or module temperature sensors.
   - **Mandatory Invariant**: Missing physical sensor columns (`dc_power_kw`, `poa_irradiance_w_m2`, `module_temp_c`) **MUST REMAIN NULL**.
   - Satellite GHI must NOT be substituted for measured on-site POA irradiance.
   - Inverter efficiency (`ac_power / dc_power`) must remain **NULL** when DC power is unmeasured.
   - Performance Ratio (PR) must remain **NULL** where required physical sensor inputs are unavailable.
3. **Data Quality & Quarantine Invariants**:
   - Out-of-bounds readings or corrupted timestamps must be segregated to `quarantine/` with an audit record hash and specific quarantine reason code.
   - Zero generation during nighttime intervals must be preserved as valid physical zeroes, not treated as missing nulls.
