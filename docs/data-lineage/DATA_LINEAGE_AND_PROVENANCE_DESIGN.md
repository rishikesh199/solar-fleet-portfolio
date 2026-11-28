# END-TO-END DATA LINEAGE & PROVENANCE ARCHITECTURE
## Enterprise Solar Fleet Data Platform

**Document ID:** `DOC-LIN-001`  
**Version:** `1.2.0`  
**Date:** `2026-11-04`  
**Target Environment:** AWS `dev` (`<AWS_ACCOUNT_ID>`, `us-east-1`)  
**Storage Engine:** Delta Lake on AWS S3 (`solar-fleet-data-dev-dce2bda6`)  
**Serving Engine:** Amazon Redshift Serverless (`solar_fleet_real_5y.solar_analytics`)  

---

## 1. LINEAGE ARCHITECTURE & PROVENANCE GRAPH

The platform enforces end-to-end provenance tracking from upstream source APIs and raw S3 objects through Silver normalization, Gold dimensional modeling, and Redshift Serverless reporting views.

```mermaid
flowchart TD
    subgraph Ingestion ["1. Upstream Raw Ingestion"]
        S1["NREL PVDAQ S3 Archive<br>s3://oedi-data-lake/pvdaq/"] -->|Stream| R1["raw/pvdaq/<br>raw CSV objects + ETag"]
        S2["NREL NSRDB API v2<br>psm3-2-2-download.json"] -->|Lambda (leap_day=true)| R2["raw/nsrdb/<br>raw CSV objects + ETag"]
        S3["NASA POWER API<br>temporal/hourly/point"] -->|Lambda| R3["raw/nasa_power/<br>raw JSON objects + ETag"]
        S4["US EIA API v2<br>electricity/operational-data"] -->|Lambda (paginated)| R4["raw/eia/<br>raw JSON objects + ETag"]
    end

    subgraph Bronze ["2. Bronze Delta Layer"]
        R1 -->|01_bronze_pvdaq.py| B1["bronze/pvdaq/<br>Delta Lake + record_hash"]
        R2 -->|02_bronze_nsrdb.py| B2["bronze/nsrdb/<br>Delta Lake + record_hash"]
        R3 -->|03_bronze_nasa_power.py| B3["bronze/nasa_power/<br>Delta Lake + record_hash"]
        R4 -->|04_bronze_eia.py| B4["bronze/eia/<br>Delta Lake + record_hash"]
    end

    subgraph Silver ["3. Silver Transformation Layer"]
        B1 & B2 & B3 & B4 -->|05_silver_standardize.py| S_STD["silver/standardized/<br>UTC Timestamps, Canonical Units"]
        S_STD -->|06_silver_deduplicate.py| S_DED["silver/deduplicated/<br>Window ROW_NUMBER deduplication"]
        S_STD -.->|Quarantined| Q1["quarantine/duplicates/"]
        S_DED -->|07_silver_enrich.py| S_ENR["silver/enriched/<br>Spatial Weather Joins & Inverter Efficiency"]
    end

    subgraph Gold ["4. Gold Dimensional Models"]
        S_ENR -->|08_gold_dimensions.py| G_DIM["gold/dimensions/<br>dim_date, dim_site (SCD2), dim_equipment"]
        S_ENR -->|09_gold_generation.py| G_F1["gold/facts/fact_generation_interval<br>fact_weather_hourly"]
        S_ENR -->|10_gold_energy_loss.py| G_F2["gold/facts/fact_energy_loss"]
        S_ENR -->|11_gold_daily_metrics.py| G_F3["gold/facts/fact_plant_daily<br>fact_equipment_performance"]
    end

    subgraph Redshift ["5. Redshift Serverless Serving Layer"]
        G_DIM & G_F1 & G_F2 & G_F3 -->|12_publish_redshift.py<br>BatchExecuteStatement| RS_TAB["Redshift Tables: solar_analytics.*<br>Managed by Fencing Tokens"]
        RS_TAB --> RS_VIEW["Analytical Views:<br>v_fleet_daily_summary<br>v_weather_generation_correlation_operational<br>v_fact_weather_hourly_classified"]
    end
```

---

## 2. PROVENANCE ATTRIBUTES CAPTURED AT EACH GRAIN

Every transformed observation in the Medallion pipeline records immutable audit and lineage metadata:

| Lineage Attribute | Scope / Layer | Storage Location | Description / Purpose |
|---|---|---|---|
| `run_id` | Pipeline Run | DynamoDB Audit & Control, Delta metadata | Unique run UUID (`run_YYYYMMDDHHMM_xxxxxx`) for traceability |
| `source_system` | Source Attribution | Bronze, Silver, Gold, Redshift | Identifies originating system (`pvdaq`, `nsrdb`, `nasa_power`, `eia`) |
| `source_file` | Raw Ingestion | Bronze Delta | Complete S3 URI of raw input file (`s3://.../raw/.../data.csv`) |
| `source_etag` | Ingestion Object | DynamoDB Partition State, Bronze | S3 MD5/Multipart ETag proving exact upstream object state |
| `record_hash` | Row Integrity | Bronze, Silver, Gold | SHA-256 fingerprint computed across business keys and critical measures |
| `schema_version` | Contract Evolution | DynamoDB Control, Silver Delta | Schema version tag (`v_xxxxxxxx`) verifying schema contract version |
| `ingest_timestamp` | Ingestion Clock | Bronze, Silver, Gold, Redshift | UTC timestamp when record entered the data platform |
| `event_timestamp_utc`| Physical Clock | Bronze, Silver, Gold, Redshift | Exact UTC timestamp of physical sensor or satellite observation |
| `fencing_token` | Concurrency Guard | DynamoDB Control, Redshift publish | Monotonic token guaranteeing single-writer mutual exclusion |

---

## 3. COLUMN-LEVEL LINEAGE MAPPING MATRIX (GOLD SERVING LAYER)

| Target Gold Serving Column | Target Table / View | Source Transformation | Upstream Source Column & Provenance |
|---|---|---|---|
| `fact_generation_interval.ac_power_kw` | `fact_generation_interval` | Unit conversion (W/kW -> kW) | `raw/pvdaq`: `raw_ac_power` |
| `fact_generation_interval.inverter_efficiency` | `fact_generation_interval` | Ratio `ac_power_kw / dc_power_kw` | Computed from PVDAQ `raw_ac_power` and `raw_dc_power` |
| `fact_weather_hourly.ghi_w_m2` | `fact_weather_hourly` | Unit standardization (W/m²) | NSRDB `GHI` or NASA POWER `ALLSKY_SFC_SW_DWN * 1000/3600` |
| `fact_weather_hourly.air_temp_c` | `fact_weather_hourly` | Unit normalization (°C) | NSRDB `air_temperature` or NASA POWER `T2M` |
| `fact_plant_daily.specific_yield` | `fact_plant_daily` | Formula `SUM(energy_kwh) / capacity_kwp` | PVDAQ AC energy joined with `dim_site.nameplate_capacity_kw` |
| `fact_plant_daily.performance_ratio` | `fact_plant_daily` | Formula `E_actual / (H_poa * P_dc * 0.85)` | Measured PVDAQ POA pyranometer sensor (NULL for Maui Site 2105) |
| `fact_energy_loss.energy_loss_kwh` | `fact_energy_loss` | Formula `MAX(0, expected - actual)` | Weather irradiance model joined with PVDAQ interval energy |
| `fact_energy_loss.loss_category` | `fact_energy_loss` | Multi-condition rule classifier | Solar zenith angle, weather GHI, and logger completeness |

---

## 4. REVERSE LINEAGE BRIDGE ARCHITECTURE (GOLD KPI TO SOURCE TRACEABILITY)

To resolve the enterprise requirement **REQ-03**, the platform provides a dedicated reverse-lineage bridge implementation in [`glue/utils/lineage.py`](glue/utils/lineage.py).

### 4.1 Reverse Lineage Graph
```mermaid
flowchart RL
    G_KPI["Gold KPI Instance<br>(e.g. PERFORMANCE_RATIO,<br>DAILY_ACTUAL_ENERGY_KWH)"] 
    --> G_BRIDGE["Reverse Lineage Bridge<br>(LineageBridgeEntry Table)"]
    
    G_BRIDGE -->|Component: ACTUAL_ENERGY_INPUT| S_GEN["Silver fact_generation_interval<br>(96 daily intervals)"]
    G_BRIDGE -->|Component: POA_IRRADIANCE_INPUT| S_WX["Silver fact_weather_hourly<br>(24 hourly observations)"]
    G_BRIDGE -->|Component: NAMEPLATE_CAPACITY_PARAM| S_DIM["Silver dim_site<br>(rated DC capacity)"]
    
    S_GEN --> B_PV["Bronze Delta: bronze/pvdaq/<br>(record_hash, source_file)"]
    S_WX --> B_WX["Bronze Delta: bronze/nsrdb/ or nasa_power/<br>(record_hash, source_file)"]
    
    B_PV --> R_PV["Raw S3 Object: raw/pvdaq/...<br>(ETag, ingest_timestamp)"]
    B_WX --> R_WX["Raw S3 Object: raw/nsrdb/...<br>(ETag, ingest_timestamp)"]
```

### 4.2 Deterministic Lineage Data Schema (`LineageBridgeEntry`)
The reverse lineage bridge dataset is stored in Delta format under `gold/lineage/bridge/` partitioned by `year` and `month`:

| Field Name | Type | Description |
|---|---|---|
| `metric_instance_id` | STRING (SHA-256) | Deterministic ID computed from `METRIC#SITE_ID#GRAIN#DATE_KEY`. |
| `metric_name` | STRING | Business name of KPI (e.g. `PERFORMANCE_RATIO`, `DAILY_ACTUAL_ENERGY_KWH`). |
| `metric_grain` | STRING | Aggregation grain (e.g. `SITE_DAY`, `SITE_INTERVAL`). |
| `metric_value` | DOUBLE / NULL | Computed KPI value (strictly `NULL` if physically unavailable). |
| `site_id` | STRING | Site identifier (e.g. `2105`, `10`). |
| `site_key` | BIGINT | Dimensional surrogate key. |
| `date_key` | INTEGER | Calendar date key (`YYYYMMDD`). |
| `timestamp_range` | STRING | ISO UTC reporting window (`start/end`). |
| `gold_record_id` | STRING | Target Gold fact record surrogate key or row hash. |
| `gold_table` | STRING | Target serving table (`fact_plant_daily`, `fact_energy_loss`). |
| `component_role` | STRING | Contributing input role (`ACTUAL_ENERGY_INPUT`, `POA_IRRADIANCE_INPUT`, `NAMEPLATE_CAPACITY_PARAM`). |
| `source_system` | STRING | Originating upstream system (`pvdaq`, `nsrdb`, `nasa_power`, `plant_metadata`). |
| `source_dataset` | STRING | Storage path prefix (e.g. `raw/pvdaq/`, `raw/nsrdb/`). |
| `source_object_key` | STRING | Complete S3 URI of raw source object (`s3://.../data.csv`). |
| `source_business_key`| STRING | Business key in source dataset. |
| `source_record_hash` | STRING (SHA-256) / NULL | Cryptographic source record hash (strictly `NULL` when sensor is unmonitored/missing). |
| `source_event_timestamp_utc` | STRING | UTC timestamp of individual raw observation. |
| `ingestion_run_id` | STRING | Execution run ID that processed this batch. |
| `transformation_version` | STRING | Release version (`v2.4.0`). |
| `contribution_value` | DOUBLE / NULL | Input measurement value. |
| `contribution_weight`| DOUBLE / NULL | Relative contribution weight towards aggregate. |
| `is_measurement_available` | BOOLEAN | `True` for valid measurements; strictly `False` for missing/unavailable sensors. |
| `aggregation_metadata` | STRING (JSON) | Additional context (sample count, derate factor, contract enforcement rules, `unavailability_reason`). |

### 4.3 Multi-Input Attribution & Solar Physics Integrity
1. **Multi-Input Causality**: Derived KPIs (such as Performance Ratio or Energy Loss) never falsely attribute causality to a single record. Instead, the bridge persists distinct branches for energy generation, solar irradiance, and nameplate capacity, with input-specific contribution roles.
2. **Physics & Sensor Absence Constraint**: For Maui Site 2105, which lacks an on-site pyranometer, the bridge records:
   - `component_role = "POA_IRRADIANCE_INPUT"`
   - `metric_value = None`
   - `source_record_hash = None` (strictly `NULL`; no synthetic or fake non-hash string is stored in the cryptographic hash field)
   - `is_measurement_available = False`
   - `aggregation_metadata = {"contract_rule": "Site 2105 lacks on-site pyranometer; POA and PR are physically unavailable", "unavailability_reason": "Missing on-site POA pyranometer sensor at Site 2105 (IEC 61724-1)"}`
   Fabricating synthetic irradiance or PR values for Site 2105 is strictly prohibited.

### 4.4 Projected Storage and Scale Model (Architectural Scenario)
> [!NOTE]
> The figures below represent a **projected architectural scenario model**, not an exact empirical historical record count. A 5-calendar-year span containing a leap year (e.g., 2020) encompasses 1,826 calendar days ($4 \times 365 + 366$), and 120 bytes per row represents an assumed average Snappy-compressed columnar row size.

* **Fleet Operational Scope**:
  * **1 Operational Generation Plant**: Maui PVDAQ Site 2105 ($250\text{ kW}$, 96 theoretical 15-minute site intervals/day; physical implementation comprises 14 equipment channels logging multi-channel telemetry).
  * **4 Meteorological Reference Locations**: Maui Grid (HI), Golden (CO), Denver (CO), Phoenix (AZ). Only weather observations that actually contribute to relevant KPI lineage calculations are captured.
* **Daily Model Entries (Site 2105 + Contributing Locations)**:
  * Generation Intervals: 96 entries/day (in theoretical single-channel baseline model; physical multi-inverter arrays roll up from constituent channel records).
  * Contributing Weather Observations: 96 entries/day (24 hourly observations $\times$ 4 locations).
  * Derived KPI Attribution Records: 2 entries/day (PR physical constraint record + Energy loss classification).
  * **Total Projected Entries**: $96 + 96 + 2 = 194\text{ entries/day}$.
* **5-Year Projected Scenario**:
  * Standard 1,825-day baseline ($5 \times 365$): $194 \times 1,825 = 354,050\text{ entries}$.
  * Leap-year 1,826-day calendar: $194 \times 1,826 = 354,244\text{ entries}$.
* **Storage Footprint**: At an assumed ~120 bytes per Snappy-compressed Delta row, the projected 5-year lineage dataset occupies **~0.040 to 0.042 GB** (~42.5 MB).
* **Storage Cost**: S3 Standard storage costs **<$0.001 / month** (~$0.01 / year).
* **Operational Guideline**: Uncontrolled full historical backfill in DEV is disabled by policy. Forward operational runs capture lineage incrementally with negligible compute overhead.

### 4.5 Verified AWS Cloud Execution Evidence (Managed AWS Glue 4.0)
The reverse-lineage bridge was deployed and executed natively on AWS Glue 4.0:
- **Managed Job Name**: `solar-fleet-11_gold_daily_metrics-dev`
- **Initial Job Run ID**: `jr_48f72917782740f64b6e8b2329c4ac9b3265699513166ab089371ee2f73788cb`
- **Job Run Status**: **SUCCEEDED** (153s execution, 306 DPU-sec)
- **Target Partition**: Maui Site `2105`, Date `20230615`
- **Physical Lineage Artifact**: `s3://solar-fleet-data-dev-dce2bda6/test_gold_lineage_release/release_run_01/lineage/date_key=20230615/`
- **Live Output Records**: Exactly **1,667 rows** (1,666 constituent equipment-channel telemetry records across 14 physical equipment units + 1 PR physical constraint record).
- **Data Grain Clarification**: Maui Site 2105 comprises 14 distinct equipment units (`equipment_key` $\in \{4..18\}$) defined in `dim_equipment`: 10 inverters (`INVERTER`, keys 4,5,6,7,8,10,11,12,13,14) contributing 1,615 observations (unit 10 logging 96 intervals, others logging 161–207 readings) plus 1 revenue meter (`METER`, key 15) contributing 51 observations, totaling 1,666 equipment-channel telemetry observations ($1,615 + 51 = 1,666$). Non-energy instruments (keys 16, 17, 18) contribute 0 energy records. The observations conserve daily energy perfectly: $\sum_{i=1}^{1666} \text{Equipment Contribution Values} = 3038.695584\text{ kWh} = \text{Plant Daily } 3038.695584\text{ kWh}$ ($\Delta = \mathbf{0.000000\text{ kWh}}$).
- **Physical Constraint Audit**: `source_record_hash = None` (clean SQL NULL), `metric_value = None`, `is_measurement_available = False`, `unavailability_reason = "Missing on-site POA pyranometer sensor at Site 2105 (IEC 61724-1)"`.
- **Idempotency Replay Run ID**: `jr_d8e70edd3debde75819a6cb5f06457a8741f692a548b172d2d7b4474da5ea629` (**SUCCEEDED** in 140s; Delta commit 1 atomically overwrote partition with exactly 1,667 active records and 0 duplicate rows).

### 4.6 Production Data-Model Recommendations & Architectural Considerations
As the platform prepares for Production Promotion, two architectural refinements are formally recorded for the Gold/Lineage schema evolution:

1. **Equipment-Inclusive Business Key Granularity (`source_business_key`)**:
   - In the initial DEV baseline, `source_business_key` was formatted as `site_id#event_timestamp_utc` (e.g. `2105#2023-06-15 12:00:00`).
   - In multi-inverter facilities where multiple equipment units emit concurrent readings at the identical timestamp, the composite business key should incorporate the equipment identifier:
     $$\text{source\_business\_key} = \mathbf{\text{site\_id}\#\text{equipment\_key}\#\text{event\_timestamp\_utc}}$$
     (e.g., `2105#4#2023-06-15 12:00:00` vs `2105#5#2023-06-15 12:00:00`).
   - *Rationale*: Eliminates potential business-key collision risks during downstream lineage deduplication or keyed lookups across concurrently reporting string inverters.

2. **Measurement Additivity vs Overlapping Hierarchy (Inverter vs Meter)**:
   - In commercial and utility solar arrays, a site revenue or boundary meter (`METER`, e.g., `2105_meter_data`) frequently measures aggregate substation export, which physically overlaps with the sum of individual string inverters (`INVERTER`, units `2105_inv01` through `inv11`).
   - *Design Rule*: The production aggregation engine must strictly define measurement hierarchy rules:
     - If both inverter telemetry and revenue meter channels are ingested, the platform contract must specify whether total generation is derived from:
       a) Primary Revenue Meter (`METER`) with Inverters used for sub-array loss/health attribution, OR
       b) Sum of Inverters ($\sum \text{Inverter kWh}$) with Meter used for check/reconciliation.
     - Revenue meter observations must only be added to inverter energy when site electrical topology establishes that they represent physically separate, non-overlapping sub-arrays.




