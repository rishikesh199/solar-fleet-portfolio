# FOUR-SOURCE UPSTREAM DATA AVAILABILITY & INVENTORY AUDIT
## Metadata-Only Discovery, Existing S3 Audit & Ingestion Options

**Project:** Enterprise Solar Fleet Data Platform — Multi-Source Solar Performance & Loss Analytics  
**AWS Account ID:** `<AWS_ACCOUNT_ID>` | **AWS Region:** `us-east-1` | **Environment:** `DEV`  
**S3 Data Lake:** `solar-fleet-data-dev-dce2bda6`  
**Git Branch:** `remediation/master-remediation`  
**Audit Type:** **STRICTLY READ-ONLY METADATA DISCOVERY (ZERO DATA INGESTED / ZERO JOBS LAUNCHED)**  

---

## 1. Executive Summary

This audit establishes the definitive empirical inventory of available solar telemetry, solar irradiance, surface meteorology, and regional grid operational data across our four external upstream data providers prior to authorizing genuine data ingestion.

In strict adherence to project directives:
- **No data was downloaded, exported, or ingested during this audit.**
- **No AWS Glue, Spark, PySpark, Athena, Lambda, or Step Functions workloads were launched.**
- **No S3 objects were written, modified, or deleted in the AWS data lake.**
- **Redshift serving tables remain 100% untouched.**
- **No API keys or personal identifiers are exposed.**

### Key Discovery Findings at a Glance:
1. **Source 1 (NREL PVDAQ / OEDI S3 Data Lake)**:
   - Contains **1,862 cataloged solar PV systems** spanning **53,214,692,732 total records** (~53.21 billion records) totaling **1,189.44 GB (SI) / 1,161.56 GiB (~1.16 TB)**.
   - **Maui Site 2105** (our platform's sole operational generation site) is located under `pvdaq/2023-solar-data-prize/2105_OEDI/` with **15,810,109 records (198.18 MB)** across 11 inverters, 2 environmental loggers, 1 meter, and 1 irradiance sensor spanning December 15, 2018 to November 15, 2023 (4.92 years).
   - Time resolution across systems ranges from **1-minute to 15-minute** intervals.
2. **Source 2 (NLR / NREL NSRDB)**:
   - Primary product: **GOES Aggregated PSM v4.0.0** (`/api/nsrdb/v2/solar/nsrdb-GOES-aggregated-v4-0-0-download`), officially replacing PSM v3.2.2.
   - Available continuous years: **1998 through 2025** (28 consecutive years) at **4 km spatial resolution** and **30-minute / 60-minute temporal intervals**.
   - Spatial coverage: Entire Western Hemisphere (Americas, CONUS, and Hawaii / Pacific). All project coordinates (Golden, Denver, Phoenix, Maui) are fully covered.
3. **Source 3 (NASA POWER)**:
   - Hourly temporal resolution available from **January 1, 2001 to near-real-time** (lagging ~2–4 days).
   - Daily and Monthly resolutions available from **January 1, 1981 to near-real-time** (over 44 years of continuous data).
   - Global coverage on a **0.5° latitude $\times$ 0.625° longitude grid** (all global coordinates covered).
4. **Source 4 (US EIA API v2)**:
   - Active operational dataset: `electricity/electric-power-operational-data/` (Form EIA-923).
   - Continuous monthly reporting available from **January 2001 through August 2026** (over 25 years).
   - Metadata query confirms exactly **86,787 total solar monthly records** (`response.total = 86,787`) across all US states and utility sectors.
5. **Existing AWS S3 Inventory**:
   - Canonical S3 prefixes (`raw/`, `bronze/`, `silver/`, `gold/`) contain only small initial smoke-test and baseline data (**24,444 total Bronze records, ~3.0 MB raw data, ~98 MB total S3 storage**).
   - Over **99.99% of available upstream data remains un-ingested**, offering complete flexibility for structured historical expansion.

---

## 2. Source 1 — NREL PVDAQ / OEDI S3 Data Lake

### 2.1 Access Architecture & Public S3 Layout
- **Public S3 Bucket**: `s3://oedi-data-lake/pvdaq/` (Open Energy Data Initiative, anonymous read-only access).
- **Master Metadata Catalogs**:
  * `pvdaq/csv/systems_20250729.csv` (Latest comprehensive catalog, updated July 29, 2025).
  * `pvdaq/csv/systems.csv` (Baseline catalog, 158 legacy systems).
  * `pvdaq/change_log_pvdaq_20250227.pdf` (Catalog version provenance).
- **Physical S3 Prefix Layout**:
  * `pvdaq/csv/pvdata/system_id=<id>/year=<YYYY>/month=<M>/day=<D>/`: Daily CSV files.
  * `pvdaq/parquet/pvdata/system_id=<id>/year=<YYYY>/month=<M>/day=<D>/`: Snappy Parquet files.
  * `pvdaq/2023-solar-data-prize/<id>_OEDI/data/`: Solar Data Prize contributed systems (including Maui 2105).

### 2.2 System Availability & Sizing Statistics
| PVDAQ S3 Location | System Count | Total Records | Physical Size (MB) | Physical Size (GB / TB) |
| :--- | :---: | :---: | :---: | :---: |
| **Master Catalog (`systems_20250729.csv`)** | **1,862 systems** | **53,214,692,732** | **1,217,987.57 MB** | **1,189.44 GB (1.16 TB)** |
| **`pvdaq/csv/pvdata/`** | 1,853 systems | ~53.19 billion | ~1,217,000 MB | ~1.18 TB (CSV) |
| **`pvdaq/parquet/pvdata/`** | 157 systems | ~14.80 billion | ~142,500 MB | ~139.1 GB (Parquet) |
| **`pvdaq/2023-solar-data-prize/`** | 6 systems | ~25.2 million | ~987 MB | ~0.96 GB (CSV) |

- **Catalog Quality Breakdown**:
  * `qa_status = 'pass'`: **1,564 systems (83.99%)**.
  * `qa_status = 'fail'`: **298 systems (16.01%)** (data filtering, gaps, or instrument offsets).
- **Historical Temporal Range**:
  * Earliest recorded system: **May 13, 1994** (System 50, NREL x-Si 6, Golden, CO).
  * Latest recorded system: **July 29, 2025** (System 10, NREL CIS -1, Golden, CO).
  * Over **31 years** of solar PV telemetry recorded across the full archive.

### 2.3 Detailed Inspection: Project Baseline Sites
| System ID | Public System Name | Geographic Location | Latitude, Longitude | DC Capacity | Date Range (Earliest $\to$ Latest) | Available Records | Physical Size | QA Status |
| :---: | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **2105** | **Maui Ocean Center** | Maui, HI | 20.7925°, -156.5120° | **110.0 kW** | **2018-12-15 $\to$ 2023-11-15** | **15,810,109** | **198.18 MB** | **`PASS`** |
| **10** | **NREL CIS -1** | Golden, CO | 39.7404°, -105.1774° | 1.12 kW | 2006-01-09 $\to$ 2025-07-29 | 113,103,574 | 2,588.74 MB | **`PASS`** |
| **1202** | **Distributed Sun (Campus 6)** | Cherry Hill, NJ | 39.9292°, -75.0472° | 51.84 kW | 2010-12-29 $\to$ 2020-07-26 | 12,784,247 | 292.61 MB | **`PASS`** |
| **1275** | **Commercial - NOLA** | New Orleans, LA | 29.9649°, -90.0690° | 25.6 kW | 2010-04-28 $\to$ 2013-05-14 | 277,635 | 6.35 MB | **`FAIL`** |

### 2.4 Deep-Dive: Maui Site 2105 (Sole Operational Telemetry Site)
Maui Site 2105 resides under `pvdaq/2023-solar-data-prize/2105_OEDI/`:
- **Physical S3 Objects**: Exactly 17 files totaling **207,806,606 bytes (198.18 MB)**:
  * 11 Inverters: `2105_inv01_data.csv` through `2105_inv11_data.csv` (181.88 MB total).
  * 2 Environmental Loggers: `2105_environment_1_data.csv` (4.12 MB), `2105_environment_2_data.csv` (4.44 MB).
  * 1 Generation Meter: `2105_meter_data.csv` (4.44 MB).
  * 1 Irradiance Sensor: `2105_irradiance_data.csv` (4.60 MB).
  * 2 Metadata Definitions: `metadata/2105_system_metadata.json` (29.9 KB), `metadata/2105_system_metadata_v1.json` (29.9 KB).
- **Time Resolution**: **5-minute to 15-minute intervals** (`data_time_resolution: "5-15 min"`).
- **Metric Definitions**: 71 metric definitions mapped in metadata (AC energy kWh, AC voltage, DC voltage, inverter temperature, power factor).
- **Active vs. Static Status**: **Static historical archive**. Observations ended on November 15, 2023 (total duration: 4.9205 years).

---

## 3. Source 2 — NLR / NREL NSRDB (National Solar Radiation Database)

### 3.1 Product Line & Version Progression
An audit of the official Developer Network documentation (`https://developer.nlr.gov/docs/solar/nsrdb/`) confirms:
- **Active Canonical Product**: **GOES Aggregated: PSM v4.0.0** (`/api/nsrdb/v2/solar/nsrdb-GOES-aggregated-v4-0-0-download`).
- **Superseded Product Notice**: **PSM v3.2.2 has been officially superseded by GOES Aggregated v4.0.0**. The NREL API documentation explicitly directs users to GOES Aggregated v4.0.0.
- **Ancillary Products**:
  * GOES CONUS PSM v4 (`nsrdb-GOES-conus-v4-0-0-download`)
  * GOES Full Disc PSM v4 (`nsrdb-GOES-full-disc-v4-0-0-download`)
  * GOES TMY PSM v4 (`nsrdb-GOES-tmy-v4-0-0-download`)
  * Himawari PSM v3 (Asia-Pacific, 2011–2020)
  * Meteosat Prime Meridian PSM v4 (Europe/Africa)

### 3.2 Temporal & Attribute Availability
- **Available Historical Years**: **1998 through 2025** (28 consecutive years: `1998, 1999, ..., 2024, 2025`).
- **Temporal Resolutions Supported**:
  * **30-minute intervals** (17,520 records per standard non-leap year).
  * **60-minute (hourly) intervals** (8,760 records per standard non-leap year).
  * `leap_day` parameter: Supported (`false` = 8,760 hours; `true` = 8,784 hours for leap years).
- **Available Attributes**:
  * Solar: `ghi`, `dni`, `dhi`, `clearsky_ghi`, `clearsky_dni`, `clearsky_dhi`, `solar_zenith_angle`.
  * Meteorology: `air_temperature`, `dew_point`, `relative_humidity`, `surface_pressure`, `wind_speed`, `wind_direction`, `total_precipitable_water`.
  * Atmospheric/Aerosol: `aod`, `alpha`, `asymmetry`, `ssa`, `ozone`, `cloud_fill_flag`, `cloud_type`, `fill_flag`, `surface_albedo`.

### 3.3 Geographic Coverage & Spatial Grid
- **Spatial Resolution**: **4 km $\times$ 4 km grid**.
- **Geographical Footprint**: Western Hemisphere covered by GOES East and GOES West satellites.
- **Coverage of Project Locations**:
  * **Golden, CO** (39.7404° N, -105.1774° W): **Covered** (GOES East / Aggregated).
  * **Denver, CO** (39.7392° N, -104.9903° W): **Covered** (GOES East / Aggregated).
  * **Phoenix, AZ** (33.4484° N, -112.0740° W): **Covered** (GOES West / Aggregated).
  * **Maui, HI** (20.7925° N, -156.5120° W): **Covered** (GOES West / Aggregated).
- **Site Count Capability**:
  * Metadata API `/api/nsrdb/v2/site-count.json` allows querying the exact number of 4 km grid cells intersecting any WKT polygon before requesting data.
- **Volume Calculation**:
  $$\text{Records per Site-Year (Hourly)} = 8,760\text{ rows}$$
  $$\text{CSV Size per Site-Year (Hourly)} \approx 545\text{ KB uncompressed (} \approx 125\text{ KB gzip)}$$
  For all 4 project reference locations over a 5-year span (2019–2023):
  $$4\text{ locations} \times 5\text{ years} \times 8,760\text{ rows} = \mathbf{175,200\text{ records (} \approx 10.9\text{ MB raw CSV)}}$$

---

## 4. Source 3 — NASA POWER (Prediction of Worldwide Energy Resources)

### 4.1 Access Architecture & Parameters
- **Base Endpoint**: `https://power.larc.nasa.gov/api/temporal/` (Public REST API, no API key required).
- **Target Microservices**:
  * Hourly Point: `hourly/point`
  * Daily Point: `daily/point`
  * Monthly Point: `monthly/point`
  * Climatology Point: `climatology/point`
- **User Community**: `community=RE` (Renewable Energy).
- **Underlying Meteorological Models**: NASA MERRA-2 (Global assimilation model) and GEOS-FP (Forward Processing near-real-time model).

### 4.2 Available Date Ranges & Parameters
| Temporal Level | Earliest Available Date | Latest Available Date | Update Latency | Record Density per Point-Year |
| :--- | :---: | :---: | :---: | :---: |
| **Hourly** | **2001-01-01** | **Near-Real-Time** | ~2–4 days behind UTC | 8,760 records (8,784 leap) |
| **Daily** | **1981-01-01** | **Near-Real-Time** | ~2–4 days behind UTC | 365 records (366 leap) |
| **Monthly** | **1981-01** | **Current Month - 1** | ~1 month | 12 records + 1 annual |
| **Climatology** | Multi-Decadal (1991–2020) | Fixed Reference | Static baseline | 12 monthly averages |

- **Core Parameters (Verified in OpenAPI Registry)**:
  * Solar: `ALLSKY_SFC_SW_DWN` (All-sky GHI, W/m² or MJ/m²/day), `CLRSKY_SFC_SW_DWN` (Clearsky GHI).
  * Temperature & Humidity: `T2M` (Temperature at 2 meters, °C), `RH2M` (Relative Humidity at 2 meters, %).
  * Wind: `WS2M` (Wind Speed at 2m, m/s), `WS10M` (Wind Speed at 10m, m/s), `WD2M` (Wind Direction at 2m, degrees).
  * Precipitation & Pressure: `PRECTOTCORR` (Precipitation corrected, mm/hr), `PS` (Surface Pressure, kPa).

### 4.3 Spatial Grid & Availability for Project
- **Spatial Resolution**: Global **0.5° latitude $\times$ 0.625° longitude grid**.
- **Coverage**: **100% Global Coverage** (every latitude between -90° and +90°, every longitude between -180° and +180°). All project locations (Golden, Denver, Phoenix, Maui) are 100% available.
- **Volume Calculation**:
  * 1 Location $\times$ 1 Year Hourly JSON payload: $\approx 420\text{ KB}$.
  * For 4 locations $\times$ 5 years (2019–2023):
    $$4\text{ locations} \times 5\text{ years} \times 8,760\text{ hours} = \mathbf{175,200\text{ records (} \approx 8.4\text{ MB raw JSON)}}$$

---

## 5. Source 4 — US EIA Open Data API v2

### 5.1 Route Hierarchy & Dataset Architecture
An audit of `https://api.eia.gov/v2/electricity/` confirmed the available sub-routes:
1. `electric-power-operational-data`: Monthly and annual operations by state, sector, and energy source (Form EIA-923). (**Our active pipeline route**).
2. `retail-sales`: Electricity sales, revenue, customer counts, and average retail price by state.
3. `rto`: Hourly and daily electric power operations by balancing authority (Form EIA-930).
4. `facility-fuel`: Monthly and annual operations for individual utility-scale power plants.
5. `operating-generator-capacity`: Monthly operable generator inventory (Form EIA-860M).

### 5.2 Solar Operational Generation Availability
- **Active Endpoint**: `https://api.eia.gov/v2/electricity/electric-power-operational-data/data/`
- **Earliest Period**: **January 2001 (`2001-01`)**.
- **Latest Period**: **August 2026 (`2026-08`)** (reporting through active monthly release).
- **Available Frequencies**:
  * Monthly (`monthly`, query `M`, format `YYYY-MM`)
  * Quarterly (`quarterly`, query `Q`, format `YYYY-"Q"Q`)
  * Annual (`annual`, query `A`, format `YYYY`)
- **Metadata-Exposed Total Record Count**:
  * Query with `facets[fueltypeid][]=SUN&frequency=monthly&data[]=generation&length=0` returned:
    $$\mathbf{response.total = 86,787\text{ solar monthly records}}$$
  * *Verification*: Total record count is **explicitly exposed by the API without retrieving data rows**.
- **Geographic Coverage**: National total (`US`) and all 50 individual US States + DC + Census Divisions.
- **Data Attributes & Units**:
  * `generation`: Utility Scale Electricity Net Generation in **thousand megawatthours (MWh $\times 1,000$)**.
  * `sectorid` & `sectorDescription`: Electric Utility, Independent Power Producers (IPP), Commercial, Industrial.
  * `fueltypeid`: `SUN` (Solar Thermal and Photovoltaic).
- **Volume Calculation**:
  * For our 4 reference states (HI, CO, AZ, NJ) across all reporting sectors:
    $$4\text{ states} \times 4\text{ sectors} \times 12\text{ months/yr} \approx 192\text{ records/year}$$
  * For 5 years (2019–2023): $\approx \mathbf{960\text{ records (} \approx 180\text{ KB raw JSON)}}$.

---

## 6. Existing Project Data Inventory (AWS S3 Bucket)

An exhaustive S3 inventory was conducted across canonical prefixes in `solar-fleet-data-dev-dce2bda6`:

| Prefix / Layer | Object Count | Physical Bytes | Earliest Partition / Mod | Latest Partition / Mod | Data Nature |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`raw/pvdaq/`** | 7 objects | 54,168 B (0.05 MB) | 2026-10-26 | 2026-10-29 | **Metadata only** (`metric_definitions.json`). 0 raw telemetry CSVs. |
| **`raw/nsrdb/`** | 4 objects | 2,180,884 B (2.08 MB) | `year=2020` | `year=2020` | **Genuine sample** (Sites 10, 1202, 1275, 2105 for year 2020). |
| **`raw/nasa_power/`**| 15 objects | 347,810 B (0.33 MB) | `year=2018` | `year=2026` | **Genuine sample** (Site 2105 test windows). |
| **`raw/eia/`** | 3 objects | 560,989 B (0.54 MB) | `year=2024/month=01` | `year=2024/month=03` | **Genuine sample** (EIA solar monthly test records). |
| **`bronze/`** | 46 objects | 5,565,091 B (5.31 MB) | 2026-10-26 | 2026-10-29 | **Canonical Delta** (PVDAQ: 1,904; NSRDB: 20,143; NASA: 768; EIA: 1,629). |
| **`silver/`** | 207 objects | 6,289,806 B (6.00 MB) | 2026-10-26 | 2026-10-30 | **Canonical Delta** (Standardized, Deduplicated, Enriched). |
| **`gold/`** | 15,560 objects | 84,753,613 B (80.83 MB)| 2026-10-26 | 2026-10-30 | **Canonical Delta** (`dim_site`: 4, `dim_date`: 4,748, facts: ~40K rows). |
| **TOTAL CANONICAL**| **15,842 objects**| **99,752,361 B (~95.13 MB)**| — | — | **Baseline Smoke-Test Data Only** |

> [!IMPORTANT]
> **Strict Separation from Scale Tests**: The 25,916 objects (~2.32 TB) in `scale-tests/` generated during synthetic scale benchmarks are **strictly excluded** from this canonical inventory. The existing canonical S3 footprint contains only **~95 MB** of baseline smoke-test data.

---

## 7. Source-Wise Availability & Ingestion Gap Summary

| Data Source | Upstream Available Period | Available Sites / Coverage | Upstream Temporal Resolution | Available Variables / Metrics | Available Upstream Objects | Available Physical Volume | Existing Project Ingested Records | Existing Ingested S3 Bytes | Documented Ingestion Gap |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **NREL PVDAQ** | 1994-05-13 $\to$ 2025-07-29 | 1,862 systems (CONUS & Hawaii) | 1-min to 15-min | 86 distinct sensor channels (AC/DC kW, POA, Temp, V) | ~650,000 daily files | **1,189.44 GB (~1.16 TB)** | **1,904 rows** (Sample test) | 54.16 KB raw (5.3 MB Delta) | **99.996% of available PVDAQ data un-ingested**. Maui 2105 (15.8M rows) not yet ingested into raw. |
| **NREL NSRDB** | 1998 $\to$ 2025 (28 years) | 4 km grid across Americas & Hawaii | 30-min & 60-min | GHI, DNI, DHI, Temp, Wind, RH, Pressure, Zenith | NOT DETERMINABLE WITHOUT BULK S3 MANIFEST | NOT DETERMINABLE WITHOUT BULK S3 MANIFEST | **20,143 rows** (4 sites, year 2020) | 2.08 MB raw | **Only 1 year (2020) for 4 sites ingested**. Remaining 27 years un-ingested. |
| **NASA POWER** | 2001-01 $\to$ Present (Hourly); 1981 $\to$ Present (Daily) | Global 0.5° $\times$ 0.625° Grid | Hourly, Daily, Monthly, Climatology | GHI, Clearsky GHI, Temp, Wind, Humidity, Rain, Pressure | API on-demand stream | API on-demand stream | **768 rows** (Maui 2018 sample) | 0.33 MB raw | **Only 32 days of Maui telemetry ingested**. Over 22 years of hourly global data un-ingested. |
| **US EIA API v2** | 2001-01 $\to$ 2026-08 (25+ years) | All 50 US States + DC + National | Monthly, Quarterly, Annual | Generation (thousand MWh) by fuel & sector | API on-demand records | API on-demand records | **1,629 rows** (Baseline snapshot) | 0.54 MB raw | **85,158 solar monthly records un-ingested** (1,629 of 86,787 ingested = 1.88%). |

---

## 8. Practical Data Selection Options

The following three options offer controlled, incremental paths for genuine real-data ingestion without incurring uncontrolled cloud expenditure:

### OPTION A — Small / Cost-Controlled (Validation & Baseline Convergence)
* **Objective**: Ingest genuine operational data for the 4 baseline project locations across a 2-year window (2020–2021) to replace synthetic records with real physics and close the four-source loop.
* **Source Specifications**:
  * **PVDAQ**: Ingest **Maui Site 2105** (2020-01-01 to 2021-12-31, 2 years) from `pvdaq/2023-solar-data-prize/2105_OEDI/data/`.
  * **NSRDB**: GOES Aggregated PSM v4 hourly for 4 locations (Maui, Golden, Denver, Phoenix) for 2020–2021 (2 years).
  * **NASA POWER**: Hourly meteorology (`RE` community) for 4 locations for 2020–2021 (2 years).
  * **US EIA**: Monthly solar generation for 4 states (HI, CO, AZ, NJ) for 2020–2021 (24 months).
* **Estimated Volume & Requests**:
  * PVDAQ records: $\approx 6,400,000\text{ rows}$ ($pprox 80\text{ MB raw CSV}$).
  * NSRDB records: 4 sites $\times$ 2 years $\times$ 8,760 hours = **70,080 rows** ($pprox 4.4\text{ MB raw CSV}$).
  * NASA POWER records: 4 sites $\times$ 2 years $\times$ 8,760 hours = **70,080 rows** ($pprox 3.4\text{ MB raw JSON}$).
  * EIA records: 4 states $\times$ 4 sectors $\times$ 24 months = **384 rows** ($pprox 80\text{ KB raw JSON}$).
  * **Total Records**: **~6,540,544 records**.
  * **Total Raw Storage**: **~88 MB**.
  * **API Invocations**: 8 NSRDB calls (4 sites $\times$ 2 years) + 8 NASA calls + 1 EIA call = **17 API calls**.
* **Estimated AWS Cost**: **~$0.45 – $0.80** (Glue 2 DPUs $\times$ 15 min + minimal S3 storage).

---

### OPTION B — Medium / Business Analytics (Full Maui Operational Lifespan)
* **Objective**: Ingest the complete historical lifespan of Maui Site 2105 (December 2018 to November 2023, ~5 years) alongside matching NSRDB, NASA POWER, and EIA feeds to build production multi-year degradation and seasonal analytics.
* **Source Specifications**:
  * **PVDAQ**: Ingest **all 17 files for Maui Site 2105** (100% of available data: 2018-12-15 to 2023-11-15).
  * **NSRDB**: GOES Aggregated PSM v4 hourly for 4 locations for 2019–2023 (5 full years).
  * **NASA POWER**: Hourly meteorology for 4 locations for 2019–2023 (5 full years).
  * **US EIA**: Monthly solar generation for 4 states for 2019–2023 (60 months).
* **Estimated Volume & Requests**:
  * PVDAQ records: **15,810,109 rows** (**198.18 MB raw CSV**).
  * NSRDB records: 4 sites $\times$ 5 years $\times$ 8,760 hours = **175,200 rows** ($pprox 10.9\text{ MB raw CSV}$).
  * NASA POWER records: 4 sites $\times$ 5 years $\times$ 8,760 hours = **175,200 rows** ($pprox 8.4\text{ MB raw JSON}$).
  * EIA records: 4 states $\times$ 4 sectors $\times$ 60 months = **960 rows** ($pprox 180\text{ KB raw JSON}$).
  * **Total Records**: **~16,161,469 records**.
  * **Total Raw Storage**: **~218 MB**.
  * **API Invocations**: 20 NSRDB calls + 20 NASA calls + 2 EIA calls = **42 API calls**.
* **Estimated AWS Cost**: **~$1.20 – $2.00** (Glue 4 DPUs $\times$ 25 min + minimal S3 storage).

---

### OPTION C — Large / Extended Multi-Site Fleet & Historical Coverage
* **Objective**: Ingest the full 5-year Maui operational dataset plus 10 additional high-quality operational PVDAQ systems across CONUS (e.g., NIST Maryland canopy/ground systems, Golden CO test systems) across a 10-year window (2014–2024) to validate enterprise fleet-scale ingestion.
* **Source Specifications**:
  * **PVDAQ**: Maui Site 2105 (100%) + 10 selected QA-passed PVDAQ systems (e.g., Systems 10, 50, 4901, 4902, 4903) for 2014–2024.
  * **NSRDB**: GOES Aggregated PSM v4 hourly for 15 locations for 2014–2024 (11 years).
  * **NASA POWER**: Hourly meteorology for 15 locations for 2014–2024 (11 years).
  * **US EIA**: Monthly solar operational data for all 50 US States from 2014–2024 (11 years, 132 months).
* **Estimated Volume & Requests**:
  * PVDAQ records: $\approx 180,000,000\text{ rows}$ ($pprox 3.2\text{ GB raw CSV}$).
  * NSRDB records: 15 sites $\times$ 11 years $\times$ 8,760 hours = **1,445,400 rows** ($pprox 90\text{ MB raw CSV}$).
  * NASA POWER records: 15 sites $\times$ 11 years $\times$ 8,760 hours = **1,445,400 rows** ($pprox 70\text{ MB raw JSON}$).
  * EIA records: 50 states $\times$ 4 sectors $\times$ 132 months $\approx$ **26,400 rows** ($pprox 5.5\text{ MB raw JSON}$).
  * **Total Records**: **~182,917,200 records**.
  * **Total Raw Storage**: **~3.37 GB**.
  * **API Invocations**: 165 NSRDB calls + 165 NASA calls + 6 EIA calls = **336 API calls**.
* **Estimated AWS Cost**: **~$8.50 – $14.00** (Glue 10 DPUs $\times$ 60 min + S3 storage).

---

## 9. Domain Rules & Invariant Preservation

In strict alignment with the platform's architectural integrity:
1. **Maui Site 2105 Exclusivity**: Maui Site 2105 is the **sole operational solar generation site** in the verified baseline fleet. Golden, Denver, and Phoenix are **weather reference locations**.
2. **Missing Physical Sensor Invariants**:
   - Maui Site 2105 does not possess on-site POA irradiance or DC power sensors.
   - Sensor fields (`poa_irradiance_w_m2`, `dc_power_kw`, `module_temp_c`) **MUST REMAIN NULL**.
   - Derived calculations (`performance_ratio`, `expected_energy_kwh`, `inverter_efficiency`) **MUST REMAIN NULL** for Maui records.
   - Satellite GHI from NSRDB/NASA must NOT be substituted for measured on-site POA.
3. **Data Provenance & Isolation**:
   - Synthetic benchmark records retain `is_synthetic=true` and remain isolated in `scale-tests/`.
   - Genuine source records will be tagged `is_synthetic=false` and carry upstream provenance (`oedi_s3_key`, `nsrdb_api`, `nasa_power_api`, `eia_api_v2`).

---

## 11. Discovery Audit Code & Execution Artifacts

All empirical findings presented in this report were gathered using dedicated, read-only Python discovery scripts organized under the [scripts/source_availability_audit/](scripts/source_availability_audit/) directory.

### 11.1 Dedicated Audit Scripts Directory (scripts/source_availability_audit/)

| Script Name | Category / Source | Verified Discovery Scope | Command to Execute |
| :--- | :--- | :--- | :--- |
| **udit_oedi_pvdaq.py** | Source 1 (PVDAQ) | Inspects public OEDI S3 root, CSV & Parquet layouts, changelogs | .venv\Scripts\python.exe scripts/source_availability_audit/audit_oedi_pvdaq.py |
| **udit_oedi_pvdaq_systems.py**| Source 1 (PVDAQ) | Discovers 1,853 CSV systems and 157 Parquet system prefixes | .venv\Scripts\python.exe scripts/source_availability_audit/audit_oedi_pvdaq_systems.py |
| **nalyze_oedi_systems.py** | Source 1 (PVDAQ) | Parses master catalog (53.21B records, 1,862 systems, 1.16 TB) | .venv\Scripts\python.exe scripts/source_availability_audit/analyze_oedi_systems.py |
| **inspect_oedi_dates.py** | Source 1 (PVDAQ) | Establishes earliest (1994) and latest (2025) historical dates | .venv\Scripts\python.exe scripts/source_availability_audit/inspect_oedi_dates.py |
| **inspect_maui_2105_oedi.py** | Source 1 (PVDAQ) | Audits Maui 2105 files (17 files, 15.8M rows, 198 MB, 11 inverters) | .venv\Scripts\python.exe scripts/source_availability_audit/inspect_maui_2105_oedi.py |
| **udit_nsrdb_docs.py** | Source 2 (NSRDB) | Discovers Developer Network endpoints & products on developer.nlr.gov | .venv\Scripts\python.exe scripts/source_availability_audit/audit_nsrdb_docs.py |
| **udit_nsrdb_products.py** | Source 2 (NSRDB) | Audits GOES Aggregated PSM v4 (1998–2025, 4 km grid, 22 attributes) | .venv\Scripts\python.exe scripts/source_availability_audit/audit_nsrdb_products.py |
| **udit_nasa_power.py** | Source 3 (NASA) | Probes OpenAPI spec and manager microservice configuration | .venv\Scripts\python.exe scripts/source_availability_audit/audit_nasa_power.py |
| **udit_nasa_power_params.py**| Source 3 (NASA) | Audits RE parameters across Hourly (2001+), Daily/Monthly (1981+) | .venv\Scripts\python.exe scripts/source_availability_audit/audit_nasa_power_params.py |
| **udit_eia_api.py** | Source 4 (US EIA)| Queries route hierarchy & confirms 86,787 solar monthly records | .venv\Scripts\python.exe scripts/source_availability_audit/audit_eia_api.py |
| **udit_existing_s3_inventory.py**| Project S3 Lake | Scans canonical 
aw/, ronze/, silver/, gold/ (~95 MB baseline) | .venv\Scripts\python.exe scripts/source_availability_audit/audit_existing_s3_inventory.py |
| **udit_canonical_delta_logs.py** | Project S3 Lake | Parses Version 0 logs across Bronze (24,444 genuine baseline rows) | .venv\Scripts\python.exe scripts/source_availability_audit/audit_canonical_delta_logs.py |
| **
un_all_audits.py** | Master Runner | Runs the entire 11-step audit suite sequentially with status reporting | .venv\Scripts\python.exe scripts/source_availability_audit/run_all_audits.py |

---

## 10. Summary Answers to Strategic Audit Questions

| Strategic Discovery Question | Empirical Audit Finding |
| :--- | :--- |
| **Which source has the largest available dataset?** | **NREL PVDAQ / OEDI S3**: 1,862 systems containing **53,214,692,732 records (~1.16 TB)**. |
| **Which source has the longest historical coverage?** | **NASA POWER**: Continuous daily/monthly surface meteorology from **January 1, 1981 to Present (over 44 years)**. (PVDAQ spans 31 years: 1994–2025; NSRDB spans 28 years: 1998–2025; EIA spans 25 years: 2001–2026). |
| **Which source provides actual plant generation telemetry?** | **NREL PVDAQ**: Physical inverter and meter telemetry (`ac_power_kw`, `ac_energy_kwh`, voltage, PF). Maui Site 2105 provides 11 distinct inverter telemetry feeds. |
| **Which sources provide weather/solar resource information?** | **NSRDB** (Satellite GHI, DNI, DHI, Clearsky, Albedo at 4 km grid) and **NASA POWER** (MERRA-2 GHI, Ambient Temp, Wind Speed/Dir, Pressure, Rain at 0.5° grid). |
| **How much genuine data is already in our AWS project?** | Exactly **24,444 Bronze records (~3.0 MB raw data / ~95 MB total S3 storage)** across canonical prefixes. |
| **How much additional data could be selected for ingestion?** | From **6.5 million rows (~88 MB)** in Option A up to **182.9 million rows (~3.37 GB)** in Option C (or up to 53.2 billion rows if ingesting the full OEDI catalog). |
| **What is the recommended date range and locations for next ingestion?** | **Option B (2019–2023, 5 years)** covering the **complete operational lifespan of Maui Site 2105 (15.8M rows, 198 MB)** alongside matching NSRDB, NASA, and EIA feeds for our 4 baseline locations. |

---

> [!IMPORTANT]
> **Operational Confirmation**: In accordance with the mandatory directive, **this audit was strictly read-only metadata discovery**. No data downloads, API data requests, Glue jobs, Lambda invocations, or S3 modifications were performed. Execution is stopped awaiting user selection of Option A, B, or C.
