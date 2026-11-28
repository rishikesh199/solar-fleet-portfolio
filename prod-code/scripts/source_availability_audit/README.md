# FOUR-SOURCE UPSTREAM DATA AVAILABILITY & INVENTORY AUDIT SCRIPTS

This directory contains the complete suite of read-only, non-invasive discovery scripts used to audit upstream data availability across all four external data providers (NREL PVDAQ, NLR NSRDB, NASA POWER, US EIA) and inspect the canonical lakehouse inventory in our AWS S3 data lake (`solar-fleet-data-dev-dce2bda6`).

---

## 1. Safety & Non-Invasive Execution Guarantees

All scripts in this directory strictly adhere to read-only discovery protocols:
1. **Zero Data Downloads**: No bulk observation datasets, Parquet files, or CSV timeseries were downloaded or saved to disk.
2. **Zero Ingestion / S3 Mutations**: No objects were created, modified, or deleted in our AWS data lake (`s3://solar-fleet-data-dev-dce2bda6/`).
3. **Zero AWS Jobs**: No AWS Glue, Spark, PySpark, Athena, Lambda, or Step Functions workloads were launched.
4. **No NSRDB Download Requests**: No WKT export requests were submitted, and no email download triggers were executed.
5. **No Redshift Mutations**: Redshift serving tables remain 100% untouched.
6. **Credential Protection**: Secrets from AWS Secrets Manager are used purely in-memory and are never printed, logged, or exported.

---

## 2. Inventory of Discovery Scripts by Source

### Category 1: Source 1 — NREL PVDAQ / OEDI S3 Data Lake (`s3://oedi-data-lake/pvdaq/`)

| Script Name | Purpose & Verified Upstream Metrics | Command to Run |
| :--- | :--- | :--- |
| **`audit_oedi_pvdaq.py`** | Inspects root of `s3://oedi-data-lake/pvdaq/` using anonymous S3 access. Discovers primary CSV and Parquet subprefixes (`csv/pvdata/`, `parquet/pvdata/`, `2023-solar-data-prize/`) and catalog changelogs. | `.venv\Scripts\python.exe scripts/source_availability_audit/audit_oedi_pvdaq.py` |
| **`audit_oedi_pvdaq_systems.py`** | Paginates through `pvdaq/csv/pvdata/` (discovering **1,853 systems**) and `pvdaq/parquet/pvdata/` (discovering **157 systems**). Reads latest systems catalog `systems_20250729.csv` (**1,862 systems**). | `.venv\Scripts\python.exe scripts/source_availability_audit/audit_oedi_pvdaq_systems.py` |
| **`analyze_oedi_systems.py`** | Parses `systems_20250729.csv` metadata. Computes total archive volume (**53,214,692,732 records / 1,189.44 GB**), QA status (1,564 pass, 298 fail), 86 sensor channels, and extracts baseline site profiles (Sites 10, 1202, 1275, 2105). | `.venv\Scripts\python.exe scripts/source_availability_audit/analyze_oedi_systems.py` |
| **`inspect_oedi_dates.py`** | Discovers earliest recording (**1994-05-13**, System 50) and latest recording (**2025-07-29**, System 10) in the OEDI archive across 31 continuous years. | `.venv\Scripts\python.exe scripts/source_availability_audit/inspect_oedi_dates.py` |
| **`inspect_maui_2105_oedi.py`** | Locates **Maui Site 2105** under `pvdaq/2023-solar-data-prize/2105_OEDI/`. Audits all 17 physical files (**15,810,109 rows, 198.18 MB** across 11 inverters, 2 env loggers, 1 meter, 1 irradiance sensor) spanning 2018-12-15 to 2023-11-15 (4.92 years). | `.venv\Scripts\python.exe scripts/source_availability_audit/inspect_maui_2105_oedi.py` |

---

### Category 2: Source 2 — NLR / NREL NSRDB (`https://developer.nlr.gov/docs/solar/nsrdb/`)

| Script Name | Purpose & Verified Upstream Metrics | Command to Run |
| :--- | :--- | :--- |
| **`audit_nsrdb_docs.py`** | Probes the official Developer Network endpoint (`developer.nlr.gov`). Extracts product catalog and subpages (PSM v4 GOES Aggregated, Himawari, Meteosat, site-count API). | `.venv\Scripts\python.exe scripts/source_availability_audit/audit_nsrdb_docs.py` |
| **`audit_nsrdb_products.py`** | Audits **GOES Aggregated PSM v4.0.0** (`/api/nsrdb/v2/solar/nsrdb-GOES-aggregated-v4-0-0-download`), confirming it officially replaces PSM v3.2.2. Confirms continuous years **1998 through 2025** (28 years), **4 km grid**, **30/60-min intervals**, 22 attributes, and the WKT `/api/nsrdb/v2/site-count.json` API. | `.venv\Scripts\python.exe scripts/source_availability_audit/audit_nsrdb_products.py` |

---

### Category 3: Source 3 — NASA POWER (`https://power.larc.nasa.gov/api/temporal/`)

| Script Name | Purpose & Verified Upstream Metrics | Command to Run |
| :--- | :--- | :--- |
| **`audit_nasa_power.py`** | Probes NASA POWER system configuration API and OpenAPI registry (`v2.9.1`). Confirms microservice routes (`hourly/point`, `daily/point`, `monthly/point`, `climatology/point`). | `.venv\Scripts\python.exe scripts/source_availability_audit/audit_nasa_power.py` |
| **`audit_nasa_power_params.py`** | Queries Renewable Energy (`community=RE`) parameters across all 4 temporal levels. Audits definitions for `ALLSKY_SFC_SW_DWN` (GHI), `CLRSKY_SFC_SW_DWN`, `T2M`, `WS2M`, `WS10M`, `WD2M`, `RH2M`, `PRECTOTCORR`, and `PS` on a global 0.5° $\times$ 0.625° grid (Hourly: 2001–Present; Daily: 1981–Present). | `.venv\Scripts\python.exe scripts/source_availability_audit/audit_nasa_power_params.py` |

---

### Category 4: Source 4 — US EIA Open Data API v2 (`https://api.eia.gov/v2/`)

| Script Name | Purpose & Verified Upstream Metrics | Command to Run |
| :--- | :--- | :--- |
| **`audit_eia_api.py`** | Queries US EIA API v2 route hierarchy (`/v2/electricity/electric-power-operational-data/`, Form EIA-923). Uses `length=0` metadata query to establish that exactly **86,787 total solar monthly records** (`response.total = 86,787`) are available from **2001-01 through 2026-08** (over 25 years) across all 50 states without retrieving observation rows. | `.venv\Scripts\python.exe scripts/source_availability_audit/audit_eia_api.py` |

---

### Category 5: Canonical AWS S3 Lakehouse Audit (`solar-fleet-data-dev-dce2bda6`)

| Script Name | Purpose & Verified Upstream Metrics | Command to Run |
| :--- | :--- | :--- |
| **`audit_existing_s3_inventory.py`** | Scans canonical S3 prefixes (`raw/`, `bronze/`, `silver/`, `gold/`). Confirms our data lake currently holds only baseline smoke-test data (**29 raw objects, ~3.0 MB raw data; ~95 MB total canonical S3 storage**). Emits `s3_canonical_inventory.json`. | `.venv\Scripts\python.exe scripts/source_availability_audit/audit_existing_s3_inventory.py` |
| **`audit_canonical_delta_logs.py`** | Parses commit Version 0 Delta transaction logs (`_delta_log/00000000000000000000.json`) across Bronze, Silver, and Gold tables. Confirms exactly **24,444 genuine baseline records** in Bronze (`pvdaq`: 1,904; `nsrdb`: 20,143; `nasa`: 768; `eia`: 1,629). | `.venv\Scripts\python.exe scripts/source_availability_audit/audit_canonical_delta_logs.py` |

---

### Category 6: Deep-Dive Forensic Inspection Scripts (Maui Site 2105)

| Script Name | Purpose & Verified Metrics | Command to Run |
| :--- | :--- | :--- |
| **`inspect_maui_deep_dive.py`** | Inspects JSON system metadata and CSV headers/tails for all 15 component files in `2105_OEDI/data/`. Discovers component-specific date ranges and confirms sensor columns. | `.venv\Scripts\python.exe scripts/source_availability_audit/inspect_maui_deep_dive.py` |
| **`audit_maui_channels.py`** | Audits channels and columns across all 15 data streams, confirming absence of physical DC current or DC power sensors. | `.venv\Scripts\python.exe scripts/source_availability_audit/audit_maui_channels.py` |
| **`count_exact_lines_fast.py`** | Uses buffered byte reads to measure physical line densities and sample exact row counts across component files. | `.venv\Scripts\python.exe scripts/source_availability_audit/count_exact_lines_fast.py` |

---

### Category 7: Report Generation & Synthesis

| Script Name | Purpose | Command to Run |
| :--- | :--- | :--- |
| **`write_real_data_inventory_doc.py`** | Compiles all discovered metrics, source comparisons, and Options A, B, and C into the master deliverable document. | `.venv\Scripts\python.exe scripts/source_availability_audit/write_real_data_inventory_doc.py` |

---

## 3. Discovered Data Summary Matrix

```
========================================================================================================================
SOURCE AVAILABILITY SUMMARY AUDITED BY THIS SUITE
========================================================================================================================
1. NREL PVDAQ   : 1,862 systems | 53.21B records | 1,189.44 GB (~1.16 TB) | 1994 to 2025 | 1-15 min resolution
   ↳ Maui 2105  : 15 Data CSVs | ~3.96M physical rows (15.81M EAV records) | 198.18 MB | 11 inverters | 2018-12-15 to 2023-11-15
2. NREL NSRDB   : GOES Aggregated PSM v4 | 1998 to 2025 (28 yrs) | 4 km grid | 30 & 60-min | 22 attributes
3. NASA POWER   : Hourly (2001 to Present); Daily/Monthly (1981 to Present) | Global 0.5° grid | 9 core met parameters
4. US EIA API v2: Form 923 (86,787 records, 2001-2026) & Form 861M (retail prices) | All 50 States + US Total
5. Existing S3  : 24,444 Bronze rows | ~3.0 MB raw | ~95 MB total canonical storage (99.99% un-ingested)
========================================================================================================================
```

---

## 4. Master Strategy & Documentation Links
1. Master Ingestion Strategy & Selection Matrix:  
   [`docs/scale_validation/REAL_DATA/FIVE_YEAR_REAL_DATA_SELECTION_STRATEGY.md`](file:///c:/New%20folder/Gemini/AWS%20Data%20Eng%20Project/solar-fleet-data-platform/docs/scale_validation/REAL_DATA/FIVE_YEAR_REAL_DATA_SELECTION_STRATEGY.md)
2. Four-Source Upstream Data Availability & Inventory Report:  
   [`docs/scale_validation/REAL_DATA/REAL_SOURCE_DATA_AVAILABILITY_INVENTORY.md`](file:///c:/New%20folder/Gemini/AWS%20Data%20Eng%20Project/solar-fleet-data-platform/docs/scale_validation/REAL_DATA/REAL_SOURCE_DATA_AVAILABILITY_INVENTORY.md)

