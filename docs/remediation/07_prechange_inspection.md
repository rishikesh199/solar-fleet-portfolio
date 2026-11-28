# Targeted Pre-Change Forensic Inspection Report

**Date**: October 30, 2026  
**Environment**: AWS `us-east-1` | Account: `<AWS_ACCOUNT_ID>` | S3 Data Lake: `solar-fleet-data-dev-dce2bda6`  
**Git Branch**: `remediation/master-remediation`  
**Purpose**: Pre-change inspection of code, schemas, and serving data before executing targeted corrections across Phases 1 through 6.

---

## 1. Prior Execution Baseline & Evidence Summary

The latest forensic audit established empirical baseline integrity across all serving tables and analytical views. Prior statement executions confirmed on Amazon Redshift Serverless:

| Analytical View | Prior Statement ID | Status | Returned Rows | Verified Grain |
|---|---|---|---|---|
| `v_fleet_daily_summary` | `31a7dcda-0b47-42a5-b0f0-102f1b1433c8` | **FINISHED** | 21 | `calendar_date` |
| `v_plant_performance_ranking` | `dcaf6bd4-6336-4c4a-982f-2255e83d2e3f` | **FINISHED** | 21 | `(calendar_date, site_id)` |
| `v_energy_loss_analysis` | `1f457bcb-bbdf-4e0e-887b-a95fe0d7af5e` | **FINISHED** | 21 | `(calendar_date, site_id)` |
| `v_equipment_health` | `0a15351e-6899-4019-8dc4-b9d5d91dce1b` | **FINISHED** | 21 | `(calendar_date, equipment_id)` |
| `v_weather_generation_correlation` | `7dfea5a8-10ad-46ca-9fba-a880e7858ea1` | **FINISHED** | 21 | `(calendar_date, site_id)` |
| `v_eia_state_monthly_benchmark` | `e8dc786d-96d2-4058-aef9-abe5104d53fd` | **FINISHED** | 1,629 | `(state_code, year_month, sector_id, fuel_type_id)` |

---

## 2. Forensic Audit of Targeted Areas

### 2.1 Inverter Efficiency Fallback (`0.98`)
- **Current Code Behaviour**: In `glue/gold/11_gold_daily_metrics.py#L206`:
  ```python
  F.coalesce(F.avg("inverter_efficiency"), F.lit(0.98)).alias("avg_efficiency_pct")
  ```
- **Existing Serving Values**: All 21 rows in `fact_equipment_performance` and `v_equipment_health` display `avg_efficiency_pct = 0.98` and `anomaly_type = 'NORMAL'`.
- **Defect**: PVDAQ Site 2105 (Maui) meters only revenue AC power. DC array power is unmonitored ($P_{\text{DC}} = \text{NULL}$). The value 0.98 is an artificial fallback that disguises unmonitored sensor data as measured hardware health.
- **Target Files & Tables**:
  - `glue/gold/11_gold_daily_metrics.py`
  - `sql/redshift/create_views.sql` (`v_equipment_health`)
  - Redshift table: `solar_analytics.fact_equipment_performance`
  - S3 Delta table: `s3://.../gold/facts/fact_equipment_performance/`
- **Proposed Correction**: Remove `0.98` coalesce fallback. Set `avg_efficiency_pct = NULL` when DC power is absent. Set `anomaly_type = 'NOT_EVALUABLE_MISSING_DC_SENSOR'`. Add `evaluation_status` in `v_equipment_health`.
- **Expected Impact**: Inverter efficiency will be strictly `NULL` for all 21 Maui dates. Operating hours and daily AC generation will remain unchanged.

### 2.2 Weather-Generation Correlation Join Grain
- **Current Code Behaviour**: In `sql/redshift/create_views.sql#L104-114`:
  ```sql
  WITH daily_weather AS (
      SELECT date_key, AVG(ghi_w_m2) AS avg_ghi_w_m2 ...
      FROM solar_analytics.fact_weather_hourly
      GROUP BY date_key
  )
  ...
  LEFT JOIN daily_weather w ON p.date_key = w.date_key;
  ```
- **Existing Serving Values**: 21 rows returned because only Maui has Dec 2018 weather.
- **Defect**: Aggregates weather strictly by `date_key`, without location awareness. If multiple plants or weather locations overlap on dates, weather metrics from unrelated locations would be averaged together, causing cross-location contamination and join fanout.
- **Target Files & Tables**:
  - `sql/redshift/create_views.sql` (`v_weather_generation_correlation`)
  - Redshift View: `solar_analytics.v_weather_generation_correlation`
- **Proposed Correction**: Aggregate weather by `(weather_location_key, date_key)`. Join `fact_plant_daily` to `dim_site` and canonical `dim_weather_location` using coordinates (`ROUND(s.latitude, 2) = ROUND(wl.latitude, 2) AND ROUND(s.longitude, 2) = ROUND(wl.longitude, 2)`).
- **Expected Impact**: Preserves exactly 21 generation dates for Maui, while ensuring robust multi-site safety.

### 2.3 PR Clamping to [0, 1]
- **Current Code Behaviour**: In `glue/gold/10_gold_energy_loss.py#L198` and `glue/gold/11_gold_daily_metrics.py#L166`:
  ```python
  F.least(F.lit(1.0), F.round(F.col("daily_generation_kwh") / (F.col("effective_peak_sun_hours") * F.col("capacity_kwp")), 4))
  ```
- **Defect**: Artificially limits Performance Ratio to $1.0$, hiding physical overperformance, pyranometer calibration drift, or sensor mismatches.
- **Target Files**:
  - `glue/gold/10_gold_energy_loss.py`
  - `glue/gold/11_gold_daily_metrics.py`
  - `glue/utils/business_rules.py`
- **Proposed Correction**: Remove `F.least(F.lit(1.0), ...)` clamping. Valid ratios $> 1.0$ will be preserved and flagged via DQ checks rather than silently clipped. Maui PR remains `NULL`.

### 2.4 Lake Formation DROP Permissions & Terraform Drift
- **Current Code & Cloud Behaviour**:
  - `solar-fleet-glue-execution-dev` has catalog `DROP` permissions across all 4 databases.
  - S3 bucket is registered in Lake Formation with Service-Linked Role `AWSServiceRoleForLakeFormationDataAccess` (`NOT_VERIFIED` standard baseline).
  - Terraform module `infra/terraform/modules/lake_formation/main.tf` declares custom `role_arn = var.admin_role_arn`.
- **Target Files**:
  - `infra/terraform/modules/lake_formation/main.tf`
  - AWS Lake Formation Permissions
- **Proposed Correction**: Update Terraform to reflect Service-Linked Role registration (`use_service_linked_role = true`). Remove unneeded `DROP` permissions from `solar-fleet-glue-execution-dev` on production databases.
- **Expected Impact**: Elimination of Terraform drift and least-privilege catalog hardening.

### 2.5 Historical Weather & EIA Precision
- **Audit Findings**:
  - Maui NASA POWER Silver contains 552 records across historical Dec 2018 and near-real-time Oct 2026.
  - EIA unit scaling: $596,858.544 \times 1,000 = 596,858,544.27\,\text{MWh}$ represents a floating-point display precision artifact rather than an engineering error. Row-level reconciliation must verify each of the 1,629 records.
- **Target Files**:
  - `docs/remediation/12_historical_weather_and_eia_reconciliation.md`

---

## 3. Pre-Change Inspection Sign-Off
All target files, baseline values, defects, and proposed changes have been verified. Execution of Phase 1 commences immediately.
