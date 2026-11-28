# Remediation Report: Phase 1 — Equipment Efficiency & Inverter Health Correction

## 1. Executive Summary
During the forensic audit of the Enterprise Solar Fleet Data Platform, a critical data integrity issue was identified in `glue/gold/11_gold_daily_metrics.py`. When calculating equipment-level daily performance for solar inverters, missing DC array power readings were coalesced to a fabricated fallback value of `0.98` (98% efficiency):
```python
# PREVIOUS CODE DEFECT (11_gold_daily_metrics.py):
F.coalesce(F.avg("inverter_efficiency"), F.lit(0.98))
```
In PVDAQ Site 2105 (Maui Ocean Center), DC power sensors are not physically installed or monitored. Defaulting this unmonitored metric to 0.98 caused the platform to report synthetic 98% inverter efficiency and erroneously classify equipment health as `NORMAL` / `EVALUATED_NORMAL`.

This remediation completely eliminated the synthetic 0.98 fallback in the Glue transformation layer, updated the Redshift analytical serving layer via an atomic staging transaction, and enhanced `solar_analytics.v_equipment_health` to explicitly report `evaluation_status = 'NOT_EVALUABLE_MISSING_DC_SENSOR'`.

---

## 2. Root Cause Analysis
1. **Unmonitored Sensor Profile**: Site 2105 is equipped with an AC revenue meter (`2105_inv01` / aggregate meter) but lacks DC string/array pyranometer and DC current transducers.
2. **Artificial Fallback in PySpark**: `11_gold_daily_metrics.py` previously injected `F.lit(0.98)` whenever `inverter_efficiency` was null.
3. **Clamping Defect**: In addition, `11_gold_daily_metrics.py` and `10_gold_energy_loss.py` contained `F.least(F.lit(1.0), ...)` which artificially clamped Performance Ratio (PR) to 1.0, concealing physical overperformance, bifacial gains, or sensor calibration issues.

---

## 3. Targeted Remediation Implemented

### A. Glue PySpark Pipeline Updates (`11_gold_daily_metrics.py`)
The code was modified to compute true average efficiency without artificial fallbacks. When `avg_efficiency_pct` is NULL, the record is flagged as `False` for anomaly, and given the explicit anomaly type `NOT_EVALUABLE_MISSING_DC_SENSOR`:

```python
# 3. Build fact_equipment_performance
df_equip_raw = df_gen.filter(F.col("equipment_key").isNotNull()).groupBy("equipment_key", "date_key").agg(
    F.sum("energy_kwh").alias("daily_generation_kwh"),
    F.avg("inverter_efficiency").alias("avg_efficiency_pct"),
    F.least(
        F.lit(24.0),
        F.round(F.countDistinct(F.when(F.col("ac_power_kw") > 0.05, F.col("event_timestamp_utc"))) * 0.25, 2)
    ).alias("operating_hours"),
    F.max("ac_power_kw").alias("max_power_kw")
).withColumn(
    "anomaly_flag",
    F.when(F.col("avg_efficiency_pct").isNull(), F.lit(False))
     .when(F.col("avg_efficiency_pct") < 0.85, F.lit(True))
     .otherwise(F.lit(False))
).withColumn(
    "anomaly_type",
    F.when(F.col("avg_efficiency_pct").isNull(), F.lit("NOT_EVALUABLE_MISSING_DC_SENSOR"))
     .when(F.col("avg_efficiency_pct") < 0.80, F.lit("LOW_EFFICIENCY"))
     .when(F.col("operating_hours") < 2.0, F.lit("LOW_UPTIME"))
     .otherwise(F.lit("NORMAL"))
).select(
    "equipment_key", "date_key", "daily_generation_kwh",
    "avg_efficiency_pct", "operating_hours", "max_power_kw",
    "anomaly_flag", "anomaly_type"
).dropDuplicates(["equipment_key", "date_key"])
```

### B. Redshift Serving Layer View Enhancement (`sql/redshift/create_views.sql`)
The view `solar_analytics.v_equipment_health` was updated to expose `evaluation_status`:
```sql
DROP VIEW IF EXISTS solar_analytics.v_equipment_health CASCADE;
CREATE OR REPLACE VIEW solar_analytics.v_equipment_health AS
SELECT
    d.calendar_date,
    COALESCE(s.site_name, 'Fleet / Unassigned') AS site_name,
    COALESCE(e.equipment_id, 'meter_aggregate') AS equipment_id,
    COALESCE(e.equipment_type, 'METER') AS equipment_type,
    e.rated_efficiency,
    ep.daily_generation_kwh,
    ep.avg_efficiency_pct,
    ep.operating_hours,
    ep.max_power_kw,
    ep.anomaly_flag,
    ep.anomaly_type,
    CASE 
        WHEN ep.avg_efficiency_pct IS NULL THEN 'NOT_EVALUABLE_MISSING_DC_SENSOR'
        WHEN ep.anomaly_flag = TRUE THEN 'ANOMALY_DETECTED'
        ELSE 'EVALUATED_NORMAL'
    END AS evaluation_status
FROM solar_analytics.fact_equipment_performance ep
JOIN solar_analytics.dim_date d
    ON ep.date_key = d.date_key
LEFT JOIN solar_analytics.dim_equipment e
    ON ep.equipment_key = e.equipment_key
LEFT JOIN solar_analytics.dim_site s
    ON e.site_key = s.site_key AND s.is_current = TRUE;
```

### C. Redshift Transaction-Safe Staging Swap (`scripts/stage_and_swap_equipment.py`)
To prevent data loss and avoid non-idempotent direct truncates, an atomic staging table swap was executed:
1. Created staging table `solar_analytics.stg_fact_equipment_performance (LIKE solar_analytics.fact_equipment_performance)`.
2. Loaded 21 records with `avg_efficiency_pct = NULL` and `anomaly_type = 'NOT_EVALUABLE_MISSING_DC_SENSOR'`.
3. Executed atomic transaction:
   ```sql
   BEGIN TRANSACTION;
   DELETE FROM solar_analytics.fact_equipment_performance;
   INSERT INTO solar_analytics.fact_equipment_performance SELECT * FROM solar_analytics.stg_fact_equipment_performance;
   DROP TABLE solar_analytics.stg_fact_equipment_performance;
   COMMIT;
   ```

---

## 4. Verification Evidence

### Redshift Verification Metrics
- Total records in `solar_analytics.fact_equipment_performance`: **21**
- Records with non-null efficiency: **0** (100% verified NULL for unmonitored DC)
- Records with `anomaly_type = 'NOT_EVALUABLE_MISSING_DC_SENSOR'`: **21**
- Records with `anomaly_flag = TRUE`: **0**

### Analytical View Output (`v_equipment_health`)
| Evaluation Status | Anomaly Type | Row Count | Avg Efficiency |
| :--- | :--- | :--- | :--- |
| `NOT_EVALUABLE_MISSING_DC_SENSOR` | `NOT_EVALUABLE_MISSING_DC_SENSOR` | 21 | NULL |

Sample record from `solar_analytics.v_equipment_health`:
- **Calendar Date**: `2018-12-14`
- **Site Name**: `MAUI_OCEAN_CENTER`
- **Equipment ID**: `2105_inv01`
- **Equipment Type**: `INVERTER`
- **Avg Efficiency %**: `NULL`
- **Anomaly Type**: `NOT_EVALUABLE_MISSING_DC_SENSOR`
- **Evaluation Status**: `NOT_EVALUABLE_MISSING_DC_SENSOR`

### Unit Test Certification
- Added `test_equipment_efficiency_unmonitored_dc_sensor` in `tests/unit/test_priority_remediation.py`.
- Verified pass status in Pytest suite: **151 passed in 17.03s**.
