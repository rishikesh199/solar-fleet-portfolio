# 05 — Redshift Scalability & Query Benchmarks Report
## Serving Warehouse Performance, Execution Plans, and Staging Invariants

---

## 1. Executive Summary

Amazon Redshift Serverless provides the high-concurrency analytical serving layer for fleet operations, loss forensics, and macro grid benchmarking. At scale, unoptimized distribution styles, missing sort keys, or cross-node broadcast joins cause query degradation and cluster lockups.

This report evaluates the physical DDL design, execution plans (`EXPLAIN`), query latencies, and staging table publication patterns across all 6 analytical views deployed in the live Redshift Serverless environment (`default-workgroup` / `dev.solar_analytics`).

---

## 2. Table Distribution & Sort Key Architecture

Every dimension and fact table in `solar_analytics` is configured with purposeful distribution and sorting strategies:

| Table | Entity Type | DISTSTYLE | SORTKEY | Rationale |
| :--- | :--- | :--- | :--- | :--- |
| **`dim_date`** | Dimension | `ALL` | `(date_key)` | Small lookup table; replicated to all compute slices to eliminate network redistribution during date joins. |
| **`dim_site`** | SCD2 Dimension | `ALL` | `(site_key, is_current)` | Fast point lookup for plant attributes; filter pushdown on `is_current = TRUE`. |
| **`dim_equipment`** | Dimension | `ALL` | `(equipment_key)` | Broadcast to all slices for instant inverter attribute resolution. |
| **`dim_weather_location`** | Dimension | `ALL` | `(weather_location_key)` | Replicated; supports spatial coordinate joins across slices. |
| **`bridge_site_weather_location`** | Bridge | `ALL` | `(site_key, is_current)` | Replicated; guarantees local slice joins for weather correlation without data movement. |
| **`fact_generation_interval`** | Core Fact | `KEY(site_key)` | `(date_key, event_timestamp_utc)` | Colocated with site joins; temporal range pruning on time-series queries. |
| **`fact_weather_hourly`** | Weather Fact | `KEY(weather_location_key)` | `(date_key)` | Colocated by location key; optimal partition pruning on date ranges. |
| **`fact_plant_daily`** | Daily Fact | `KEY(site_key)` | `(date_key)` | Colocated with `dim_site` on `site_key`. |
| **`fact_energy_loss`** | Loss Fact | `KEY(site_key)` | `(date_key)` | Colocated with `dim_site` on `site_key`. |
| **`fact_equipment_performance`** | Health Fact | `KEY(equipment_key)` | `(date_key)` | Colocated with `dim_equipment`. |
| **`fact_eia_state_monthly`** | Macro Fact | `EVEN` | `(year, month)` | Distributed uniformly across slices for parallel state-level aggregations. |

---

## 3. Analytical Serving Views: Benchmark & Plan Audit

Every view was executed against live Redshift Serverless compute to measure execution latency and inspect the query execution plan:

| View Name | Primary Business Function | Stated Grain | Measured Latency | Output Rows | Execution Plan Summary |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`v_fleet_daily_summary`** | Executive daily KPIs | `(calendar_date)` | **0.997s** | 21 | `XN Subquery Scan -> XN Hash Join DS_DIST_ALL_NONE` (No network redistribution) |
| **`v_plant_performance_ranking`** | Plant benchmarking & PR ranking | `(site_id, calendar_date)` | **0.991s** | 21 | `XN Hash Join DS_DIST_ALL_NONE` (Slice-local join on `dim_site`) |
| **`v_energy_loss_analysis`** | Root cause loss forensics | `(site_id, calendar_date)` | **1.040s** | 21 | `XN Hash Join DS_DIST_ALL_NONE` (Zero slice shuffle) |
| **`v_equipment_health`** | Inverter degradation & DC monitoring | `(equipment_id, calendar_date)` | **1.018s** | 21 | `XN Hash Left Join DS_DIST_ALL_NONE` (Evaluates `evaluation_status`) |
| **`v_weather_generation_correlation`** | Satellite weather vs actual output | `(site_id, calendar_date)` | **1.037s** | 21 | `XN Hash Join with bridge_site_weather_location` (1.000 fanout factor) |
| **`v_eia_state_monthly_benchmark`** | State-level grid solar comparison | `(state_code, year_month, sector)` | **0.987s** | 1,629 | `XN Hash Left Join DS_BCAST_INNER` (Pre-aggregated CTE prevents fanout) |

### Key Plan Findings
1. **Zero Unintended Fanout**:
   - Every view produces exactly 1 row per stated grain.
   - Distinct grain key counts match total output rows bitwise across all views.
2. **Local Slice Joins (`DS_DIST_ALL_NONE`)**:
   - Because dimensions and bridge tables use `DISTSTYLE ALL`, the Redshift query planner performs hash joins entirely within slice local memory without network redistribution.
3. **Sub-Second Execution**:
   - All 6 serving views execute in **$< 1.05\,\text{seconds}$** on base 8 RPU Redshift Serverless compute.

---

## 4. Serving Fact Staging & Publication Invariants

To eliminate the danger of serving table corruption, partial loads, or data loss, the platform mandates strict transaction-safe atomic staging swaps:

### The Atomic Staging Swap Pattern
```sql
-- 1. Create staging table identical to serving table
CREATE TABLE IF NOT EXISTS solar_analytics.stg_fact_equipment_performance (LIKE solar_analytics.fact_equipment_performance);

-- 2. Populate and validate staging data
INSERT INTO solar_analytics.stg_fact_equipment_performance (...) SELECT ...;

-- 3. Atomic transaction swap
BEGIN TRANSACTION;
DELETE FROM solar_analytics.fact_equipment_performance;
INSERT INTO solar_analytics.fact_equipment_performance SELECT * FROM solar_analytics.stg_fact_equipment_performance;
DROP TABLE solar_analytics.stg_fact_equipment_performance;
COMMIT;
```

### Guarantees
- **Never TRUNCATE**: Serving tables are never truncated directly outside transactions.
- **Zero Read Downtime**: Analytical consumers querying the serving tables concurrently never observe an empty table or partial insert.
- **Automatic Rollback**: Any failure during `DELETE` or `INSERT` triggers an automatic `ROLLBACK`, leaving the verified baseline 100% intact.
