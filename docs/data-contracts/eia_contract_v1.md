# DATA CONTRACT: US ENERGY INFORMATION ADMINISTRATION (EIA)
## Source Contract Version 1.2.0

**Contract ID:** `CTR-SRC-EIA-001`  
**Dataset:** `electricity_data` (EIA-923 Monthly Generation & EIA-861M Retail Sales)  
**Source System:** `US Energy Information Administration (EIA)`  
**Endpoint:** `https://api.eia.gov/v2/electricity/`  
**Target Silver Dataset:** `silver/eia_generation`, `silver/energy_context`  
**Target Gold Serving:** `solar_analytics.fact_eia_state_monthly`, `solar_analytics.fact_utility_rates_monthly`  

---

## 1. DATASET GRAIN & PRIMARY KEYS

- **Grain:** Monthly aggregate energy generation and commercial/retail electricity price by US State.
- **Natural Business Key:** `state + year_month_key + sector_id + fuel_type`
- **Surrogate Warehouse Keys:** `geography_key`, `year_month_key`
- **Temporal Resolution:** Monthly periods (`YYYY-MM`).

---

## 2. API REQUEST & AUTHENTICATION CONTRACT

- **Authentication:** `api_key` supplied via query parameter, sourced dynamically from AWS Secrets Manager (`solar-fleet/eia-api-key-dev`).
- **Pagination Strategy:** Offset-based pagination (`offset`, `length=5000`).
- **Resilience Mandate:** Checkpoint must persist pagination progress to avoid duplicate extraction upon network failure.
- **Reporting Delay & Revisions:** 60-day publishing delay followed by quarterly retrospective revisions.
- **Lookback Window:** 90 days lookback window configured in DynamoDB control table (`get_overlap_days('eia') = 90`).

---

## 3. ATTRIBUTE CONTRACT

| Column Name | Ingestion Type | Canonical Silver Type | Unit | Nullable | Valid Range | Description |
|---|---|---|---|---|---|---|
| `state` | STRING | VARCHAR(2) | None | NO | 2-letter US State Code | State postal code (e.g., CO, AZ, HI) |
| `year_month_key` | STRING/INT | INTEGER | YYYYMM | NO | `201901` to `202403` | Monthly dimension calendar key |
| `period` | STRING | VARCHAR(7) | None | NO | `YYYY-MM` | Original reporting period |
| `fuel_type` | STRING | VARCHAR(16) | None | NO | Constant `'SUN'` | Solar energy fuel identifier |
| `generation_mwh` | DOUBLE | DOUBLE | MWh | YES | `>= 0.0` | State-wide utility solar net generation |
| `retail_rate_cents_kwh`| DOUBLE| DOUBLE | Cents/kWh | YES | `0.0` to `100.0` | Commercial sector average retail electricity rate |
| `source_system` | STRING | VARCHAR(16) | None | NO | `'eia'` | Ingestion source identifier |

---

## 4. SLA & LATENCY

- **Refresh Frequency:** Monthly survey aggregation.
- **SLA Freshness Threshold:** 2,160 hours (90 days).
