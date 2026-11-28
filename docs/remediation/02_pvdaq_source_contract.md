# Phase 2 Deliverable: PVDAQ Source Semantics & Data Contract

## 1. Executive Summary & Forensic Audit of Source Telemetry

A forensic audit of the underlying raw NREL PVDAQ dataset for Maui Ocean Center (Site 2105) was conducted against the physical files stored in S3 (`raw/pvdaq/sample_meter_data.csv`), Bronze Parquet (`bronze/pvdaq/`), Silver Parquet (`silver/pv_measurements/`), and Redshift serving facts (`solar_analytics.fact_generation_interval`).

### Key Findings
1. **Source Column & Parameter Identity**:
   - The raw source CSV contains only two columns:
     - `measured_on`: Timestamp string formatted `YYYY-MM-DD HH:MM:SS`.
     - `meter_ac_output_(kwatts)_meter_150161`: Inverter AC power output.
   - The metric is **instantaneous/average AC power in kilowatts (kW)**.
2. **Energy Semantics**:
   - The source does **NOT** provide a cumulative energy register (there is no monotonically increasing counter or meter rollover).
   - `energy_kwh` is **interval energy**, derived mathematically from the average interval power:
     $$\text{interval\_energy\_kwh} = \text{ac\_power\_kw} \times \Delta t_{\text{hours}} = \text{ac\_power\_kw} \times 0.25\,\text{h}$$
   - The previous data dictionary claim that `raw_energy` was a cumulative meter register is **empirically disproven** for Site 2105.
3. **Sensor Availability & Missing Signal Inventory**:
   - `ac_power_kw`: **1,904 / 1,904 records (100% available)**.
   - `dc_power_kw`: **0 / 1,904 records (0% available — completely unmonitored)**.
   - `poa_irradiance`: **0 / 1,904 records (0% available — unmonitored pyranometer)**.
   - `ambient_temp`: **0 / 1,904 records (0% available)**.
   - `module_temp`: **0 / 1,904 records (0% available)**.
   - `inverter_efficiency`: **0 / 1,904 records (NOT CALCULABLE due to missing DC power)**.

---

## 2. Telemetry Cadence, Schedule & Expected Denominator

### Sampling Frequency
* **Interval Duration**: Exactly **15 minutes** (0.25 hours / 900 seconds).
* **Timezone**: Raw timestamps are recorded in local standard time (`Pacific/Honolulu`, UTC-10) and converted to UTC for database storage.

### Daily Interval Breakdown (Local Solar Calendar Date)
The dataset covers 21 distinct calendar days from Dec 14, 2018 to Jan 3, 2019:
* **Day 1 (2018-12-14)**: **38 intervals** (telemetry recording commenced at 14:30 local time).
* **Days 2 through 20 (19 full days)**: Exactly **96 intervals per day** ($19 \times 96 = 1,824$ intervals). Data is continuous 24/7 across daylight and nighttime hours.
* **Day 21 (2019-01-03)**: **42 intervals** (telemetry recording terminated at 10:15 local time).
* **Total Intervals**: $38 + 1,824 + 42 = \mathbf{1,904}$ intervals.

### Denominator Policy for Telemetry Coverage
* For full operational days (Days 2 to 20): The expected interval denominator is **96 intervals/day**. Coverage is $96 / 96 = 100\%$.
* For boundary/partial days (Days 1 and 21): Because telemetry started midday on Day 1 and ended morning on Day 21, evaluating against 96 intervals yields partial coverage ($38/96 = 39.6\%$ and $42/96 = 43.8\%$).
* **Policy Rule**: Never compare a plant-level sum containing multiple inverters against a single-inverter 96-interval denominator. For Site 2105, exactly 1 inverter (`2105_inv01`) is monitored.

---

## 3. Explicit Source-to-Canonical Unit Mapping Contract

| Source Field Name | Raw Source Unit | Canonical Unit | Conversion Applied | Quality / Boundary Rule |
| :--- | :--- | :--- | :--- | :--- |
| `meter_ac_output_(kwatts)_meter_150161` | Kilowatts (kW) | **kW** | Direct identity ($1.0 \times$) | Valid range: $0.0 \le P_{AC} \le 12.0\,\text{kW}$. |
| `interval_energy_kwh` | Derived from kW | **kWh** | $P_{AC} \times 0.25\,\text{h}$ | Valid range: $0.0 \le E_{int} \le 3.0\,\text{kWh}$. |
| `cumulative_energy_kwh` | Not in source | **kWh** | Running sum $\sum E_{int}$ | Monotonically non-decreasing. |
| `raw_dc_power` | Absent | **kW** | `NULL` | Must remain `NULL` (never 0.0). |
| `irradiance` | Absent | **W/m²** | `NULL` | Must remain `NULL` (never substitute GHI). |
| `ambient_temp` | Absent | **°C** | `NULL` | Must remain `NULL`. |
| `module_temp` | Absent | **°C** | `NULL` | Must remain `NULL`. |
| `inverter_efficiency` | Not calculable | **Ratio** | `NULL` | Requires valid time-aligned AC and DC power. |

---

## 4. Downstream Architectural Implications for Phase 3

1. **Equipment Availability**: Because neither DC voltage/current nor hardware alarm status registers exist in the raw telemetry, true physical equipment availability **CANNOT BE PROVED**. The existing metric must be explicitly documented and renamed as a `daylight_generation_observed_proxy` or kept as `NULL` / NOT_CALCULABLE for true equipment uptime.
2. **Performance Ratio (PR)**: Under IEC 61724, PR requires Plane-of-Array (POA) irradiance. Because POA irradiance is absent (`UNMONITORED_SENSOR`), **Maui Site 2105 PR must remain strictly `NULL`**.
3. **Expected Generation & Energy Loss**: In the absence of on-site POA irradiance or a calibrated physical transposition model, theoretical expected generation cannot be manufactured.
