# BUSINESS METRIC CONTRACT: GOLD SOLAR FLEET KPIS & LOSS ANALYTICS
## Gold KPI Specification Version 1.2.0

**Contract ID:** `CTR-BUS-GOLD-001`  
**Serving Database:** `solar_fleet_real_5y`  
**Serving Schema:** `solar_analytics`  
**Target Tables:**  
- `fact_plant_daily`
- `fact_generation_interval`
- `fact_energy_loss`
- `fact_equipment_performance`
- `fact_weather_hourly`  
**Target Views:**  
- `v_fleet_daily_summary`
- `v_plant_performance_ranking`
- `v_energy_loss_analysis`
- `v_weather_generation_correlation_operational`  

---

## 1. CANONICAL KPI FORMULAS & CALCULATION CONTRACT

### 1.1 Total Energy Generation ($E_{\text{actual}}$)
- **Definition:** The sum of measured interval alternating-current electrical energy delivered by the solar facility to the grid or distribution point.
- **Formula:**
  $$E_{\text{actual}} = \sum_{\text{day}} \text{ac_energy_kwh} \quad [\text{kWh}]$$
- **Invariants:** $E_{\text{actual}} \ge 0.0$. Negative net metering or auxiliary nighttime consumption is represented in auxiliary tracking fields, not subtracted from gross generation.

---

### 1.2 Specific Yield ($Y_f$)
- **Definition:** The total daily energy output normalized by the installed peak direct-current nameplate capacity. Expresses normalized energy production independent of facility size.
- **Formula:**
  $$Y_f = \frac{E_{\text{actual}}}{P_{\text{dc\_nameplate\_kw}}} \quad \left[\frac{\text{kWh}}{\text{kWp}}\right]$$
- **Expected Daily Range:** $0.0$ to $8.5 \text{ kWh/kWp}$. Values $> 9.0 \text{ kWh/kWp}$ trigger a physical validation alert.

---

### 1.3 Capacity Factor ($CF$)
- **Definition:** The ratio of actual energy produced over a 24-hour period to the theoretical maximum energy if the facility operated at full peak nameplate capacity continuously for 24 hours.
- **Formula:**
  $$CF = \frac{E_{\text{actual}}}{P_{\text{dc\_nameplate\_kw}} \times 24\text{ hours}} \times 100\% \quad [\%]$$
- **Expected Range:** $0.0\%$ to $35.0\%$ (daily fleet average: $15\% - 25\%$).

---

### 1.4 Performance Ratio ($PR$) & Physical Sensor Availability Mandate
- **Definition:** The ratio of actual electrical energy generated to the theoretical energy calculated from measured plane-of-array (POA) solar irradiance and asset nameplate capacity under standard test conditions (STC).
- **Canonical Formula:**
  $$PR = \frac{E_{\text{actual}}}{H_{\text{poa}} \times P_{\text{dc\_nameplate\_kw}} \times \eta_{\text{derate}}}$$
  Where:
  - $H_{\text{poa}} = \text{Daily cumulative measured plane-of-array irradiance } [\text{kWh/m}^2]$
  - $P_{\text{dc\_nameplate\_kw}} = \text{Facility nameplate DC rating } [\text{kWp}]$
  - $\eta_{\text{derate}} = 0.85 \text{ (Documented baseline temperature and soiling derate)}$

#### Critical Maui (Site 2105) Sensor Absence Contract:
- **PHYSICAL CONSTRAINT:** The Maui PVDAQ site (ID `2105`) lacks physical POA irradiance sensors and DC array telemetry in the upstream NREL OEDI archive.
- **CONTRACT MANDATE:**
  1. The platform **MUST NEVER synthesize or substitute satellite weather data (NSRDB or NASA GHI) as "measured POA sensor data"** to compute an artificial equipment PR.
  2. For Site 2105, **$PR \equiv \mathbf{NULL}$** across all fact tables and presentation views.
  3. Presentation dashboards must render Site 2105 PR as `"N/A - Sensor Unavailable"` rather than zero or an imputed value.
  4. For all other sites with functioning POA pyranometers (Sites 10, 34, 107), valid daytime $PR$ must be bounded: $0.0 \le PR \le 1.05$.

---

### 1.5 Energy Loss & Root-Cause Classification
- **Expected Energy ($E_{\text{expected}}$):**
  $$E_{\text{expected}} = H_{\text{poa}} \times P_{\text{dc\_nameplate\_kw}} \times \eta_{\text{derate}} \quad [\text{kWh}]$$
  *(Where physical POA is absent, satellite-modeled clear-sky irradiance is used strictly for fleet modeling, explicitly tagged as modeled).*
- **Energy Loss ($E_{\text{loss}}$):**
  $$E_{\text{loss}} = \max\left(0.0, E_{\text{expected}} - E_{\text{actual}}\right) \quad [\text{kWh}]$$
- **Suspected Loss Category Classification:**
  1. **`Suspected: Low Irradiance`**: Daily average daylight irradiance $< 200 \text{ W/m}^2$ (heavy overcast or precipitation).
  2. **`Suspected: Equipment Underperformance`**: Facility $PR < 0.50 \times \text{Fleet Average } PR$ while daylight irradiance $> 500 \text{ W/m}^2$ (inverter trip, string failure).
  3. **`Suspected: Availability Gap`**: Data completeness $< 80\%$ of expected daylight telemetry hours (logger offline, grid curtailment).
  4. **`Suspected: Data Gap`**: Consecutive missing readings $> 2.0$ daylight hours.
  5. **`Suspected: Normal / Unknown`**: Operational loss within expected degradation envelope ($PR \ge 0.75$).

---

## 2. SERVING MODEL SCHEMA BOUNDARIES

Serving fact models in Redshift Serverless (`fact_plant_daily`, `fact_energy_loss`, `fact_equipment_performance`) enforce:
- **Partition Distribution:** `DISTSTYLE KEY(site_key)` for plant/generation facts, co-located with `dim_site`.
- **Sort Key Alignment:** `SORTKEY(date_key, event_timestamp_utc)` for partition pruning.
- **Null Safety:** `COALESCE` logic in reporting views prevents aggregation errors during partial sensor outages.
