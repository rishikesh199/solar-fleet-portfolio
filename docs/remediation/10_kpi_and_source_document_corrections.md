# Remediation Report: Phase 3 — KPI Formulas & Source Document Corrections

## 1. Executive Summary
Phase 3 reconciled the core solar engineering KPI formulas and data source contracts across the platform code (`glue/utils/business_rules.py`, `glue/gold/10_gold_energy_loss.py`, `glue/gold/11_gold_daily_metrics.py`), schema definitions, and system documentation. 

Specifically, this remediation:
1. Grounded expected energy calculation in the standard dimensional formula per IEC 61724.
2. Verified that Performance Ratio (PR) is **never artificially clamped** to $[0, 1]$ in code.
3. Updated data documentation to clarify the physical sensor boundaries: on-site Plane of Array (POA) irradiance remains unmonitored at Maui Site 2105; satellite Global Horizontal Irradiance (GHI) supports correlation analysis but **cannot substitute for POA** in contractual PR calculations.

---

## 2. Core Dimensional Engineering Formulation

### A. Expected Generation Formula (IEC 61724 Standard)
The platform evaluates modeled expected generation $E_{\text{expected}}$ according to the standard photovoltaic energy yield model:
$$E_{\text{expected}} = \left(\frac{H_{\text{POA}} \times P_{\text{STC}}}{G_{\text{STC}}}\right) \times \eta_{\text{derate}}$$

Where:
- $H_{\text{POA}}$: Cumulative daily Plane-of-Array insolation ($\text{kWh/m}^2$).
- $P_{\text{STC}}$: DC nameplate capacity at Standard Test Conditions ($\text{kWp}$).
- $G_{\text{STC}}$: Standard Test Conditions reference irradiance ($1.0\,\text{kW/m}^2 = 1,000\,\text{W/m}^2$).
- $\eta_{\text{derate}}$: System overall performance derate factor ($0.85$, accounting for inverter losses, DC wiring losses, module mismatch, soiling, and temperature coefficients).

Implementation in `glue/utils/business_rules.py`:
```python
DEFAULT_SYSTEM_DERATE_FACTOR = 0.85
G_STC_KW_M2 = 1.0  # Standard Test Conditions Irradiance (1000 W/m2 = 1.0 kW/m2)

def calculate_expected_generation(
    poa_irradiance_kwh_m2: float,
    nameplate_capacity_kwp: float,
    derate_factor: float = DEFAULT_SYSTEM_DERATE_FACTOR,
    g_stc: float = G_STC_KW_M2
) -> float:
    if poa_irradiance_kwh_m2 <= 0 or nameplate_capacity_kwp <= 0 or g_stc <= 0:
        return 0.0
    return float((poa_irradiance_kwh_m2 * nameplate_capacity_kwp / g_stc) * derate_factor)
```

### B. Performance Ratio (PR) Calculation
The Performance Ratio is defined as:
$$\text{PR} = \frac{E_{\text{actual}}}{E_{\text{reference}}} = \frac{E_{\text{actual}}}{(H_{\text{POA}} / G_{\text{STC}}) \times P_{\text{STC}}}$$

**Unclamped Guarantee**:
Previous implementations contained `F.least(F.lit(1.0), ...)` clamping. This was removed. Real-world solar assets can exhibit $\text{PR} > 1.0$ during cold, sunny winter days (due to high crystalline silicon cell efficiency below 25 °C), bifacial ground reflectance, or pyranometer calibration offsets. The platform preserves unclamped PR so data quality engines and performance engineers can detect real physical phenomena.

Implementation in `glue/utils/business_rules.py`:
```python
def calculate_performance_ratio(
    actual_energy_kwh: float,
    poa_irradiance_kwh_m2: float,
    nameplate_capacity_kw: float
) -> Optional[float]:
    if nameplate_capacity_kw <= 0 or poa_irradiance_kwh_m2 <= 0:
        return None
    reference_energy = (poa_irradiance_kwh_m2 / G_STC_KW_M2) * nameplate_capacity_kw
    if reference_energy <= 0:
        return None
    return float(actual_energy_kwh / reference_energy)
```

---

## 3. Data Source Boundaries & Sensor Realities

### Hawaii Maui Ocean Center (PVDAQ Site 2105) Reality
1. **Telemetry Equipment**: Site 2105 contains an AC revenue meter recording interval net generation.
2. **Missing Sensors**:
   - **No DC string or array monitoring**: DC power is unmeasured. Inverter efficiency cannot be calculated and must remain `NULL`.
   - **No On-Site Pyranometer**: Plane-of-Array (POA) irradiance is unmeasured on-site.
3. **Role of Satellite GHI**:
   - Historical satellite weather from NASA POWER and NSRDB provides Global Horizontal Irradiance (GHI).
   - Satellite GHI overlaps December 2018 and leap year 2020.
   - GHI is presented in `solar_analytics.v_weather_generation_correlation` for macro-meteorological trend analysis.
   - **Contractual Rule**: Satellite GHI **must not substitute for POA** in PR calculations. Therefore, in `fact_plant_daily` and `fact_energy_loss`, PR and expected generation for Site 2105 remain strictly `NULL` with loss classification `Suspected: INSUFFICIENT_WEATHER_DATA`.

---

## 4. Test Verification
The suite verifies that:
- PR is not clamped at 1.0: `test_performance_ratio_unclamped_dimensional_validity` passed.
- Missing on-site POA produces `NULL` rather than synthetic estimates: passed.
- Total passing unit tests: **151 passed**.
