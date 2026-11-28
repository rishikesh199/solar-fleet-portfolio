# DAX Measures

```dax
// Total Generation
Total Generation (kWh) = SUM('fact_generation_interval'[power_generated_kwh])

// Expected Generation
Expected Generation (kWh) = SUM('fact_generation_interval'[expected_power_kwh])

// Generation Loss
Generation Loss (kWh) = [Expected Generation (kWh)] - [Total Generation (kWh)]

// Performance Ratio (PR)
// Ratio of actual vs expected, accounting for irradiance and temperature
PR % = DIVIDE([Total Generation (kWh)], [Expected Generation (kWh)], 0) * 100

// Capacity Utilization Factor (CUF)
// Actual generation / (Plant Capacity * 24 hrs)
CUF % = 
VAR PlantCapacity = SUM('dim_site'[capacity_kw])
VAR HoursInPeriod = COUNTROWS('dim_date') * 24
RETURN DIVIDE([Total Generation (kWh)], (PlantCapacity * HoursInPeriod), 0) * 100

// Equipment Availability
Availability % = AVERAGE('fact_equipment_performance'[uptime_hours]) / 24 * 100

// Plant Rank
Plant Rank by PR = RANKX(ALL('dim_site'), [PR %], , DESC, Dense)

// Loss by Category
Loss by Category = SUM('fact_energy_loss'[lost_kwh])
```
