# Dashboard Design

## 1. Executive Fleet Overview
- **Target Audience**: C-Suite, VP of Operations
- **Key Visuals**:
  - Map of all sites, color-coded by PR status (Green/Yellow/Red).
  - KPI Cards: Total Fleet Capacity, Fleet-wide PR, Total Generation (YTD), Revenue equivalent.
  - Bar Chart: Bottom 10 Performing Sites.
- **Interactivity**: Click state/region on map to filter KPI cards.

## 2. Plant Performance
- **Target Audience**: Performance Engineers
- **Key Visuals**:
  - Line Chart: Actual vs Expected Generation over time (daily/hourly).
  - Gauge Chart: Current PR vs Target PR (e.g., 80%).
  - Table: Site details (Inverter count, Panel type, Commission date).

## 3. Equipment Performance
- **Target Audience**: O&M Team
- **Key Visuals**:
  - Scatter Plot: Inverter Efficiency vs Temperature (spotting overheating issues).
  - Heatmap: Inverter faults by time of day.
  - Matrix: Equipment list ranked by fault count and downtime hours.

## 4. Energy Loss
- **Target Audience**: Performance Engineers, Financial Analysts
- **Key Visuals**:
  - Waterfall Chart: Showing expected energy -> Soiling Loss -> Shading Loss -> Inverter Clipping -> Availability Loss -> Actual Delivered Energy.

## 5. Weather vs Generation
- **Target Audience**: Data Scientists, Engineers
- **Key Visuals**:
  - Dual Axis Line Chart: GHI (Irradiance) and Total Generation.
  - Scatter Plot: GHI vs Generation with a trend line (identifying underperformance on clear days).

## 6. Data Quality / Platform Health
- **Target Audience**: Data Engineering Team
- **Key Visuals**:
  - KPI Cards: Overall DQ Score, Rows Quarantined Today.
  - Line Chart: DQ Score trend over the last 30 days.
  - Table: Latest Glue job statuses and durations.
