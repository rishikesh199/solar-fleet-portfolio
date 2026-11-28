# Semantic Model Design

## Tables to Import
From Redshift Serverless Gold layer via DirectQuery/Import:

**Fact Tables**:
- `fact_generation_interval`
- `fact_weather_hourly`
- `fact_plant_daily`
- `fact_equipment_performance`

**Dimension Tables**:
- `dim_date`
- `dim_site`
- `dim_equipment`
- `dim_weather_location`

## Relationships
- `fact_generation_interval.date_key` -> `dim_date.date_key` (Many-to-1)
- `fact_generation_interval.site_key` -> `dim_site.site_key` (Many-to-1)
- `fact_generation_interval.equipment_key` -> `dim_equipment.equipment_key` (Many-to-1)
- `fact_weather_hourly.location_key` -> `dim_weather_location.location_key` (Many-to-1)
- `fact_weather_hourly.date_key` -> `dim_date.date_key` (Many-to-1)

## Star Schema Diagram
```mermaid
erDiagram
    dim_date ||--o{ fact_generation_interval : "filters"
    dim_site ||--o{ fact_generation_interval : "filters"
    dim_equipment ||--o{ fact_generation_interval : "filters"
    
    dim_date ||--o{ fact_plant_daily : "filters"
    dim_site ||--o{ fact_plant_daily : "filters"
    
    dim_date ||--o{ fact_weather_hourly : "filters"
    dim_weather_location ||--o{ fact_weather_hourly : "filters"
```
