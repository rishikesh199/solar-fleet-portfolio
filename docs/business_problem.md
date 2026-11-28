# Business Problem

## Scenario
The company is a large-scale Solar Fleet Operator managing hundreds of utility-scale solar farms and commercial rooftop installations across North America. The portfolio generates gigawatts of power daily, contributing significantly to the grid.

## Current Challenges
- **Siloed Data**: Data is trapped in various proprietary systems (SCADA, separate inverter portals, external weather APIs).
- **Data Inconsistencies**: Schema drift from vendor updates causes pipeline breakages. Fields are often renamed or deprecated.
- **Data Quality**: Missing readings, duplicate records, and physically impossible values (e.g., negative irradiance or efficiency > 100%).
- **Manual Reporting**: Performance engineers spend weeks compiling monthly reports, leading to delayed insights.
- **Reactive Maintenance**: Without centralized high-quality data, maintenance is reactive rather than predictive, leading to high downtime and lost revenue.

## Platform Goals
1. **Centralize Ingestion**: Bring telemetry (PVDAQ), high-resolution irradiance (NSRDB), global meteorology (NASA POWER), and state-level grid operational generation (EIA v2) into a single AWS Data Lake.
2. **Standardize and Validate**: Automatically clean, standardize (Silver layer), calculate defensible energy with meter reset handling, and apply Data Quality rules to isolate bad data to quarantine.
3. **Dimensional Modeling**: Provide a clean Star Schema (Gold layer) for fast BI querying and executive decision support.
4. **Macro Grid Benchmark**: Compare site generation against aggregate state-level operational solar generation (EIA v2) to differentiate localized equipment downtime from regional curtailment or seasonal trends. (Note: Site-level financial billing uses direct PPA terms rather than macro retail proxies).
5. **Scalability & Idempotency**: Handle incremental loads reliably and scale to petabytes of data with idempotent Delta MERGE and Redshift staging patterns.

## Success Criteria
- Automated daily and hourly pipelines running with > 99% success rate.
- < 15 minute latency for data availability after pipeline execution.
- 100% of schema drift detected and handled automatically without pipeline failure.
- Dashboards loading in < 3 seconds.

## Stakeholders
- Executive Team
- Performance Engineers
- Operations & Maintenance (O&M)
- Data Scientists (for ML model development)
