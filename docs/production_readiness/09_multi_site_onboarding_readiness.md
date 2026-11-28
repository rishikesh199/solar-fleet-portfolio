# 09 — Multi-Site Onboarding Readiness Framework
## Configuration-Driven Plant Registration, Sensor Contracts, and Dimension Evolution

---

## 1. Executive Summary

A critical weakness of prototype solar data platforms is hardcoding plant IDs, coordinate rules, or capacity values directly into PySpark transformation jobs. Onboarding a new solar plant in an enterprise fleet must be metadata- and configuration-driven, eliminating the need to modify, re-test, and redeploy core Glue pipeline code.

This framework details the repeatable, automated procedure for onboarding new utility solar assets into the platform.

---

## 2. Configuration-Driven Architecture

New solar assets are onboarded by registering their physical and contractual attributes in the centralized site registry (`glue/utils/locations.py` / DynamoDB site configuration), which automatically cascades to SCD Type 2 dimension tables (`dim_site`), sensor inventories (`dim_equipment`), and the deterministic weather bridge (`bridge_site_weather_location`).

### Canonical Site Metadata Contract
```python
# glue/utils/locations.py
FLEET_SITE_REGISTRY: Dict[str, Dict[str, Any]] = {
    "NEW_SITE_ID": {
        "site_key": 3001,
        "site_id": "3001",
        "name": "Mojave Desert Solar One",
        "city": "Barstow",
        "state": "CA",
        "latitude": 34.8958,
        "longitude": -117.0173,
        "capacity_kw": 2500.0,
        "tz_offset": -8,
        "timezone": "America/Los_Angeles",
        "weather_location_key": 5,      # Associated canonical weather grid
        "has_dc_monitoring": True,      # If True, enables inverter efficiency evaluation
        "has_poa_pyranometer": True,    # If True, enables contractual PR calculation
        "module_type": "MONO_SI_PERC",
        "tracking_type": "SINGLE_AXIS",
        "tilt_deg": 0.0,
        "azimuth_deg": 180.0,
        "install_date": "2024-06-01"
    }
}
```

---

## 3. Repeatable 4-Step Onboarding Workflow

```mermaid
flowchart LR
    Step1["1. Register Metadata\n(Registry / Config)"] --> Step2["2. Provision Grid Bridge\n(bridge_site_weather)"]
    Step2 --> Step3["3. SCD2 Ingestion\n(dim_site & dim_equipment)"]
    Step3 --> Step4["4. Ingestion Activation\n(DynamoDB Watermark)"]
```

### Step 1: Metadata Registration
- Add site definition to `FLEET_SITE_REGISTRY` with coordinates, capacity, timezone, and sensor inventory flags.
- Define whether the plant possesses on-site pyranometers (`has_poa_pyranometer`) and DC string sensors (`has_dc_monitoring`).

### Step 2: Weather Bridge Provisioning
- The spatial resolver `resolve_weather_location_key(lat, lon)` identifies the nearest canonical NSRDB/NASA grid point.
- Inserts a deterministic row into `solar_analytics.bridge_site_weather_location`:
  ```sql
  INSERT INTO solar_analytics.bridge_site_weather_location (
      site_key, weather_location_key, mapping_type, distance_km, effective_from, effective_to, is_current
  ) VALUES (3001, 5, 'REGIONAL_GRID', 4.2, CURRENT_TIMESTAMP, '9999-12-31 23:59:59', TRUE);
  ```

### Step 3: Automated Dimension Synchronization (SCD Type 2)
- Next execution of `08_gold_dimensions.py` automatically reads the updated registry:
  - Inserts new record into `dim_site` with `is_current = TRUE`.
  - Registers inverters and pyranometers in `dim_equipment`.
  - Zero modifications to PySpark job scripts.

### Step 4: Ingestion Watermark Activation
- Insert initial watermark record into `solar-fleet-ingestion-control` DynamoDB table:
  ```json
  {
    "source_name": "pvdaq",
    "dataset_name": "system_3001",
    "watermark_date": "2024-06-01",
    "status": "READY",
    "overlap_days": 3
  }
  ```
- Step Functions automatically discovers the new system ID and begins incremental ingestion on the next scheduled EventBridge trigger.

---

## 4. Multi-Site Testing Certification

The platform test suite explicitly validates multi-site behavior in `tests/unit/test_priority_remediation.py`:
- `test_bridge_site_weather_location_fanout_immunity`: Verified that 4 plants generating concurrently on identical dates produce exactly 4 output rows with zero fanout.
- `test_spatial_weather_location_mapping`: Verified that coordinates map deterministically to keys 1–4, and unknown/out-of-bounds coordinates return `None` rather than defaulting to Maui.
- Total passing tests: **154 passed in 18.03s**.
