"""Unit tests for Reverse Lineage Bridge (REQ-03)."""

import pytest
from glue.utils.lineage import LineageBridgeEntry, ReverseLineageBridge


class TestReverseLineageBridge:
    """Test suite verifying Gold KPI-to-source-record reverse lineage resolution."""

    @pytest.fixture
    def bridge(self) -> ReverseLineageBridge:
        return ReverseLineageBridge(transformation_version="v2.2.0")

    def test_deterministic_metric_instance_id(self, bridge: ReverseLineageBridge):
        id1 = bridge.generate_metric_instance_id("PERFORMANCE_RATIO", "Site_10", "SITE_DAY", 20230615)
        id2 = bridge.generate_metric_instance_id("PERFORMANCE_RATIO", "Site_10", "SITE_DAY", 20230615)
        id3 = bridge.generate_metric_instance_id("DAILY_ACTUAL_ENERGY_KWH", "Site_10", "SITE_DAY", 20230615)

        assert id1 == id2
        assert len(id1) == 64  # SHA-256
        assert id1 != id3

    def test_daily_energy_kpi_resolution(self, bridge: ReverseLineageBridge):
        # 4 representative 15-minute intervals totaling 100 kWh
        sample_intervals = [
            {
                "event_timestamp_utc": "2023-06-15T12:00:00Z",
                "energy_kwh": 25.0,
                "source_system": "pvdaq",
                "source_dataset": "raw/pvdaq/",
                "source_file": "s3://solar-fleet-data-dev/raw/pvdaq/site_10_20230615.csv",
                "business_key": "10#2023-06-15T12:00:00Z",
                "record_hash": "hash_int_1",
                "ingestion_run_id": "run_20230616_01",
                "equipment_id": "inv_01",
            },
            {
                "event_timestamp_utc": "2023-06-15T12:15:00Z",
                "energy_kwh": 25.0,
                "source_system": "pvdaq",
                "source_dataset": "raw/pvdaq/",
                "source_file": "s3://solar-fleet-data-dev/raw/pvdaq/site_10_20230615.csv",
                "business_key": "10#2023-06-15T12:15:00Z",
                "record_hash": "hash_int_2",
                "ingestion_run_id": "run_20230616_01",
                "equipment_id": "inv_01",
            },
            {
                "event_timestamp_utc": "2023-06-15T12:30:00Z",
                "energy_kwh": 25.0,
                "source_system": "pvdaq",
                "source_dataset": "raw/pvdaq/",
                "source_file": "s3://solar-fleet-data-dev/raw/pvdaq/site_10_20230615.csv",
                "business_key": "10#2023-06-15T12:30:00Z",
                "record_hash": "hash_int_3",
                "ingestion_run_id": "run_20230616_01",
                "equipment_id": "inv_01",
            },
            {
                "event_timestamp_utc": "2023-06-15T12:45:00Z",
                "energy_kwh": 25.0,
                "source_system": "pvdaq",
                "source_dataset": "raw/pvdaq/",
                "source_file": "s3://solar-fleet-data-dev/raw/pvdaq/site_10_20230615.csv",
                "business_key": "10#2023-06-15T12:45:00Z",
                "record_hash": "hash_int_4",
                "ingestion_run_id": "run_20230616_01",
                "equipment_id": "inv_01",
            },
        ]

        entries = bridge.trace_daily_energy_kpi(
            site_id="10",
            site_key=101,
            date_key=20230615,
            daily_energy_kwh=100.0,
            interval_records=sample_intervals,
        )

        assert len(entries) == 4
        assert all(e.contribution_weight == 0.25 for e in entries)
        assert all(e.is_measurement_available for e in entries)

        # Reverse resolution
        res = bridge.resolve_gold_kpi_to_sources(
            metric_name="DAILY_ACTUAL_ENERGY_KWH",
            site_id="10",
            date_key=20230615,
        )

        assert res["found"] is True
        assert res["metric_value"] == 100.0
        assert res["total_contributing_entries"] == 4
        assert "ACTUAL_ENERGY_INPUT" in res["components"]
        assert len(res["components"]["ACTUAL_ENERGY_INPUT"]) == 4
        assert "s3://solar-fleet-data-dev/raw/pvdaq/site_10_20230615.csv" in res["distinct_raw_files"]

    def test_multi_input_performance_ratio_trace(self, bridge: ReverseLineageBridge):
        # Multi-input test: PR combines PVDAQ interval generation, NSRDB weather POA, and plant capacity
        pvdaq_sample = [
            {
                "event_timestamp_utc": "2023-06-15T12:00:00Z",
                "energy_kwh": 80.0,
                "source_system": "pvdaq",
                "source_dataset": "raw/pvdaq/",
                "source_file": "s3://raw/pvdaq/site_10_20230615.csv",
                "business_key": "10#2023-06-15T12:00:00Z",
                "record_hash": "pv_hash_1",
                "ingestion_run_id": "run_pv_01",
            }
        ]

        weather_sample = [
            {
                "event_timestamp_utc": "2023-06-15T12:00:00Z",
                "poa_w_m2": 800.0,
                "source_system": "nsrdb",
                "source_dataset": "raw/nsrdb/",
                "source_file": "s3://raw/nsrdb/weather_20230615.csv",
                "location_key": "loc_10",
                "record_hash": "wx_hash_1",
                "ingestion_run_id": "run_wx_01",
            }
        ]

        entries = bridge.trace_performance_ratio_kpi(
            site_id="10",
            site_key=101,
            date_key=20230615,
            actual_energy_kwh=80.0,
            poa_irradiance_kwh_m2=1.0,  # 1 kWh/m2
            nameplate_capacity_kw=100.0,
            derate_factor=0.85,
            interval_records=pvdaq_sample,
            weather_records=weather_sample,
        )

        assert len(entries) == 3  # 1 pvdaq + 1 weather + 1 capacity
        roles = [e.component_role for e in entries]
        assert "ACTUAL_ENERGY_INPUT" in roles
        assert "POA_IRRADIANCE_INPUT" in roles
        assert "NAMEPLATE_CAPACITY_PARAM" in roles

        # Multi-input reverse resolution
        res = bridge.resolve_gold_kpi_to_sources(
            metric_name="PERFORMANCE_RATIO",
            site_id="10",
            date_key=20230615,
        )

        assert res["found"] is True
        assert len(res["distinct_source_systems"]) >= 2
        assert "pvdaq" in res["distinct_source_systems"]
        assert "nsrdb" in res["distinct_source_systems"]
        assert len(res["components"]["ACTUAL_ENERGY_INPUT"]) == 1
        assert len(res["components"]["POA_IRRADIANCE_INPUT"]) == 1
        assert len(res["components"]["NAMEPLATE_CAPACITY_PARAM"]) == 1

    def test_maui_site_2105_physics_constraint(self, bridge: ReverseLineageBridge):
        # Constraint test: Maui Site 2105 lacks POA pyranometer -> PR must be None
        entries = bridge.trace_performance_ratio_kpi(
            site_id="2105",
            site_key=2105,
            date_key=20230615,
            actual_energy_kwh=50.0,
            poa_irradiance_kwh_m2=None,  # Physically absent
            nameplate_capacity_kw=250.0,
            derate_factor=0.85,
            interval_records=[],
            weather_records=[],
        )

        assert len(entries) == 1
        entry = entries[0]
        assert entry.site_id == "2105"
        assert entry.metric_value is None  # Strictly None
        assert entry.is_measurement_available is False  # Strictly False
        assert entry.source_record_hash is None  # Strictly None, no fake hash
        assert "Site 2105 lacks on-site pyranometer" in entry.aggregation_metadata["contract_rule"]
        assert "Missing on-site POA pyranometer" in entry.aggregation_metadata["unavailability_reason"]

        res = bridge.resolve_gold_kpi_to_sources(
            metric_name="PERFORMANCE_RATIO",
            site_id="2105",
            date_key=20230615,
        )
        assert res["found"] is True
        assert res["metric_value"] is None
        assert res["is_measurement_available"] is False

    def test_storage_scale_assessment(self):
        assessment = ReverseLineageBridge.storage_and_scale_assessment(
            generation_sites=1,
            weather_locations=4,
            years=5,
        )

        params = assessment["parameters"]
        scale = assessment["scale"]
        cost = assessment["cost"]

        assert params["total_days"] == 1825
        assert params["generation_sites"] == 1
        assert params["weather_location_count"] == 4
        assert scale["total_historical_entries"] > 300_000
        assert scale["estimated_size_gb"] > 0
        assert cost["monthly_s3_storage_cost_usd"] < 5.0  # highly cost-effective in Delta format
        assert "Do NOT perform uncontrolled full historical lineage backfill" in assessment["recommendation"]
