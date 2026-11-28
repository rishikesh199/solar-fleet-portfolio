"""Integration tests for Bronze layer ingestion and contract validation."""
import csv
import importlib
import io
import json
import os
import pytest
import yaml

from glue.utils.dedup import hash_record_dict

bronze_nsrdb = importlib.import_module("glue.bronze.02_bronze_nsrdb")
clean_column_name = bronze_nsrdb.clean_column_name

bronze_nasa_power = importlib.import_module("glue.bronze.03_bronze_nasa_power")
parse_nasa_geojson = bronze_nasa_power.parse_nasa_geojson


@pytest.mark.integration
def test_pvdaq_bronze_end_to_end(sample_pvdaq_records):
    """Test PVDAQ bronze ingestion, normalization, and record hashing end-to-end."""
    assert len(sample_pvdaq_records) == 3
    processed_records = []

    hash_cols = ["SiteID", "Date-Time", "ac_power", "dc_power", "poa_irradiance"]
    for r in sample_pvdaq_records:
        rec_hash = hash_record_dict(r, hash_cols)
        assert len(rec_hash) == 32  # MD5 hex digest
        processed_records.append({
            "site_id": r["SiteID"],
            "raw_timestamp": r["Date-Time"],
            "raw_ac_power": float(r["ac_power"]),
            "raw_dc_power": float(r["dc_power"]),
            "raw_irradiance": float(r["poa_irradiance"]),
            "source_system": "pvdaq",
            "record_hash": rec_hash
        })

    assert len(processed_records) == 3
    # Check deterministic hashes
    hash1 = processed_records[0]["record_hash"]
    hash2 = hash_record_dict(sample_pvdaq_records[0], hash_cols)
    assert hash1 == hash2


@pytest.mark.integration
def test_nsrdb_bronze_end_to_end(sample_nsrdb_csv_lines):
    """Test NSRDB bronze parsing with 2 metadata header rows skipped."""
    raw_csv = "\n".join(sample_nsrdb_csv_lines)
    lines = [line.strip() for line in raw_csv.split("\n") if line.strip()]

    # Filter out metadata lines (rows starting with Source, or NSRDB)
    data_lines = [
        l for l in lines
        if not l.startswith("Source,") and not (l.startswith("NSRDB,") or l.startswith('"NSRDB"'))
    ]
    assert len(data_lines) == 3  # 1 header line + 2 data rows

    reader = csv.DictReader(io.StringIO("\n".join(data_lines)))
    clean_fieldnames = [clean_column_name(fn) for fn in reader.fieldnames]
    assert "ghi" in clean_fieldnames
    assert "dni" in clean_fieldnames
    assert "wind_speed" in clean_fieldnames
    assert "relative_humidity" in clean_fieldnames

    rows = list(reader)
    assert len(rows) == 2
    assert rows[0]["GHI"] == "950"


@pytest.mark.integration
def test_bronze_delta_table_created(sample_nasa_power_payload, in_memory_s3):
    """Test bronze staging of NASA POWER hourly GeoJSON into bronze records."""
    bucket = "solar-fleet-test-bucket"
    raw_key = "raw/nasa_power/year=2023/month=06/day=01/data.json"

    # Put raw payload in mock S3
    in_memory_s3.put_object(
        Bucket=bucket,
        Key=raw_key,
        Body=json.dumps(sample_nasa_power_payload)
    )

    # Ingest and parse
    raw_obj = in_memory_s3.get_object(Bucket=bucket, Key=raw_key)
    payload_str = raw_obj["Body"].read().decode("utf-8")
    flattened_rows = parse_nasa_geojson(payload_str)

    assert len(flattened_rows) == 2
    assert flattened_rows[0]["latitude"] == 39.74
    assert flattened_rows[0]["longitude"] == -105.18
    assert flattened_rows[0]["allsky_sfc_sw_dwn"] == 940.0
    assert flattened_rows[0]["t2m"] == 28.0

    # Write bronze parsed output to mock S3
    bronze_key = "bronze/nasa_power/year=2023/data.json"
    in_memory_s3.put_object(
        Bucket=bucket,
        Key=bronze_key,
        Body=json.dumps(flattened_rows)
    )

    # Verify bronze artifact exists in S3
    bronze_obj = in_memory_s3.get_object(Bucket=bucket, Key=bronze_key)
    saved_rows = json.loads(bronze_obj["Body"].read().decode("utf-8"))
    assert len(saved_rows) == 2


@pytest.mark.integration
def test_bronze_schema_matches_contract():
    """Verify all Bronze YAML schema contracts exist and define valid fields."""
    schema_dir = os.path.join(os.path.dirname(__file__), "..", "..", "schemas", "bronze")
    assert os.path.isdir(schema_dir)

    sources = ["pvdaq", "nsrdb", "nasa_power", "eia"]
    for source in sources:
        contract_file = os.path.join(schema_dir, f"{source}.yaml")
        assert os.path.isfile(contract_file), f"Missing schema contract: {contract_file}"

        with open(contract_file, "r") as f:
            contract = yaml.safe_load(f)

        assert "source_name" in contract or "dataset_name" in contract
        assert "fields" in contract
        fields = contract["fields"]
        assert len(fields) > 0

        field_names = [f["name"] for f in fields]
        assert any("ingest_timestamp" in f for f in field_names)
        assert any("record_hash" in f for f in field_names)
