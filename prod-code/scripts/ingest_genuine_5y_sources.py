import json
import logging
import time
import os
import sys
import boto3
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from glue.utils.secrets import get_secret
from glue.utils.locations import FLEET_SITE_REGISTRY
from ingestion.nasa_power.nasa_power_client import NASAPowerClient
from ingestion.eia.eia_client import EIAClient
from ingestion.nrel_nsrdb.nsrdb_client import NSRDBClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("genuine_5y_ingestion")

BUCKET = "solar-fleet-data-dev-dce2bda6"
s3_client = boto3.client("s3")

def ingest_nasa_power():
    logger.info("==================================================")
    logger.info("INGESTING NASA POWER (2019-2023) FOR 4 LOCATIONS")
    logger.info("==================================================")
    client = NASAPowerClient()
    
    # 4 locations
    sites = {
        "2105": {"lat": 20.8841, "lon": -156.3405, "name": "Maui"},
        "10":   {"lat": 39.7420, "lon": -105.1786, "name": "Golden"},
        "1202": {"lat": 39.8561, "lon": -104.6737, "name": "Denver"},
        "1275": {"lat": 33.4484, "lon": -112.0740, "name": "Phoenix"}
    }
    
    # Ingest annual batches 2019 through 2023
    for site_id, info in sites.items():
        for year in range(2019, 2024):
            start_date = f"{year}0101"
            end_date = f"{year}1231"
            s3_key = f"raw/nasa_power/year={year}/site_id={site_id}/nasa_power_{site_id}_{start_date}_{end_date}.json"
            
            # Check if already exists
            try:
                s3_client.head_object(Bucket=BUCKET, Key=s3_key)
                logger.info(f"NASA POWER {site_id} {year} already exists in S3. Skipping.")
                continue
            except Exception:
                pass
                
            logger.info(f"Fetching NASA POWER for site_id={site_id} ({info['name']}) year={year}...")
            try:
                data = client.fetch_hourly(
                    latitude=info["lat"],
                    longitude=info["lon"],
                    start_date=start_date,
                    end_date=end_date
                )
                payload = json.dumps(data).encode("utf-8")
                s3_client.put_object(
                    Bucket=BUCKET,
                    Key=s3_key,
                    Body=payload,
                    ContentType="application/json"
                )
                logger.info(f"  -> Uploaded {len(payload):,} bytes to s3://{BUCKET}/{s3_key}")
            except Exception as e:
                logger.error(f"  -> Failed NASA POWER {site_id} {year}: {e}")
            time.sleep(1)

def ingest_eia():
    logger.info("==================================================")
    logger.info("INGESTING US EIA API v2 (2019-2023) MONTHLY DATA")
    logger.info("==================================================")
    eia_sec = get_secret("solar-fleet/eia-api-key-dev")
    api_key = eia_sec.get("api_key", eia_sec) if isinstance(eia_sec, dict) else str(eia_sec)
    
    client = EIAClient(api_key=api_key)
    
    for year in range(2019, 2024):
        start_period = f"{year}-01"
        end_period = f"{year}-12"
        s3_key_op = f"raw/eia/year={year}/eia_solar_generation_{year}.json"
        
        # Ingest Form EIA-923 operational generation
        try:
            s3_client.head_object(Bucket=BUCKET, Key=s3_key_op)
            logger.info(f"EIA solar generation {year} already exists. Skipping.")
        except Exception:
            logger.info(f"Fetching EIA solar operational data for {year}...")
            try:
                records = client.fetch_solar_generation(start_period=start_period, end_period=end_period)
                payload = json.dumps({"year": year, "records": records, "count": len(records)}).encode("utf-8")
                s3_client.put_object(
                    Bucket=BUCKET,
                    Key=s3_key_op,
                    Body=payload,
                    ContentType="application/json"
                )
                logger.info(f"  -> Uploaded {len(records)} records ({len(payload):,} bytes) to s3://{BUCKET}/{s3_key_op}")
            except Exception as e:
                logger.error(f"  -> Failed EIA operational generation {year}: {e}")
                
        time.sleep(1)

def ingest_nsrdb():
    logger.info("==================================================")
    logger.info("INGESTING NREL NSRDB FOR 4 LOCATIONS")
    logger.info("==================================================")
    nrel_sec = get_secret("solar-fleet/nrel-api-key-dev")
    api_key = nrel_sec.get("api_key", nrel_sec) if isinstance(nrel_sec, dict) else str(nrel_sec)
    
    client = NSRDBClient(api_key=api_key)
    
    sites = {
        "2105": {"lat": 20.8841, "lon": -156.3405, "name": "Maui"},
        "10":   {"lat": 39.7420, "lon": -105.1786, "name": "Golden"},
        "1202": {"lat": 39.8561, "lon": -104.6737, "name": "Denver"},
        "1275": {"lat": 33.4484, "lon": -112.0740, "name": "Phoenix"}
    }
    
    # Ingest for available years
    for site_id, info in sites.items():
        for year in [2020, 2021, 2022, 2023]:
            s3_key = f"raw/nsrdb/year={year}/site_id={site_id}/nsrdb_{site_id}_{year}.csv"
            try:
                s3_client.head_object(Bucket=BUCKET, Key=s3_key)
                logger.info(f"NSRDB {site_id} {year} already exists in S3. Skipping.")
                continue
            except Exception:
                pass
                
            logger.info(f"Fetching NSRDB for site_id={site_id} ({info['name']}) year={year}...")
            try:
                csv_text = client.fetch_raw_csv(
                    latitude=info["lat"],
                    longitude=info["lon"],
                    year=year
                )
                payload = csv_text.encode("utf-8")
                s3_client.put_object(
                    Bucket=BUCKET,
                    Key=s3_key,
                    Body=payload,
                    ContentType="text/csv"
                )
                logger.info(f"  -> Uploaded {len(payload):,} bytes to s3://{BUCKET}/{s3_key}")
            except Exception as e:
                logger.warning(f"  -> NSRDB {site_id} {year} could not be downloaded via downloadUrl: {e}")
            time.sleep(2)

def main():
    logger.info("STARTING GENUINE SOURCE EXTRACTION SUITE (NASA POWER, EIA, NSRDB)...")
    ingest_nasa_power()
    ingest_eia()
    ingest_nsrdb()
    logger.info("RAW INGESTION SUITE COMPLETE!")

if __name__ == "__main__":
    main()
