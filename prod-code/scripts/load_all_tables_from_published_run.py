"""Load all 12 Redshift dimensional and fact tables from the latest published Parquet run."""
import boto3
import time

WORKGROUP = "default-workgroup"
DATABASE = "dev"
REGION = "us-east-1"
SECRET_ARN = "arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj"
BUCKET = "solar-fleet-data-dev-dce2bda6"
RUN_ID = "979928b4-0e51-4dad-ab29-c774ac38527e"

client = boto3.client("redshift-data", region_name=REGION)


def execute_sql(sql: str, desc: str = ""):
    resp = client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=DATABASE,
        SecretArn=SECRET_ARN,
        Sql=sql
    )
    stmt_id = resp["Id"]
    while True:
        st = client.describe_statement(Id=stmt_id)
        status = st["Status"]
        if status in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(1)
        
    if status != "FINISHED":
        err = st.get("Error", "Unknown error")
        print(f"FAILED: {desc}\nError: {err}\nSQL:\n{sql}")
        raise RuntimeError(f"Statement failed: {err}")
    dur = st.get("Duration", 0) / 1e9
    print(f"SUCCESS: {desc} ({dur:.2f}s)")


def get_count(table: str) -> int:
    resp = client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=DATABASE,
        SecretArn=SECRET_ARN,
        Sql=f"SELECT COUNT(*) FROM solar_analytics.{table};"
    )
    stmt_id = resp["Id"]
    while True:
        desc = client.describe_statement(Id=stmt_id)
        if desc["Status"] in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(1)
    if desc["Status"] == "FINISHED":
        res = client.get_statement_result(Id=stmt_id)
        return res["Records"][0][0].get("longValue", 0)
    return -1


def main():
    tables = [
        "dim_date",
        "dim_site",
        "dim_equipment",
        "dim_source",
        "dim_geography",
        "dim_system",
        "dim_weather_location",
        "fact_plant_daily",
        "fact_energy_loss",
        "fact_equipment_performance",
        "fact_weather_hourly",
        "fact_generation_interval"
    ]
    
    print(f"=== Loading 12 Redshift Tables from Run {RUN_ID} ===")
    for t in tables:
        path = f"s3://{BUCKET}/gold/published/{t}/run_{RUN_ID}/data/"
        sql = f"""
        TRUNCATE solar_analytics.{t};
        COPY solar_analytics.{t}
        FROM '{path}'
        IAM_ROLE default
        FORMAT AS PARQUET;
        """
        execute_sql(sql, f"COPY {t}")

    print("\n=== Post-Load Table Record Counts ===")
    total = 0
    for t in tables:
        cnt = get_count(t)
        total += cnt
        print(f"  solar_analytics.{t:<30} : {cnt:>8,} rows")
    print(f"  Total records across serving layer: {total:>8,} rows")


if __name__ == "__main__":
    main()
