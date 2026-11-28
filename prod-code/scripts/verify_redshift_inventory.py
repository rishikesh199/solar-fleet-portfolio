"""Independent verification of Redshift solar_analytics tables, views, and row counts."""
import time
import boto3

WORKGROUP = "default-workgroup"
DATABASE = "dev"
REGION = "us-east-1"
SECRET = "arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj"

client = boto3.client("redshift-data", region_name=REGION)


def run_query(sql: str):
    resp = client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=DATABASE,
        SecretArn=SECRET,
        Sql=sql
    )
    stmt_id = resp["Id"]
    while True:
        d = client.describe_statement(Id=stmt_id)
        if d["Status"] in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(0.5)
    if d["Status"] != "FINISHED":
        raise RuntimeError(f"Query failed: {d.get('Error')}")
    if not d.get("HasResultSet"):
        return []
    res = client.get_statement_result(Id=stmt_id)
    return res.get("Records", [])


def main():
    print("=== 1. Listing All Tables and Views in solar_analytics ===")
    sql_objects = """
    SELECT table_type, table_name
    FROM information_schema.tables
    WHERE table_schema = 'solar_analytics'
    ORDER BY table_type, table_name;
    """
    records = run_query(sql_objects)
    tables = []
    views = []
    for r in records:
        ttype = r[0]["stringValue"]
        tname = r[1]["stringValue"]
        if ttype == "BASE TABLE":
            tables.append(tname)
        else:
            views.append(tname)

    print(f"Total Base Tables ({len(tables)}): {tables}")
    print(f"Total Views ({len(views)}): {views}")

    print("\n=== 2. Row Counts for Fact Tables ===")
    fact_tables = [
        "fact_plant_daily",
        "fact_generation_interval",
        "fact_weather_hourly",
        "fact_energy_loss",
        "fact_equipment_performance"
    ]
    for ft in fact_tables:
        if ft in tables:
            rows = run_query(f"SELECT COUNT(*) FROM solar_analytics.{ft};")
            count = rows[0][0]["longValue"]
            print(f"  solar_analytics.{ft:30} : {count:,} rows")
        else:
            print(f"  solar_analytics.{ft:30} : [TABLE MISSING]")

    print("\n=== 3. Row Counts for Dimension Tables ===")
    dim_tables = [
        "dim_date",
        "dim_site",
        "dim_equipment",
        "dim_geography",
        "dim_source",
        "dim_system",
        "dim_weather_location"
    ]
    for dt in dim_tables:
        if dt in tables:
            rows = run_query(f"SELECT COUNT(*) FROM solar_analytics.{dt};")
            count = rows[0][0]["longValue"]
            print(f"  solar_analytics.{dt:30} : {count:,} rows")
        else:
            print(f"  solar_analytics.{dt:30} : [TABLE MISSING]")

    print("\n=== 4. Analytical View Execution Check ===")
    for v in views:
        rows = run_query(f"SELECT COUNT(*) FROM solar_analytics.{v};")
        count = rows[0][0]["longValue"]
        print(f"  solar_analytics.{v:32} : {count:,} rows returned")


if __name__ == "__main__":
    main()
