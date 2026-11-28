"""Enrich dim_date with 2018-2019 calendar dates and dim_site with System 2105 (Maui)."""
import datetime
import time
import boto3

WORKGROUP_NAME = "default-workgroup"
DATABASE_NAME = "dev"
REGION = "us-east-1"
SECRET_ARN = "arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj"

client = boto3.client("redshift-data", region_name=REGION)


def exec_sql(sql: str, desc: str = ""):
    print(f"Executing: {desc or sql[:70]}...")
    resp = client.execute_statement(
        WorkgroupName=WORKGROUP_NAME,
        Database=DATABASE_NAME,
        SecretArn=SECRET_ARN,
        Sql=sql
    )
    stmt_id = resp["Id"]
    while True:
        status_resp = client.describe_statement(Id=stmt_id)
        status = status_resp["Status"]
        if status in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(1)
    if status != "FINISHED":
        err = status_resp.get("Error")
        print(f"FAILED: {desc}\nError: {err}\nSQL:\n{sql}")
        raise RuntimeError(f"Failed: {err}")
    dur = status_resp.get("Duration", 0) / 1e9
    print(f"SUCCESS: {desc or sql[:60]} ({dur:.2f}s)")


def main():
    print("=== Enriching dim_date and dim_site ===")
    
    # 1. Generate dates for 2018 and 2019
    start = datetime.date(2018, 1, 1)
    end = datetime.date(2019, 12, 31)
    cur = start
    val_strs = []
    while cur <= end:
        dk = int(cur.strftime('%Y%m%d'))
        cal = cur.isoformat()
        dname = cur.strftime('%A')
        dom = cur.day
        dow = cur.isoweekday()
        leap = (cur.year % 4 == 0)
        wknd = (dow in [6, 7])
        m = cur.month
        mname = cur.strftime('%B')
        q = (m - 1) // 3 + 1
        y = cur.year
        val_strs.append(f"('{cal}', {dk}, '{dname}', {dom}, {dow}, {leap}, {wknd}, {m}, '{mname}', {q}, {y})")
        cur += datetime.timedelta(days=1)

    chunk_size = 400
    for i in range(0, len(val_strs), chunk_size):
        chunk = val_strs[i:i+chunk_size]
        sql = "INSERT INTO solar_analytics.dim_date VALUES " + ", ".join(chunk) + ";"
        exec_sql(sql, f"Insert dates chunk {i//chunk_size + 1}")

    # 2. Insert site record for Maui Ocean Center (site_key = -1 and site_key = 2105)
    site_sql = """
    DELETE FROM solar_analytics.dim_site WHERE site_key IN (-1, 2105);
    INSERT INTO solar_analytics.dim_site (
        azimuth_deg, city, install_date, latitude, longitude, module_type, nameplate_capacity_kw,
        site_id, site_name, state, tilt_deg, tracking_type, site_key, capacity_kw, record_hash,
        effective_from, effective_to, is_current
    ) VALUES (
        180.0, 'Maui', '2016-02-01', 20.8841, -156.3405, 'mono-Si', 110.0,
        '2105', 'Maui Ocean Center', 'HI', 20.0, 'Fixed', -1, 110.0, 'maui_2105_hash',
        '2016-02-01 00:00:00', '9999-12-31 00:00:00', TRUE
    );
    """
    exec_sql(site_sql, "Insert Maui Ocean Center into dim_site")

    print("\nDimensions enriched successfully!")


if __name__ == "__main__":
    main()
