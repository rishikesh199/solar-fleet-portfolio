import boto3
import time

client = boto3.client("redshift-data", region_name="us-east-1")
views = [
    "v_fleet_daily_summary",
    "v_plant_performance_ranking",
    "v_energy_loss_analysis",
    "v_equipment_health",
    "v_weather_generation_correlation"
]

print("=== Validating Redshift Analytical Serving Views ===")
for v in views:
    resp = client.execute_statement(
        WorkgroupName="default-workgroup",
        Database="dev",
        SecretArn="arn:aws:secretsmanager:us-east-1:458563125213:secret:solar-fleet/redshift-credentials-dev-7DlsKj",
        Sql=f"SELECT * FROM solar_analytics.{v} LIMIT 3;"
    )
    stmt_id = resp["Id"]
    while True:
        d = client.describe_statement(Id=stmt_id)
        if d["Status"] in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(1)
        
    if d["Status"] == "FINISHED":
        res = client.get_statement_result(Id=stmt_id)
        cols = [c["label"] for c in res["ColumnMetadata"]]
        print(f"\n[PASSED] View: {v} ({len(res['Records'])} rows returned)")
        print(f"  Columns: {cols[:6]} ...")
        for r in res["Records"][:2]:
            vals = [list(c.values())[0] for c in r[:6]]
            print(f"  Data: {vals}")
    else:
        print(f"\n[FAILED] View: {v} - Error: {d.get('Error')}")
