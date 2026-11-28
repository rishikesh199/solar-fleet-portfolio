"""Trigger and monitor AWS CodeBuild project solar-fleet-glue4-validation-prod.

Captures build ID, phase timeline, test pass/fail results, and log stream.
"""
import time
import json
import boto3

REGION = "us-east-1"
PROJECT_NAME = "solar-fleet-glue4-validation-prod"

cb = boto3.client("codebuild", region_name=REGION)

print(f"Triggering CodeBuild project: {PROJECT_NAME} ...")
start_resp = cb.start_build(projectName=PROJECT_NAME)
build_id = start_resp["build"]["id"]
print(f"Build started! Build ID: {build_id}")

start_time = time.time()
while True:
    build_info = cb.batch_get_builds(ids=[build_id])["builds"][0]
    status = build_info.get("buildStatus", "IN_PROGRESS")
    current_phase = build_info.get("currentPhase", "UNKNOWN")
    elapsed = time.time() - start_time
    print(f"  [{elapsed:0.0f}s] Status: {status} | Current Phase: {current_phase}")

    if status not in ["IN_PROGRESS"]:
        break
    time.sleep(10)

print("\n" + "=" * 80)
print(f"CODEBUILD EXECUTION FINISHED: {status}")
print("=" * 80)

result_summary = {
    "project_name": PROJECT_NAME,
    "build_id": build_id,
    "status": status,
    "start_time": str(build_info.get("startTime")),
    "end_time": str(build_info.get("endTime")),
    "duration_seconds": elapsed,
    "phases": [
        {
            "phase": p["phaseType"],
            "status": p.get("phaseStatus"),
            "duration": p.get("durationInSeconds")
        }
        for p in build_info.get("phases", [])
    ],
    "logs": build_info.get("logs", {})
}

with open("scripts/prod_codebuild_results.json", "w", encoding="utf-8") as f:
    json.dump(result_summary, f, indent=2)

if status != "SUCCEEDED":
    raise RuntimeError(f"CodeBuild {build_id} failed with status: {status}")
print(f"SUCCESS: CodeBuild validation {build_id} passed!")
