"""Trigger and monitor AWS CodeBuild project for Glue 4.0 Docker test execution.

Streams CloudWatch logs live until completion.
"""
import time
import sys
import boto3

PROJECT_NAME = "solar-fleet-glue4-validation-dev"
REGION = "us-east-1"


def run():
    cb = boto3.client("codebuild", region_name=REGION)
    logs_client = boto3.client("logs", region_name=REGION)

    print(f"Triggering CodeBuild project: {PROJECT_NAME} in {REGION}...")
    start_resp = cb.start_build(projectName=PROJECT_NAME)
    build_id = start_resp["build"]["id"]
    print(f"Build started successfully. Build ID: {build_id}")

    log_group_name = None
    log_stream_name = None
    next_forward_token = None

    while True:
        time.sleep(10)
        build_info = cb.batch_get_builds(ids=[build_id])["builds"][0]
        status = build_info.get("buildStatus", "IN_PROGRESS")
        current_phase = build_info.get("currentPhase", "UNKNOWN")

        # Check logs configuration
        logs_info = build_info.get("logs", {})
        if not log_stream_name and logs_info.get("streamName"):
            log_group_name = logs_info.get("groupName")
            log_stream_name = logs_info.get("streamName")
            print(f"CloudWatch Log Stream connected: {log_group_name} / {log_stream_name}\n--- LOG STREAM START ---")

        # Stream new log events if available
        if log_group_name and log_stream_name:
            try:
                kwargs = {
                    "logGroupName": log_group_name,
                    "logStreamName": log_stream_name,
                    "startFromHead": True
                }
                if next_forward_token:
                    kwargs["nextToken"] = next_forward_token

                events_resp = logs_client.get_log_events(**kwargs)
                events = events_resp.get("events", [])
                for ev in events:
                    print(ev["message"].rstrip())
                next_forward_token = events_resp.get("nextForwardToken")
            except Exception as e:
                # Log stream might be warming up
                pass

        if status != "IN_PROGRESS":
            print(f"\n--- LOG STREAM END ---\nBuild ID: {build_id} finished with status: {status}")
            if status != "SUCCEEDED":
                print(f"Phase Context: {build_info.get('phases')}")
                sys.exit(1)
            else:
                print("All Docker Glue 4.0 tests and verifications PASSED in AWS Cloud!")
                sys.exit(0)


if __name__ == "__main__":
    run()
