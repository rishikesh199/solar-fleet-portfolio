"""Inspect and compare Lambda CodeSha256 hashes across:
1. Live AWS Lambda Configuration
2. Local lambda_bundle.zip archive
3. Terraform state (terraform.tfstate)
"""
import base64
import hashlib
import json
import boto3

def main():
    lam = boto3.client("lambda", region_name="us-east-1")
    functions = {
        "eia": "solar-fleet-eia-ingestion-dev",
        "nasa-power": "solar-fleet-nasa-power-ingestion-dev",
        "nsrdb": "solar-fleet-nsrdb-ingestion-dev",
        "pvdaq": "solar-fleet-pvdaq-ingestion-dev",
    }

    # 1. Local zip hash
    zip_path = "infra/terraform/modules/lambda/lambda_bundle.zip"
    with open(zip_path, "rb") as f:
        local_hash = base64.b64encode(hashlib.sha256(f.read()).digest()).decode("utf-8")

    # 2. Terraform state hashes
    state_hashes = {}
    with open("infra/terraform/terraform.tfstate", "r") as f:
        st = json.load(f)
    for res in st.get("resources", []):
        if res.get("type") == "aws_lambda_function":
            for inst in res.get("instances", []):
                fn = inst.get("attributes", {}).get("function_name")
                h = inst.get("attributes", {}).get("source_code_hash")
                sz = inst.get("attributes", {}).get("source_code_size")
                lm = inst.get("attributes", {}).get("last_modified")
                state_hashes[fn] = {"hash": h, "size": sz, "last_modified": lm}

    # 3. Live AWS Lambda hashes
    print("=" * 100)
    print("LAMBDA CODE SHA256 TRIPLE-ALIGNMENT AUDIT")
    print(f"Local Archive: {zip_path}")
    print(f"Local Archive Hash: {local_hash}")
    print("=" * 100)
    print(f"{'Function Key':<12} | {'Live Function Name':<38} | {'Live AWS CodeSha256':<46} | {'State source_code_hash':<46} | {'Match Live vs Local'}")
    print("-" * 155)

    for key, name in functions.items():
        fn_desc = lam.get_function(FunctionName=name)
        cfg = fn_desc["Configuration"]
        live_hash = cfg["CodeSha256"]
        live_size = cfg["CodeSize"]
        live_lm = cfg["LastModified"]

        st_info = state_hashes.get(name, {})
        st_hash = st_info.get("hash", "MISSING")

        match_local = (live_hash == local_hash)
        match_state = (live_hash == st_hash)

        print(f"{key:<12} | {name:<38} | {live_hash:<46} | {st_hash:<46} | {str(match_local):<8}")
        print(f"  Live details: size={live_size:,} bytes | last_modified={live_lm}")
        print(f"  State details: size={st_info.get('size')} bytes | last_modified={st_info.get('last_modified')}")
        print(f"  Live matches State: {match_state}")
        print()

if __name__ == "__main__":
    main()
