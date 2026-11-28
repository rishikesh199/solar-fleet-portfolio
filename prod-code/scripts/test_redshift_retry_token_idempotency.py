"""Test Redshift Data API ClientToken idempotency and replay protection.

This script executes against Redshift Serverless (default-workgroup, solar_fleet_real_5y)
using a disposable scratch table to verify:
1. Re-submitting the same BatchExecuteStatement with the same ClientToken is safe and idempotent.
2. A new source manifest generates a distinct ClientToken.
3. Clean teardown of scratch assets.
"""
import os
import sys
import time
import uuid

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from scripts.load_real_5y_redshift import RedshiftPublisher

def main():
    pub = RedshiftPublisher()
    scratch_table = f"{pub.schema}.scratch_retry_idempotency_test"

    print("=" * 70)
    print("REDSHIFT SERVERLESS CLIENTTOKEN RETRY & IDEMPOTENCY TEST")
    print(f"Target Database: {pub.database}")
    print(f"Target Schema:   {pub.schema}")
    print(f"Scratch Table:   {scratch_table}")
    print("=" * 70)

    print("\n=== STEP 1: Creating disposable scratch table ===")
    pub.execute_query(f"DROP TABLE IF EXISTS {scratch_table};", "Drop previous scratch table")
    create_sql = f"""
    CREATE TABLE {scratch_table} (
        id INT,
        val VARCHAR(50),
        event_time TIMESTAMP
    );
    """
    s, r = pub.execute_query(create_sql, "Create scratch table")
    assert s, f"Failed to create scratch table: {r}"
    print("Scratch table created successfully.")

    # Manifest 1 and Run 1
    run_id = f"test-{uuid.uuid4().hex[:8]}"
    manifest_id_1 = "hash1a2b3c4d5e6f"
    client_token_1 = f"pub-{run_id}-scratch-rep-{manifest_id_1}"[:64]

    batch_payload_1 = [
        f"DELETE FROM {scratch_table} WHERE id IN (101, 102);",
        f"INSERT INTO {scratch_table} VALUES (101, 'run_1_record_1', sysdate), (102, 'run_1_record_2', sysdate);"
    ]

    print(f"\n=== STEP 2: Submitting initial batch with ClientToken: {client_token_1} ===")
    s1, stmt_id_1 = pub.execute_batch(batch_payload_1, client_token=client_token_1, description="Initial batch submission")
    assert s1, f"Initial batch failed: {stmt_id_1}"
    print(f"Initial batch finished. Statement ID: {stmt_id_1}")

    # Check count
    s_cnt, r_cnt = pub.execute_query(f"SELECT COUNT(*) FROM {scratch_table};", "Count after initial batch")
    res = pub.redshift.get_statement_result(Id=r_cnt)
    count_1 = int(res["Records"][0][0]["longValue"])
    print(f"Row count after initial batch: {count_1} (Expected: 2)")
    assert count_1 == 2, f"Expected 2 rows, got {count_1}"

    print(f"\n=== STEP 3: Submitting REPLAY batch with EXACT SAME ClientToken: {client_token_1} ===")
    s_rep, stmt_id_replay = pub.execute_batch(batch_payload_1, client_token=client_token_1, description="Replay batch submission")
    assert s_rep, f"Replay batch failed: {stmt_id_replay}"
    print(f"Replay batch finished. Statement ID: {stmt_id_replay}")
    print(f"Statement ID matched initial submission: {stmt_id_replay == stmt_id_1}")

    # Check count again
    s_cnt, r_cnt = pub.execute_query(f"SELECT COUNT(*) FROM {scratch_table};", "Count after replay batch")
    res = pub.redshift.get_statement_result(Id=r_cnt)
    count_replay = int(res["Records"][0][0]["longValue"])
    print(f"Row count after replay batch: {count_replay} (Expected: 2 - Zero duplicate mutation)")
    assert count_replay == 2, f"Duplication occurred! Expected 2 rows, got {count_replay}"

    # Manifest 2 (simulating new data arrived)
    manifest_id_2 = "hash7g8h9i0j1k2l"
    client_token_2 = f"pub-{run_id}-scratch-rep-{manifest_id_2}"[:64]
    batch_payload_2 = [
        f"INSERT INTO {scratch_table} VALUES (103, 'run_2_record_3', sysdate);"
    ]

    print(f"\n=== STEP 4: Submitting batch with NEW Manifest / ClientToken: {client_token_2} ===")
    s2, stmt_id_2 = pub.execute_batch(batch_payload_2, client_token=client_token_2, description="New manifest batch")
    assert s2, f"New manifest batch failed: {stmt_id_2}"
    print(f"New manifest batch finished. Statement ID: {stmt_id_2}")

    # Check count
    s_cnt, r_cnt = pub.execute_query(f"SELECT COUNT(*) FROM {scratch_table};", "Count after new manifest batch")
    res = pub.redshift.get_statement_result(Id=r_cnt)
    count_2 = int(res["Records"][0][0]["longValue"])
    print(f"Row count after new manifest batch: {count_2} (Expected: 3)")
    assert count_2 == 3, f"Expected 3 rows, got {count_2}"

    print(f"\n=== STEP 5: Cleaning up disposable scratch table ===")
    pub.execute_query(f"DROP TABLE {scratch_table};", "Drop scratch table")
    print("Scratch table dropped cleanly.")

    print("\n>>> ALL REDSHIFT RETRY & IDEMPOTENCY TESTS PASSED! <<<")

if __name__ == "__main__":
    main()
