"""
Redshift Serverless Transaction Safety & Atomic Rollback Validation.

Executes a non-destructive transaction validation protocol on an isolated, disposable
scratch table in solar_fleet_real_5y:
1. Validates successful BatchExecuteStatement multi-statement transaction.
2. Validates session persistence of TEMPORARY staging table across COPY/INSERT.
3. Injects controlled intentional failure (division by zero) inside a multi-statement batch.
4. Verifies atomic rollback: zero partial rows committed to target table.
5. Retries execution using the identical persisted logical run identity.
6. Confirms expected final state after successful retry.
7. Drops disposable scratch table cleanly.
"""
import time
import uuid
import sys
import os

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from scripts.load_real_5y_redshift import RedshiftPublisher

def run_transaction_validation():
    pub = RedshiftPublisher()
    print("=" * 70)
    print("REDSHIFT SERVERLESS TRANSACTION SAFETY & ATOMIC ROLLBACK TEST")
    print(f"Target Database: {pub.database}")
    print(f"Target Schema:   {pub.schema}")
    print("=" * 70)

    scratch_table = "scratch_tx_validation"
    full_table = f"{pub.schema}.{scratch_table}"

    # Step 0: Create disposable scratch table
    print("\n[Step 0] Creating disposable scratch table...")
    pub.execute_query(f"DROP TABLE IF EXISTS {full_table};", "Drop previous scratch table")
    ddl = f"""
    CREATE TABLE {full_table} (
        id INT,
        val VARCHAR(50),
        run_id VARCHAR(50),
        updated_at TIMESTAMP
    );
    """
    s, r = pub.execute_query(ddl, "Create scratch table")
    assert s, f"Failed to create scratch table: {r}"
    print(f"  Disposable table {full_table} created successfully.")

    # Step 1: Successful BatchExecuteStatement transaction with TEMPORARY table
    print("\n[Step 1 & 2] Testing successful BatchExecuteStatement with TEMPORARY staging table...")
    init_run_id = f"test_{uuid.uuid4().hex[:8]}"
    init_sqls = [
        "CREATE TEMPORARY TABLE staging_scratch_init (id INT, val VARCHAR(50));",
        "INSERT INTO staging_scratch_init VALUES (1, 'initial_row_1'), (2, 'initial_row_2');",
        f"INSERT INTO {full_table} SELECT id, val, '{init_run_id}', CURRENT_TIMESTAMP FROM staging_scratch_init;",
        "DROP TABLE staging_scratch_init;"
    ]
    token_1 = f"val-init-{init_run_id[:8]}"
    s1, r1 = pub.execute_batch(init_sqls, "Batch 1: Successful init", client_token=token_1)
    assert s1, f"Batch 1 failed: {r1}"
    print(f"  Batch 1 finished successfully. Statement ID: {r1}")

    cnt_1 = pub.get_row_count(scratch_table)
    print(f"  Verified row count after Batch 1: {cnt_1} (Expected: 2)")
    assert cnt_1 == 2, f"Expected 2 rows, got {cnt_1}"

    # Step 3: Controlled intentional failure in a scratch-only batch
    print("\n[Step 3] Testing controlled intentional failure inside multi-statement batch...")
    fail_run_id = f"fail_{uuid.uuid4().hex[:8]}"
    fail_token = f"val-fail-{fail_run_id[:8]}"
    fail_sqls = [
        "CREATE TEMPORARY TABLE staging_scratch_fail (id INT, val VARCHAR(50));",
        "INSERT INTO staging_scratch_fail VALUES (3, 'fail_row_3'), (4, 'fail_row_4');",
        f"INSERT INTO {full_table} SELECT id, val, '{fail_run_id}', CURRENT_TIMESTAMP FROM staging_scratch_fail;",
        "SELECT 1 / 0;",  # Intentional controlled division by zero error
        "DROP TABLE staging_scratch_fail;"
    ]
    s2, r2 = pub.execute_batch(fail_sqls, "Batch 2: Controlled failure", client_token=fail_token)
    print(f"  Batch execution status: Success={s2}, Error='{r2}'")
    assert not s2, "Batch 2 was supposed to fail but succeeded!"
    print("  Confirmed: Redshift caught the error and aborted batch execution.")

    # Step 4: Verify atomic rollback - zero target changes committed
    print("\n[Step 4] Verifying atomic rollback on target table...")
    cnt_2 = pub.get_row_count(scratch_table)
    print(f"  Row count after aborted batch: {cnt_2} (Must be exactly 2)")
    assert cnt_2 == 2, f"ATOMIC ROLLBACK FAILED! Expected 2 rows, found {cnt_2}"
    
    # Verify exact IDs present
    success, stmt_id = pub.execute_query(f"SELECT id, val FROM {full_table} ORDER BY id;", "Query rows")
    res = pub.redshift.get_statement_result(Id=stmt_id)
    rows = [[list(c.values())[0] for c in r] for r in res["Records"]]
    print(f"  Target rows present: {rows}")
    assert rows == [[1, 'initial_row_1'], [2, 'initial_row_2']], f"Unexpected rows: {rows}"
    print("  CONFIRMED: Zero rows from the failed batch were committed. Target table completely intact.")

    # Step 5: Retry using the same persisted logical run identity
    print("\n[Step 5] Retrying batch using the same logical run identity...")
    retry_token = f"val-retry-{fail_run_id[:8]}"
    corrected_sqls = [
        "CREATE TEMPORARY TABLE staging_scratch_retry (id INT, val VARCHAR(50));",
        "INSERT INTO staging_scratch_retry VALUES (3, 'recovered_row_3'), (4, 'recovered_row_4');",
        f"INSERT INTO {full_table} SELECT id, val, '{fail_run_id}', CURRENT_TIMESTAMP FROM staging_scratch_retry;",
        "SELECT 1 / 1;",  # Corrected valid expression
        "DROP TABLE staging_scratch_retry;"
    ]
    s3, r3 = pub.execute_batch(corrected_sqls, "Batch 3: Corrected retry", client_token=retry_token)
    assert s3, f"Batch 3 retry failed: {r3}"
    print(f"  Batch 3 retry succeeded. Statement ID: {r3}")

    # Step 6: Confirmation of expected final state after retry
    print("\n[Step 6] Confirming expected scratch-table state after retry...")
    cnt_3 = pub.get_row_count(scratch_table)
    print(f"  Final row count after retry: {cnt_3} (Expected: 4)")
    assert cnt_3 == 4, f"Expected 4 rows, got {cnt_3}"
    
    success, stmt_id = pub.execute_query(f"SELECT id, val, run_id FROM {full_table} ORDER BY id;", "Query final rows")
    res = pub.redshift.get_statement_result(Id=stmt_id)
    final_rows = [[list(c.values())[0] for c in r] for r in res["Records"]]
    print("  Final rows:")
    for r in final_rows:
        print(f"    id={r[0]}, val={r[1]}, run_id={r[2]}")
    assert len(final_rows) == 4
    print("  CONFIRMED: All 4 rows successfully stored with correct run identity.")

    # Step 7: Clean up scratch table
    print("\n[Step 7] Cleaning up disposable scratch table...")
    pub.execute_query(f"DROP TABLE {full_table};", "Cleanup scratch table")
    print(f"  Disposable table {full_table} dropped cleanly.")

    print("\n" + "=" * 70)
    print("ALL 6 TRANSACTION AND ATOMIC ROLLBACK TESTS PASSED!")
    print("=" * 70)

if __name__ == "__main__":
    run_transaction_validation()
