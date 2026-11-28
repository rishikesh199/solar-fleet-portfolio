"""Slowly Changing Dimension Type 2 (SCD2) operations using Delta Lake and In-Memory simulator.

This module provides reusable utilities for applying SCD Type 2 logic 
to dimensions in the Delta Lake format, tracking historical changes
by utilizing record hashes and effective date ranges.

Implements single-transaction atomic Delta MERGE (unioning incoming records with
merge_key = NULL for inserts) to eliminate race conditions and orphaned states.
Includes automated crash recovery for interrupted runs.
"""
import logging
import hashlib
from datetime import datetime
from typing import List, Dict, Any, Tuple, Optional

try:
    from pyspark.sql import SparkSession, DataFrame
    from pyspark.sql import functions as F
    from pyspark.sql.types import TimestampType, BooleanType, StringType
    from pyspark.sql.window import Window
    from delta.tables import DeltaTable
    HAS_PYSPARK = True
except ImportError:
    SparkSession = Any
    DataFrame = Any
    DeltaTable = Any
    HAS_PYSPARK = False

logger = logging.getLogger(__name__)


def hash_tracked_columns(record: Dict[str, Any], tracked_cols: List[str]) -> str:
    """Hash tracked columns for dictionary records, handling NULL values cleanly."""
    parts = [str(record.get(c, "") if record.get(c) is not None else "__NULL__") for c in tracked_cols]
    return hashlib.md5("||".join(parts).encode("utf-8"), usedforsecurity=False).hexdigest()


def apply_scd2_records(
    current_records: List[Dict[str, Any]],
    incoming_records: List[Dict[str, Any]],
    business_key_cols: List[str],
    tracked_cols: List[str],
    effective_time: Optional[str] = None
) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """
    In-memory SCD Type 2 processing for unit testing and local simulation.
    Includes crash recovery for interrupted runs and duplicate incoming key handling.
    
    Returns:
        (updated_records_list, metrics_dict)
    """
    if effective_time is None:
        effective_time = datetime.utcnow().isoformat()
    
    # 1. Deduplicate incoming records by business keys (keep latest incoming)
    deduped_incoming: Dict[tuple, Dict[str, Any]] = {}
    for inc in incoming_records:
        key = tuple(inc.get(k) for k in business_key_cols)
        deduped_incoming[key] = inc
        
    records_by_key: Dict[tuple, List[Dict[str, Any]]] = {}
    for r in current_records:
        key = tuple(r.get(k) for k in business_key_cols)
        records_by_key.setdefault(key, []).append(r)
        
    inserts = 0
    updates = 0
    unchanged = 0
    recovered = 0
    
    for key, inc in deduped_incoming.items():
        inc_hash = hash_tracked_columns(inc, tracked_cols)
        
        existing_list = records_by_key.get(key, [])
        active_rec = next((r for r in existing_list if r.get("is_current") is True), None)
        
        if active_rec is None:
            if existing_list:
                # CRASH RECOVERY: Entity exists in history, but has NO active version (interrupted run).
                # Find the most recently closed record
                sorted_history = sorted(
                    existing_list,
                    key=lambda x: str(x.get("effective_to", "")),
                    reverse=True
                )
                latest_closed = sorted_history[0]
                if latest_closed.get("record_hash") == inc_hash:
                    # Unchanged snapshot after interrupted run: heal by reactivating latest record
                    latest_closed["is_current"] = True
                    latest_closed["effective_to"] = "9999-12-31 23:59:59"
                    recovered += 1
                    unchanged += 1
                else:
                    # Changed attributes: insert new active record with effective_from
                    new_rec = dict(inc)
                    new_rec["record_hash"] = inc_hash
                    new_rec["effective_from"] = effective_time
                    new_rec["effective_to"] = "9999-12-31 23:59:59"
                    new_rec["is_current"] = True
                    records_by_key[key].append(new_rec)
                    recovered += 1
                    updates += 1
            else:
                # Brand new record
                new_rec = dict(inc)
                new_rec["record_hash"] = inc_hash
                new_rec["effective_from"] = effective_time
                new_rec["effective_to"] = "9999-12-31 23:59:59"
                new_rec["is_current"] = True
                records_by_key.setdefault(key, []).append(new_rec)
                inserts += 1
        elif active_rec.get("record_hash") != inc_hash:
            # Attribute changed: close existing active record
            active_rec["effective_to"] = effective_time
            active_rec["is_current"] = False
            
            # Insert new active version
            new_rec = dict(inc)
            new_rec["record_hash"] = inc_hash
            new_rec["effective_from"] = effective_time
            new_rec["effective_to"] = "9999-12-31 23:59:59"
            new_rec["is_current"] = True
            records_by_key[key].append(new_rec)
            updates += 1
        else:
            # Record exists and attributes did not change
            unchanged += 1
            
    # Flatten all versions
    all_results = []
    for versions in records_by_key.values():
        all_results.extend(versions)
        
    metrics = {
        "inserts": inserts,
        "updates": updates,
        "unchanged": unchanged,
        "recovered": recovered,
        "total_processed": len(deduped_incoming)
    }
    return all_results, metrics


def generate_record_hash(df: DataFrame, cols_to_hash: List[str], hash_col_name: str = "record_hash") -> DataFrame:
    """Generate an MD5 hash of the specified columns to detect changes."""
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark required for generate_record_hash on DataFrame")
    str_cols = [F.coalesce(F.col(c).cast("string"), F.lit("__NULL__")) for c in cols_to_hash]
    return df.withColumn(
        hash_col_name,
        F.md5(F.concat_ws("||", *str_cols))
    )


def apply_scd2(
    spark: Any,
    current_table_path: str,
    incoming_df: Any,
    business_key_cols: List[str],
    tracked_cols: List[str]
) -> Dict[str, Any]:
    """Apply atomic single-statement SCD Type 2 merge to a Delta table."""
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark and Delta required for apply_scd2 on Delta table")
    logger.info(f"Applying atomic SCD2 logic to table at {current_table_path}")

    # Deduplicate incoming by business keys
    window = Window.partitionBy(*business_key_cols).orderBy(
        F.col("event_timestamp").desc() if "event_timestamp" in incoming_df.columns else F.monotonically_increasing_id().desc()
    )
    incoming_df = incoming_df.withColumn("_rn", F.row_number().over(window)).filter(F.col("_rn") == 1).drop("_rn")

    incoming_df = generate_record_hash(incoming_df, tracked_cols, "incoming_hash")
    incoming_df = incoming_df \
        .withColumn("effective_from", F.current_timestamp()) \
        .withColumn("effective_to", F.to_timestamp(F.lit("9999-12-31 23:59:59"))) \
        .withColumn("is_current", F.lit(True))

    if not DeltaTable.isDeltaTable(spark, current_table_path):
        logger.info("Target table does not exist. Performing initial load.")
        initial_load_df = incoming_df.withColumnRenamed("incoming_hash", "record_hash")
        initial_load_df.write.format("delta").mode("overwrite").save(current_table_path)
        count = initial_load_df.count()
        return {
            "inserts": count,
            "updates": 0,
            "unchanged": 0,
            "total_processed": count
        }

    target_delta_table = DeltaTable.forPath(spark, current_table_path)
    target_df = target_delta_table.toDF()

    # Match incoming against current active rows
    existing_active = target_df.filter(F.col("is_current") == True)
    join_cond = [incoming_df[col] == existing_active[col] for col in business_key_cols]
    
    changes_df = incoming_df.alias("inc").join(
        existing_active.alias("tgt"),
        join_cond,
        "left_outer"
    )

    # 1. Updates to close: active rows whose hash changed
    updates_to_close = changes_df.filter(
        F.col("tgt.is_current").isNotNull() & 
        (F.col("inc.incoming_hash") != F.col("tgt.record_hash"))
    ).select("inc.*")

    # 2. New inserts (no active target record)
    new_inserts = changes_df.filter(F.col("tgt.is_current").isNull()).select("inc.*")

    # Staged dataset for single Delta MERGE:
    # Updates to close are staged with merge_key = business_key (to match active target row and close it)
    # All inserts (new keys + new versions of updated keys) are staged with merge_key = NULL (never matches, inserts)
    primary_key = business_key_cols[0]
    staged_updates = updates_to_close \
        .withColumn("merge_key", F.col(primary_key)) \
        .withColumnRenamed("incoming_hash", "record_hash")

    new_versions_of_updates = updates_to_close \
        .withColumn("merge_key", F.lit(None).cast("string")) \
        .withColumnRenamed("incoming_hash", "record_hash")

    staged_brand_new = new_inserts \
        .withColumn("merge_key", F.lit(None).cast("string")) \
        .withColumnRenamed("incoming_hash", "record_hash")

    staged_df = staged_updates \
        .unionByName(new_versions_of_updates) \
        .unionByName(staged_brand_new)

    merge_condition = f"target.{primary_key} = source.merge_key AND target.is_current = true"
    if len(business_key_cols) > 1:
        extra_cond = " AND ".join([f"target.{c} = source.{c}" for c in business_key_cols[1:]])
        merge_condition = f"{merge_condition} AND {extra_cond}"

    insert_cols = {c: f"source.{c}" for c in target_df.columns if c != "merge_key"}

    logger.info("Executing atomic single-transaction Delta SCD2 MERGE")
    (target_delta_table.alias("target")
        .merge(
            staged_df.alias("source"),
            merge_condition
        )
        .whenMatchedUpdate(
            condition="source.merge_key IS NOT NULL AND target.record_hash != source.record_hash",
            set={
                "effective_to": F.current_timestamp(),
                "is_current": F.lit(False)
            }
        )
        .whenNotMatchedInsert(
            condition="source.merge_key IS NULL",
            values=insert_cols
        )
        .execute()
    )

    inserted_count = new_inserts.count()
    updated_count = updates_to_close.count()
    total_incoming = incoming_df.count()
    unchanged_count = total_incoming - inserted_count - updated_count

    return {
        "inserts": inserted_count,
        "updates": updated_count,
        "unchanged": unchanged_count,
        "total_processed": total_incoming
    }
