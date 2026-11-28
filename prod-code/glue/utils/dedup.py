"""Deduplication and record hashing utilities.

Provides functions for identifying and removing duplicate records
based on business keys and ingestion timestamps. Supports both PySpark
DataFrames and in-memory Python dictionaries for lightweight unit testing.
"""
import logging
import hashlib
from typing import List, Dict, Any

try:
    from pyspark.sql import DataFrame, Window
    from pyspark.sql import functions as F
    HAS_PYSPARK = True
except ImportError:
    DataFrame = Any
    Window = Any
    F = None
    HAS_PYSPARK = False

logger = logging.getLogger(__name__)

def hash_record_dict(record: Dict[str, Any], columns: List[str]) -> str:
    """Generate MD5 record hash from dictionary fields."""
    if not columns:
        raise ValueError("Must provide at least one column to hash")
    parts = [str(record.get(c, "") if record.get(c) is not None else "") for c in columns]
    payload = "||".join(parts)
    return hashlib.md5(payload.encode("utf-8"), usedforsecurity=False).hexdigest()

def deduplicate_records(records: List[Dict[str, Any]], business_key_cols: List[str], order_col: str = "ingest_timestamp") -> List[Dict[str, Any]]:
    """In-memory deduplication keeping the record with latest order_col per business key."""
    seen: Dict[tuple, Dict[str, Any]] = {}
    for r in records:
        key = tuple(r.get(k) for k in business_key_cols)
        if key not in seen:
            seen[key] = r
        else:
            existing = seen[key]
            if str(r.get(order_col, "")) > str(existing.get(order_col, "")):
                seen[key] = r
    return list(seen.values())

def generate_record_hash(df: DataFrame, columns: List[str], hash_col_name: str = "record_hash") -> DataFrame:
    """Generate an MD5 hash of specified DataFrame columns."""
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark required for generate_record_hash on DataFrame")
    if not columns:
        raise ValueError("Must provide at least one column to hash")
    str_cols = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in columns]
    return df.withColumn(
        hash_col_name,
        F.md5(F.concat_ws("||", *str_cols))
    )

def deduplicate(df: DataFrame, business_key_cols: List[str], order_col: str = "ingest_timestamp") -> DataFrame:
    """Deduplicate a DataFrame keeping the most recent record per business key."""
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark required for deduplicate on DataFrame")
    logger.info(f"Deduplicating DataFrame using keys: {business_key_cols}, ordered by {order_col} DESC")
    window_spec = Window.partitionBy(*business_key_cols).orderBy(F.col(order_col).desc())
    deduped_df = df.withColumn("rn", F.row_number().over(window_spec)) \
                   .filter(F.col("rn") == 1) \
                   .drop("rn")
    return deduped_df

def detect_duplicates(df: DataFrame, business_key_cols: List[str]) -> DataFrame:
    """Analyze DataFrame and return duplicate report."""
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark required for detect_duplicates on DataFrame")
    logger.info(f"Detecting duplicates using keys: {business_key_cols}")
    if "record_hash" not in df.columns:
        cols_to_hash = [c for c in df.columns if c not in ['ingest_timestamp', 'ingestion_run_id']]
        df = generate_record_hash(df, cols_to_hash, "record_hash")
    order_col = "ingest_timestamp" if "ingest_timestamp" in df.columns else business_key_cols[0]
    window_spec = Window.partitionBy(*business_key_cols).orderBy(F.col(order_col).desc())
    ranked_df = df.withColumn("rn", F.row_number().over(window_spec))
    duplicates_report = ranked_df.groupBy(*business_key_cols).agg(
        F.count("*").alias("total_occurrences"),
        F.first("record_hash").alias("kept_record_hash"),
        F.collect_list(F.when(F.col("rn") > 1, F.col("record_hash"))).alias("dropped_record_hashes")
    ).filter(F.col("total_occurrences") > 1)
    duplicates_report = duplicates_report.withColumn(
        "duplicate_count", F.col("total_occurrences") - 1
    ).withColumn(
        "dropped_record_hashes", F.expr("filter(dropped_record_hashes, x -> x is not null)")
    ).drop("total_occurrences")
    return duplicates_report
