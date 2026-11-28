"""Enterprise Spark session factory with Adaptive Query Execution and Delta Lake optimizations."""
from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def _delta_package_for_spark(spark_version: str) -> str:
    """Select compatible Delta Lake Maven coordinates for local_dev Spark runtime."""
    parts = spark_version.split(".")
    try:
        major, minor = int(parts[0]), int(parts[1])
    except (IndexError, ValueError):
        major, minor = 3, 3
    if (major, minor) >= (3, 5):
        return "io.delta:delta-spark_2.12:3.3.2"
    return "io.delta:delta-core_2.12:2.3.0"


def _active_spark_version() -> str:
    """Return active pyspark version if available, defaulting to Glue 4.0 Spark 3.3.0."""
    try:
        import pyspark

        return getattr(pyspark, "__version__", "3.3.0")
    except Exception:
        return "3.3.0"


def create_spark_session(
    app_name: str = "SolarFleetDataPlatform",
    local_dev: bool = False,
    environment: str = "dev"
) -> SparkSession:
    """Create SparkSession configured for enterprise scale (up to 500 GB batch / 500 TB lakehouse)."""
    from pyspark.sql import SparkSession

    try:
        builder = SparkSession.builder.appName(app_name)
        
        if local_dev:
            builder = builder.master("local[*]")
            builder = builder.config(
                "spark.jars.packages",
                _delta_package_for_spark(_active_spark_version()),
            )
            
        # Core Delta Lake Catalog and Extension configurations
        builder = (
            builder
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
            # Enterprise 500 TB Scale: Automatic Delta Compaction and Optimized Writes
            .config("spark.databricks.delta.optimizeWrite.enabled", "true")
            .config("spark.databricks.delta.autoCompact.enabled", "true")
            .config("spark.databricks.delta.vacuum.parallelDelete.enabled", "true")
            # Adaptive Query Execution (AQE) to dynamically coalesce partitions and handle skew
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.sql.adaptive.skewJoin.enabled", "true")
            .config("spark.sql.adaptive.localShuffleReader.enabled", "true")
            # Parquet & S3 high-throughput optimizations
            .config("spark.sql.parquet.filterPushdown", "true")
            .config("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true")
            .config("spark.hadoop.fs.s3a.fast.upload", "true")
            .config("spark.hadoop.fs.s3a.multipart.size", "104857600")  # 100 MB chunks
            .config("spark.sql.broadcastTimeout", "600")
            .config("spark.sql.autoBroadcastJoinThreshold", "67108864")  # 64 MB
        )

        # Environment-aware partition tuning
        if environment == "prod":
            builder = builder.config("spark.sql.shuffle.partitions", "2000")
        else:
            builder = builder.config("spark.sql.shuffle.partitions", "200")
                         
        spark = builder.getOrCreate()
        logger.info(f"Enterprise Spark session initialized successfully for environment: {environment}.")
        return spark
    except Exception as e:
        logger.error(f"Failed to create Spark session: {e}")
        raise
