"""Timestamp manipulation and parsing utilities.

Provides functions and PySpark UDFs to handle various date/time formats,
normalize times to UTC, calculate latencies, and infer timezones.
"""
import logging
from datetime import datetime, timezone
import dateutil.parser
from dateutil.tz import tzoffset, gettz
from typing import Optional, Any

try:
    from pyspark.sql import DataFrame
    from pyspark.sql import functions as F
    from pyspark.sql.types import TimestampType
    HAS_PYSPARK = True
except ImportError:
    DataFrame = Any
    F = None
    TimestampType = None
    HAS_PYSPARK = False

logger = logging.getLogger(__name__)

def parse_timestamp(value: str) -> Optional[datetime]:
    """
    Attempt to parse a timestamp string from multiple known formats.
    
    Supported formats:
    - ISO 8601
    - 'yyyy-MM-dd HH:mm:ss'
    - 'MM/dd/yyyy HH:mm:ss'
    - 'MM/dd/yyyy'
    - 'yyyy-MM-dd'
    - epoch seconds
    - epoch milliseconds
    
    Args:
        value: The string representation of the datetime.
        
    Returns:
        A datetime object or None if parsing fails.
    """
    if not value or str(value).strip() == "":
        return None
        
    val_str = str(value).strip()
    
    # Try epoch milliseconds (13 digits) or seconds (10 digits)
    if val_str.isdigit():
        try:
            epoch_val = int(val_str)
            if len(val_str) >= 13:
                return datetime.fromtimestamp(epoch_val / 1000.0, tz=timezone.utc)
            else:
                return datetime.fromtimestamp(epoch_val, tz=timezone.utc)
        except (ValueError, OverflowError):
            pass
            
    # Try dateutil parser for ISO 8601 and other standard formats
    try:
        dt = dateutil.parser.parse(val_str)
        return dt
    except (ValueError, OverflowError):
        pass
        
    logger.warning(f"Failed to parse timestamp: {value}")
    return None

def normalize_to_utc(timestamp: datetime, source_timezone: str = "UTC") -> datetime:
    """
    Normalize a timezone-aware or naive datetime to UTC.
    
    Args:
        timestamp: The datetime object to normalize.
        source_timezone: The assumed timezone if timestamp is naive (e.g., 'America/Los_Angeles').
        
    Returns:
        A timezone-aware datetime object in UTC.
    """
    if timestamp.tzinfo is None:
        tz = gettz(source_timezone) or timezone.utc
        timestamp = timestamp.replace(tzinfo=tz)
        
    return timestamp.astimezone(timezone.utc)

def detect_timezone_from_offset(offset_str: str) -> timezone:
    """
    Detect timezone from an offset string like '+05:30' or '-0800'.
    
    Args:
        offset_str: The offset string.
        
    Returns:
        A python timezone object representing the offset.
    """
    if not offset_str:
        return timezone.utc
        
    try:
        dummy = f"2000-01-01T00:00:00{offset_str}"
        dt = dateutil.parser.parse(dummy)
        if dt.tzinfo:
            return dt.tzinfo
    except ValueError:
        pass
        
    return timezone.utc

def calculate_latency_seconds(event_time: Any, ingest_time: Any) -> Optional[float]:
    """Calculate latency in seconds between event time and ingest time (scalar)."""
    if event_time is None or ingest_time is None:
        return None
    if isinstance(event_time, str):
        event_time = parse_timestamp(event_time)
    if isinstance(ingest_time, str):
        ingest_time = parse_timestamp(ingest_time)
    if not event_time or not ingest_time:
        return None
    event_utc = normalize_to_utc(event_time) if hasattr(event_time, 'tzinfo') else event_time
    ingest_utc = normalize_to_utc(ingest_time) if hasattr(ingest_time, 'tzinfo') else ingest_time
    return (ingest_utc - event_utc).total_seconds()

if HAS_PYSPARK:
    @F.udf(returnType=TimestampType())
    def parse_timestamp_udf(val: str) -> Optional[datetime]:
        """PySpark UDF wrapper for parse_timestamp."""
        dt = parse_timestamp(val)
        if dt and dt.tzinfo:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt

    def standardize_timestamp_column(df: DataFrame, col_name: str, source_tz: Optional[str] = None) -> DataFrame:
        """Standardize a timestamp column in a DataFrame using PySpark functions."""
        standardized_df = df.withColumn(col_name, parse_timestamp_udf(F.col(col_name).cast("string")))
        if source_tz and source_tz.upper() != "UTC":
            standardized_df = standardized_df.withColumn(
                col_name, 
                F.to_utc_timestamp(F.col(col_name), source_tz)
            )
        return standardized_df

    def calculate_ingestion_latency(event_time_col: str, ingest_time_col: str = "ingest_timestamp"):
        """Calculate the difference in seconds between event occurrence and ingestion."""
        return (
            F.unix_timestamp(F.col(ingest_time_col)) - 
            F.unix_timestamp(F.col(event_time_col))
        ).alias("ingestion_latency_seconds")
else:
    parse_timestamp_udf = None
    standardize_timestamp_column = None
    calculate_ingestion_latency = None
