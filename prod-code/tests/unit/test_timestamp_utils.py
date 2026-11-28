"""Unit tests for timestamp parsing and normalization utilities."""
from datetime import datetime, timezone
import pytest
from glue.utils.timestamp_utils import (
    parse_timestamp,
    normalize_to_utc,
    detect_timezone_from_offset,
    calculate_latency_seconds
)

def test_parse_iso8601():
    dt = parse_timestamp("2026-07-03T13:15:00Z")
    assert dt is not None
    assert dt.year == 2026
    assert dt.month == 7
    assert dt.day == 3
    assert dt.hour == 13
    assert dt.minute == 15

def test_parse_us_format():
    dt = parse_timestamp("07/03/2026 13:15:00")
    assert dt is not None
    assert dt.year == 2026
    assert dt.month == 7
    assert dt.day == 3
    assert dt.hour == 13

def test_parse_iso_date_only():
    dt = parse_timestamp("2026-07-03")
    assert dt is not None
    assert dt.year == 2026
    assert dt.month == 7
    assert dt.day == 3

def test_parse_epoch_seconds():
    # 1700000000 is 2023-11-14T22:13:20+00:00
    dt = parse_timestamp("1700000000")
    assert dt is not None
    assert dt.year == 2023
    assert dt.tzinfo == timezone.utc

def test_parse_epoch_millis():
    dt = parse_timestamp("1700000000000")
    assert dt is not None
    assert dt.year == 2023
    assert dt.tzinfo == timezone.utc

def test_malformed_timestamp_returns_none():
    assert parse_timestamp("not-a-valid-date-string") is None
    assert parse_timestamp("") is None
    assert parse_timestamp(None) is None

def test_normalize_to_utc_from_offset():
    # Input with explicit -05:00 offset
    dt = parse_timestamp("2026-07-03T10:00:00-05:00")
    utc_dt = normalize_to_utc(dt)
    assert utc_dt.hour == 15
    assert utc_dt.tzinfo == timezone.utc

def test_latency_calculation():
    event_str = "2026-07-03T10:00:00Z"
    ingest_str = "2026-07-03T10:05:30Z"
    latency = calculate_latency_seconds(event_str, ingest_str)
    assert latency == 330.0  # 5 minutes and 30 seconds

def test_detect_timezone_from_offset():
    tz = detect_timezone_from_offset("+05:30")
    assert tz is not None
