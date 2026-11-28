"""Data Quality framework for PySpark DataFrames and Records.

This module provides a robust engine for executing data quality checks
on PySpark DataFrames and in-memory records, capturing results, quarantining
bad records, and publishing metrics.
"""
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import boto3

try:
    from pyspark.sql import DataFrame
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType, StructField, StringType, TimestampType, BooleanType
    HAS_PYSPARK = True
except ImportError:
    DataFrame = Any
    F = None
    HAS_PYSPARK = False

logger = logging.getLogger(__name__)

@dataclass
class DataQualityRule:
    rule_id: str
    rule_name: str
    column: Optional[str]
    rule_type: str  # COMPLETENESS, RANGE, UNIQUENESS, REFERENTIAL, FRESHNESS, CUSTOM
    expression: Optional[str] = None
    min_val: Optional[float] = None
    max_val: Optional[float] = None
    severity: str = "CRITICAL"  # CRITICAL, WARNING, INFO
    description: str = ""

@dataclass
class DataQualityResult:
    rule_name: str
    column: Optional[str]
    passed: bool
    total_records: int
    failed_records: int
    error_message: Optional[str] = None
    is_critical: bool = False

class RecordDataQualityEngine:
    """In-memory data quality engine for dictionary records."""
    def __init__(self, source_system: str, dataset_name: str, run_id: str):
        self.source_system = source_system
        self.dataset_name = dataset_name
        self.run_id = run_id
        self.results: List[DataQualityResult] = []

    def check_completeness(self, records: List[Dict[str, Any]], column: str, is_critical: bool = True) -> DataQualityResult:
        total = len(records)
        failed = sum(1 for r in records if r.get(column) is None or str(r.get(column)).strip() == "")
        passed = failed == 0
        res = DataQualityResult("Completeness", column, passed, total, failed, is_critical=is_critical)
        self.results.append(res)
        return res

    def check_range(self, records: List[Dict[str, Any]], column: str, min_val: float, max_val: float, is_critical: bool = True) -> DataQualityResult:
        total = len(records)
        failed = 0
        for r in records:
            val = r.get(column)
            if val is not None:
                try:
                    num = float(val)
                    if num < min_val or num > max_val:
                        failed += 1
                except (ValueError, TypeError):
                    failed += 1
        passed = failed == 0
        res = DataQualityResult("Range", column, passed, total, failed, is_critical=is_critical)
        self.results.append(res)
        return res

    def check_uniqueness(self, records: List[Dict[str, Any]], columns: List[str], is_critical: bool = True) -> DataQualityResult:
        total = len(records)
        seen = set()
        failed = 0
        for r in records:
            key = tuple(r.get(c) for c in columns)
            if key in seen:
                failed += 1
            else:
                seen.add(key)
        passed = failed == 0
        res = DataQualityResult("Uniqueness", ",".join(columns), passed, total, failed, is_critical=is_critical)
        self.results.append(res)
        return res

    def separate_valid_quarantine(self, records: List[Dict[str, Any]], key_columns: List[str], valid_predicates: List[callable]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        valid = []
        quarantine = []
        for r in records:
            is_valid = True
            reason = None
            for pred in valid_predicates:
                passed, msg = pred(r)
                if not passed:
                    is_valid = False
                    reason = msg
                    break
            if is_valid:
                valid.append(r)
            else:
                q_rec = dict(r)
                q_rec["quarantine_reason"] = reason or "DQ Failure"
                q_rec["source_system"] = self.source_system
                q_rec["ingestion_run_id"] = self.run_id
                q_rec["quarantine_timestamp"] = datetime.utcnow().isoformat()
                quarantine.append(q_rec)
        return valid, quarantine

class DataQualityEngine:
    """Engine for defining and executing data quality rules on PySpark DataFrames."""

    def __init__(self, spark_session, source_system: str, dataset_name: str, run_id: str):
        self.spark = spark_session
        self.source_system = source_system
        self.dataset_name = dataset_name
        self.run_id = run_id
        self.results: List[DataQualityResult] = []
        self._quarantine_conditions = []

    def run_completeness_check(self, df: DataFrame, column: str, is_critical: bool = False) -> 'DataQualityEngine':
        """Check for null or empty values in a column."""
        if not HAS_PYSPARK:
            raise RuntimeError("PySpark required for DataQualityEngine.run_completeness_check")
        logger.info(f"Running completeness check on {column}")
        total = df.count()
        failed_df = df.filter(F.col(column).isNull() | (F.trim(F.col(column)) == ""))
        failed_count = failed_df.count()
        
        passed = failed_count == 0
        self.results.append(DataQualityResult(
            rule_name="Completeness",
            column=column,
            passed=passed,
            total_records=total,
            failed_records=failed_count,
            is_critical=is_critical
        ))
        
        if is_critical and not passed:
            self._quarantine_conditions.append(F.col(column).isNull() | (F.trim(F.col(column)) == ""))
            
        return self

    def run_range_check(self, df: DataFrame, column: str, min_val: float, max_val: float, is_critical: bool = False) -> 'DataQualityEngine':
        """Check if numeric values fall within a specific range."""
        if not HAS_PYSPARK:
            raise RuntimeError("PySpark required for DataQualityEngine.run_range_check")
        logger.info(f"Running range check on {column} between {min_val} and {max_val}")
        total = df.count()
        condition = (F.col(column) < min_val) | (F.col(column) > max_val)
        failed_df = df.filter(condition)
        failed_count = failed_df.count()
        
        passed = failed_count == 0
        self.results.append(DataQualityResult(
            rule_name="Range",
            column=column,
            passed=passed,
            total_records=total,
            failed_records=failed_count,
            is_critical=is_critical
        ))
        
        if is_critical and not passed:
            self._quarantine_conditions.append(condition)
            
        return self

    def run_uniqueness_check(self, df: DataFrame, columns: List[str], is_critical: bool = False) -> 'DataQualityEngine':
        """Check if combinations of columns are unique."""
        if not HAS_PYSPARK:
            raise RuntimeError("PySpark required for DataQualityEngine.run_uniqueness_check")
        logger.info(f"Running uniqueness check on {columns}")
        total = df.count()
        duplicates_df = df.groupBy(columns).count().filter(F.col("count") > 1)
        failed_count = duplicates_df.agg(F.sum(F.col("count") - 1)).collect()[0][0] or 0
        
        passed = failed_count == 0
        self.results.append(DataQualityResult(
            rule_name="Uniqueness",
            column=",".join(columns),
            passed=passed,
            total_records=total,
            failed_records=failed_count,
            is_critical=is_critical
        ))
        return self

    def run_referential_check(self, df: DataFrame, column: str, reference_df: DataFrame, ref_column: str, is_critical: bool = False) -> 'DataQualityEngine':
        """Check if values in a column exist in a reference dataframe."""
        if not HAS_PYSPARK:
            raise RuntimeError("PySpark required for DataQualityEngine.run_referential_check")
        logger.info(f"Running referential check on {column} against {ref_column}")
        total = df.count()
        orphans = df.join(reference_df, df[column] == reference_df[ref_column], "left_anti")
        failed_count = orphans.count()
        
        passed = failed_count == 0
        self.results.append(DataQualityResult(
            rule_name="ReferentialIntegrity",
            column=column,
            passed=passed,
            total_records=total,
            failed_records=failed_count,
            is_critical=is_critical
        ))
        return self

    def run_freshness_check(self, df: DataFrame, timestamp_col: str, max_age_hours: int, is_critical: bool = False) -> 'DataQualityEngine':
        """Check if timestamp column values are within an acceptable age."""
        if not HAS_PYSPARK:
            raise RuntimeError("PySpark required for DataQualityEngine.run_freshness_check")
        logger.info(f"Running freshness check on {timestamp_col} (max {max_age_hours}h)")
        total = df.count()
        max_age_seconds = max_age_hours * 3600
        condition = (F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp(F.col(timestamp_col))) > max_age_seconds
        failed_count = df.filter(condition).count()
        
        passed = failed_count == 0
        self.results.append(DataQualityResult(
            rule_name="Freshness",
            column=timestamp_col,
            passed=passed,
            total_records=total,
            failed_records=failed_count,
            is_critical=is_critical
        ))
        if is_critical and not passed:
            self._quarantine_conditions.append(condition)
        return self

    def run_custom_check(self, df: DataFrame, filter_expression_str: str, is_critical: bool = False) -> 'DataQualityEngine':
        """Run a custom SQL filter expression that identifies BAD records."""
        if not HAS_PYSPARK:
            raise RuntimeError("PySpark required for DataQualityEngine.run_custom_check")
        logger.info(f"Running custom check: {filter_expression_str}")
        total = df.count()
        failed_df = df.filter(F.expr(filter_expression_str))
        failed_count = failed_df.count()
        
        passed = failed_count == 0
        self.results.append(DataQualityResult(
            rule_name="Custom",
            column=None,
            passed=passed,
            total_records=total,
            failed_records=failed_count,
            error_message=f"Failed expression: {filter_expression_str}",
            is_critical=is_critical
        ))
        if is_critical and not passed:
            self._quarantine_conditions.append(F.expr(filter_expression_str))
        return self

    def run_all_rules(self) -> List[DataQualityResult]:
        """Return the collected results of all executed rules."""
        return self.results

    def separate_valid_quarantine(self, df: DataFrame) -> Tuple[DataFrame, DataFrame]:
        """Separate dataframe into valid and quarantine records based on critical failures."""
        if not HAS_PYSPARK:
            raise RuntimeError("PySpark required for separate_valid_quarantine")
        if not self._quarantine_conditions:
            quarantine_schema = df.schema.add("quarantine_reason", StringType()) \
                                         .add("source_system", StringType()) \
                                         .add("ingestion_run_id", StringType()) \
                                         .add("quarantine_timestamp", TimestampType())
            return df, self.spark.createDataFrame([], quarantine_schema)

        combined_condition = self._quarantine_conditions[0]
        for cond in self._quarantine_conditions[1:]:
            combined_condition = combined_condition | cond

        valid_df = df.filter(~combined_condition)
        quarantine_df = df.filter(combined_condition) \
            .withColumn("quarantine_reason", F.lit("Critical DQ Check Failed")) \
            .withColumn("source_system", F.lit(self.source_system)) \
            .withColumn("ingestion_run_id", F.lit(self.run_id)) \
            .withColumn("quarantine_timestamp", F.current_timestamp())

        return valid_df, quarantine_df

    def persist_results(self, path: str):
        """Write DQ results as Delta to the specified S3 path."""
        if not HAS_PYSPARK:
            raise RuntimeError("PySpark required for persist_results")
        if not self.results:
            logger.warning("No DQ results to persist.")
            return
            
        results_dicts = [vars(r) for r in self.results]
        for r in results_dicts:
            r['run_id'] = self.run_id
            r['dataset_name'] = self.dataset_name
            r['execution_timestamp'] = datetime.utcnow()
            
        results_df = self.spark.createDataFrame(results_dicts)
        logger.info(f"Persisting DQ results to {path}")
        results_df.write.format("delta").mode("append").save(path)

    def generate_dq_summary(self) -> Dict[str, Any]:
        """Generate a dictionary with overall DQ statistics."""
        total_rules = len(self.results)
        passed_rules = sum(1 for r in self.results if r.passed)
        failed_rules = total_rules - passed_rules
        critical_failures = sum(1 for r in self.results if not r.passed and r.is_critical)
        
        return {
            "run_id": self.run_id,
            "dataset_name": self.dataset_name,
            "total_rules_executed": total_rules,
            "rules_passed": passed_rules,
            "rules_failed": failed_rules,
            "critical_failures": critical_failures,
            "success_rate": passed_rules / total_rules if total_rules > 0 else 1.0
        }

    def publish_metrics_to_cloudwatch(self, namespace: str = "SolarFleet/DataQuality"):
        """Publish DQ summary metrics to AWS CloudWatch."""
        try:
            cloudwatch = boto3.client('cloudwatch')
            summary = self.generate_dq_summary()
            
            metric_data = [
                {
                    'MetricName': 'RulesExecuted',
                    'Value': summary['total_rules_executed'],
                    'Unit': 'Count',
                    'Dimensions': [{'Name': 'Dataset', 'Value': self.dataset_name}]
                },
                {
                    'MetricName': 'RulesFailed',
                    'Value': summary['rules_failed'],
                    'Unit': 'Count',
                    'Dimensions': [{'Name': 'Dataset', 'Value': self.dataset_name}]
                },
                {
                    'MetricName': 'CriticalFailures',
                    'Value': summary['critical_failures'],
                    'Unit': 'Count',
                    'Dimensions': [{'Name': 'Dataset', 'Value': self.dataset_name}]
                },
                {
                    'MetricName': 'DQSuccessRate',
                    'Value': summary['success_rate'] * 100,
                    'Unit': 'Percent',
                    'Dimensions': [{'Name': 'Dataset', 'Value': self.dataset_name}]
                }
            ]
            
            cloudwatch.put_metric_data(
                Namespace=namespace,
                MetricData=metric_data
            )
            logger.info("Successfully published DQ metrics to CloudWatch.")
        except Exception as e:
            logger.error(f"Failed to publish metrics to CloudWatch: {e}")
