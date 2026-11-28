"""Data Quality execution runner for Glue pipeline."""
import logging
import sys
import uuid

try:
    import pyspark.sql.functions as F
    from pyspark.context import SparkContext
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from delta.tables import DeltaTable
    HAS_PYSPARK = True
except ImportError:
    F = None
    SparkContext = GlueContext = Job = getResolvedOptions = DeltaTable = None
    HAS_PYSPARK = False

from glue.utils.audit import AuditLogger
from glue.dq.dq_rules import get_dq_rules

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class DataQualityCriticalFailureError(Exception):
    """Raised when critical data quality rules fail, halting the pipeline before Gold layer."""
    pass


def main():
    if not HAS_PYSPARK:
        raise RuntimeError("PySpark runtime required for Glue job execution.")

    args = getResolvedOptions(
        sys.argv,
        ['JOB_NAME', 'environment', 'run_date', 'data_lake_bucket', 'source', 'layer', 'table_name']
    )

    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(args['JOB_NAME'], args)

    bucket = args['data_lake_bucket']
    environment = args['environment']
    source = args['source']
    layer = args['layer']
    table_name = args.get('table_name', source)

    audit_table = f"solar-fleet-audit-log-{environment}"
    delta_audit_path = f"s3://{bucket}/audit/pipeline_runs/"
    run_id = str(uuid.uuid4())

    target_path = f"s3://{bucket}/{layer}/{table_name}/"
    quarantine_path = f"s3://{bucket}/quarantine/{source}/"
    dq_results_path = f"s3://{bucket}/audit/dq_results/"

    logger.info(f"Starting DQ Runner for {source} {layer} - {table_name}, run_id: {run_id}")

    with AuditLogger(
        spark=spark,
        run_id=run_id,
        source_system=source,
        dataset=f"dq_{layer}_{table_name}",
        job_name=args['JOB_NAME'],
        environment=environment,
        dynamodb_table_name=audit_table,
        delta_audit_path=delta_audit_path,
    ) as audit:
        try:
            df = spark.read.format("delta").load(target_path)
        except Exception as e:
            logger.warning(f"Target table path {target_path} not found or empty: {e}")
            job.commit()
            return

        from glue.dq.dq_rules import (
            build_single_pass_rule_specs,
            get_dq_rules,
            summarize_single_pass_agg_result,
        )

        rules = get_dq_rules(
            source,
            layer,
            table_name=table_name,
            available_columns=df.columns,
        )
        if not rules:
            total_records = df.count()
            audit.update_metrics(records_read=total_records)
            logger.info("No applicable DQ rules found for this source, layer, and schema.")
            job.commit()
            return

        result = evaluate_spark_dataframe_single_pass(
            spark=spark,
            df=df,
            rules=rules,
            run_id=run_id,
            run_date=args['run_date'],
            source=source,
            layer=layer,
            table_name=table_name,
            dq_results_path=dq_results_path,
            quarantine_path=quarantine_path,
            audit=audit,
            build_specs_fn=build_single_pass_rule_specs,
            summarize_fn=summarize_single_pass_agg_result,
            f_module=F,
        )

        if result["failing_error_rules"]:
            failed_names = ", ".join(result["failing_error_rules"])
            err_msg = (
                f"Data Quality Gate Failed on {source}/{table_name} ({failed_names}): "
                f"{result['total_quarantined']} critical rule violations quarantined. Halting pipeline before Gold layer."
            )
            logger.error(err_msg)
            job.commit()
            raise DataQualityCriticalFailureError(err_msg)

    job.commit()


def evaluate_spark_dataframe_single_pass(
    spark,
    df,
    rules,
    run_id: str,
    run_date: str,
    source: str,
    layer: str,
    table_name: str,
    dq_results_path: str,
    quarantine_path: str,
    audit=None,
    build_specs_fn=None,
    summarize_fn=None,
    f_module=None,
):
    """Evaluate all applicable DQ rules in one Spark agg() pass and quarantine bad rows in one pass."""
    f_lib = f_module if f_module is not None else F
    if build_specs_fn is None or summarize_fn is None:
        from glue.dq.dq_rules import (
            build_single_pass_rule_specs as _build_specs,
            summarize_single_pass_agg_result as _summarize,
        )
        build_specs_fn = build_specs_fn or _build_specs
        summarize_fn = summarize_fn or _summarize

    specs = build_specs_fn(rules)
    agg_exprs = [f_lib.count(f_lib.lit(1)).alias("__total_records")]
    for spec in specs:
        rule = spec["rule"]
        cond = f_lib.coalesce(f_lib.expr(f"({rule.expression})").cast("boolean"), f_lib.lit(False))
        agg_exprs.append(f_lib.coalesce(f_lib.sum(f_lib.when(cond, 1).otherwise(0)), f_lib.lit(0)).alias(spec["pass_alias"]))
        agg_exprs.append(f_lib.coalesce(f_lib.sum(f_lib.when(~cond, 1).otherwise(0)), f_lib.lit(0)).alias(spec["fail_alias"]))

    agg_row = df.agg(*agg_exprs).collect()[0].asDict()
    total_records, rule_results, total_critical_violations, failing_error_rules = summarize_fn(
        agg_row=agg_row,
        rules=rules,
        run_id=run_id,
        run_date=run_date,
        source=source,
        layer=layer,
        table_name=table_name,
    )
    if audit is not None:
        audit.update_metrics(records_read=total_records)

    if rule_results:
        df_res = spark.createDataFrame(rule_results)
        df_res.write.format("delta").mode("append").option("mergeSchema", "true").save(dq_results_path)

    total_quarantined = 0
    if failing_error_rules:
        reason_exprs = [
            f_lib.when(
                ~f_lib.coalesce(f_lib.expr(f"({r.expression})").cast("boolean"), f_lib.lit(False)),
                f_lib.lit(r.name),
            )
            for r in failing_error_rules
        ]
        # concat_ws ignores NULL expressions, yielding empty string when no Error rules failed
        reason_col = f_lib.concat_ws("; ", *reason_exprs)
        df_quarantine = (
            df.withColumn("quarantine_reason", reason_col)
              .filter(f_lib.length(f_lib.col("quarantine_reason")) > 0)
              .withColumn("quarantine_timestamp", f_lib.current_timestamp())
        )
        total_quarantined = total_critical_violations
        df_quarantine.write.format("delta").mode("append").option("mergeSchema", "true").save(quarantine_path)
        if audit is not None:
            audit.update_metrics(records_quarantined=total_quarantined)

    logger.info(
        f"DQ evaluation completed in single-pass mode. Evaluated {len(rules)} applicable rules "
        f"across {total_records} records. Critical violations: {total_quarantined}"
    )

    return {
        "total_records": total_records,
        "rule_results": rule_results,
        "total_quarantined": total_quarantined,
        "failing_error_rules": [r.name for r in failing_error_rules],
        "passed": len(failing_error_rules) == 0,
    }


if __name__ == "__main__":
    main()
