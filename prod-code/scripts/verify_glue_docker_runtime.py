"""Container runtime verification, native Glue 4.0 parity check, and Trivy report separator."""
from __future__ import annotations

import argparse
import importlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import zipfile
from collections import Counter
from pathlib import Path
from unittest.mock import MagicMock, NonCallableMock


PRODUCTION_GLUE_MODULES = (
    "glue.bronze.01_bronze_pvdaq",
    "glue.bronze.02_bronze_nsrdb",
    "glue.bronze.03_bronze_nasa_power",
    "glue.bronze.04_bronze_eia",
    "glue.silver.05_silver_standardize",
    "glue.silver.06_silver_deduplicate",
    "glue.silver.07_silver_enrich",
    "glue.gold.08_gold_dimensions",
    "glue.gold.09_gold_generation",
    "glue.gold.10_gold_energy_loss",
    "glue.gold.11_gold_daily_metrics",
    "glue.gold.12_publish_redshift",
    "glue.dq.dq_rules",
    "glue.dq.dq_runner",
    "glue.maintenance",
    "glue.utils.spark_session",
    "glue.utils.secrets",
    "glue.utils.config",
    "glue.utils.redshift_loader",
    "glue.utils.lineage",
    "glue.utils.control_table",
    "glue.utils.date_normalization",
    "glue.utils.freshness",
    "glue.utils.quality",
    "glue.utils.scd2",
    "glue.utils.schema_utils",
)


def _assert_not_mocked(name: str, obj: object) -> None:
    if isinstance(obj, (MagicMock, NonCallableMock)):
        raise AssertionError(f"{name} unexpectedly resolves to a mock object: {type(obj)}")


def _discover_delta_runtime() -> list[str]:
    """Locate Glue-bundled Delta JARs/Python archives in standard container directories."""
    print("ENV SPARK_HOME:", os.environ.get("SPARK_HOME", ""))
    print("ENV SPARK_CONF_DIR:", os.environ.get("SPARK_CONF_DIR", ""))
    print("ENV PYTHONPATH:", os.environ.get("PYTHONPATH", ""))
    conf_file = Path(os.environ.get("SPARK_CONF_DIR") or "/home/glue_user/spark/conf") / "spark-defaults.conf"
    if conf_file.exists():
        print("SPARK_DEFAULTS_CONF:\n" + conf_file.read_text(encoding="utf-8", errors="replace").strip())

    found_files: list[Path] = []
    for root in (
        Path("/home/glue_user/spark"),
        Path("/home/glue_user/aws-glue-libs"),
        Path("/home/glue_user/.local"),
        Path("/usr/share/aws"),
        Path("/opt"),
        Path("/usr/lib"),
    ):
        if not root.exists():
            continue
        for p in sorted(root.rglob("*delta*")):
            if p.is_file() and p.suffix in (".jar", ".zip"):
                found_files.append(p)
    print("DISCOVERED_DELTA_ARCHIVES:", [str(p) for p in found_files])

    spark_jars: list[str] = []
    spark_home = Path(os.environ.get("SPARK_HOME") or "/home/glue_user/spark")
    spark_jars_dir = spark_home / "jars"
    for p in found_files:
        low = p.name.lower()
        if any(skip in low for skip in ("-sources", "-javadoc", "-tests")):
            continue
        if p.suffix in (".jar", ".zip"):
            try:
                with zipfile.ZipFile(p, "r") as zf:
                    if "delta/tables.py" in zf.namelist() and str(p) not in sys.path:
                        sys.path.insert(0, str(p))
                        print("ADDED_DELTA_TO_SYSPATH:", p)
            except (zipfile.BadZipFile, OSError) as exc:
                print(f"SKIP_ARCHIVE {p}: {exc}")
        if p.suffix == ".jar":
            in_spark_jars = spark_jars_dir.exists() and p.parent.resolve() == spark_jars_dir.resolve()
            if not in_spark_jars:
                spark_jars.append(str(p))
    return spark_jars


def _exercise_real_spark_delta(delta_jars: list[str], app_name: str, check_dq: bool = False) -> str:
    """Create a real non-mocked SparkSession, run pipeline transforms, and verify Delta write/read/MERGE."""
    from pyspark.sql import SparkSession
    from delta.tables import DeltaTable

    _assert_not_mocked("SparkSession", SparkSession)
    _assert_not_mocked("DeltaTable", DeltaTable)
    std_mod = importlib.import_module("glue.silver.05_silver_standardize")

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.ui.enabled", "false")
    )
    if delta_jars:
        builder = builder.config("spark.jars", ",".join(delta_jars))
        print("CONFIGURED_SPARK_JARS:", delta_jars)

    spark = builder.getOrCreate()
    tmp_dir = Path(tempfile.mkdtemp(prefix="cb_delta_"))
    try:
        delta_path = str(tmp_dir / "silver_pvdaq_delta")
        raw_df = spark.createDataFrame(
            [
                ("2105", "2026-11-01 10:00:00", 1200.0, 100.0, "2105_inv01_data.csv"),
                ("2105", "2026-11-01 10:15:00", 1400.0, 115.0, "2105_inv01_data.csv"),
            ],
            ["system_id", "raw_timestamp", "raw_ac_power", "raw_energy", "_file_name"],
        )
        std_df = std_mod.standardize_pvdaq(raw_df)
        std_count = std_df.count()
        assert std_count == 2, f"Expected 2 standardized rows, got {std_count}"

        if check_dq:
            dq_runner = importlib.import_module("glue.dq.dq_runner")
            dq_rules = importlib.import_module("glue.dq.dq_rules")
            import pyspark.sql.functions as F

            rules = dq_rules.get_dq_rules("pvdaq", "silver", available_columns=std_df.columns)
            if rules:
                dq_res = dq_runner.evaluate_spark_dataframe_single_pass(
                    spark=spark,
                    df=std_df,
                    rules=rules,
                    run_id="verify-runtime-001",
                    run_date="2026-11-01",
                    source="pvdaq",
                    layer="silver",
                    table_name="silver_pvdaq_delta",
                    dq_results_path=str(tmp_dir / "dq_results"),
                    quarantine_path=str(tmp_dir / "dq_quarantine"),
                    f_module=F,
                )
                print(
                    f"NATIVE_GLUE4_DQ_OK rules={len(rules)} "
                    f"total={dq_res['total_records']} failing={dq_res['failing_error_rules']}"
                )
                assert dq_res["passed"], f"Expected clean fixture to pass DQ, got {dq_res}"

        std_df.write.format("delta").mode("overwrite").save(delta_path)
        read_df = spark.read.format("delta").load(delta_path)
        read_count = read_df.count()
        assert read_count == 2, f"Expected 2 Delta rows after write, got {read_count}"

        updates_raw = spark.createDataFrame(
            [
                ("2105", "2026-11-01 10:15:00", 1500.0, 125.0, "2105_inv01_data.csv"),
                ("2105", "2026-11-01 10:30:00", 1600.0, 140.0, "2105_inv01_data.csv"),
            ],
            ["system_id", "raw_timestamp", "raw_ac_power", "raw_energy", "_file_name"],
        )
        updates_df = std_mod.standardize_pvdaq(updates_raw)
        dt = DeltaTable.forPath(spark, delta_path)
        (
            dt.alias("t")
            .merge(
                updates_df.alias("s"),
                "t.site_id = s.site_id AND t.equipment_id = s.equipment_id AND t.event_timestamp_utc = s.event_timestamp_utc",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        merged_df = spark.read.format("delta").load(delta_path)
        cnt = merged_df.count()
        assert cnt == 3, f"Expected 3 rows after Delta MERGE, got {cnt}"
        upd_rows = merged_df.filter("event_timestamp_utc = timestamp('2026-11-01 10:15:00')").collect()
        assert len(upd_rows) == 1, f"Expected 1 updated row, got {len(upd_rows)}"
        upd_kw = float(upd_rows[0]["ac_power_kw"])
        assert abs(upd_kw - 1500.0) < 1e-6, f"Expected updated 1500.0, got {upd_kw}"
        return f"spark={spark.version} count_after_merge={cnt} updated_kw={upd_kw}"
    finally:
        spark.stop()
        shutil.rmtree(tmp_dir, ignore_errors=True)


def run_native_glue_check() -> int:
    """Verify production Glue modules and Spark/Delta work under unmodified native Glue 4.0 Python (/usr/local/bin/python3)."""
    workspace = Path("/home/glue_user/workspace")
    if not workspace.exists():
        workspace = Path.cwd()
    os.chdir(workspace)
    sys.path.insert(0, str(workspace))

    if "/app_venv" in sys.executable or any("/app_venv" in p for p in sys.path):
        raise RuntimeError(f"--native-check must not run inside app_venv: exe={sys.executable}")

    print(f"=== NATIVE GLUE 4.0 RUNTIME PARITY CHECK exe={sys.executable} ===")
    delta_jars = _discover_delta_runtime()

    pkg_versions = {}
    for mod_name in ("boto3", "botocore", "yaml", "dateutil", "pyspark"):
        mod = importlib.import_module(mod_name)
        pkg_versions[mod_name] = getattr(mod, "__version__", "unknown")
    for opt_mod in ("pandas", "numpy", "requests"):
        try:
            m = importlib.import_module(opt_mod)
            pkg_versions[opt_mod] = getattr(m, "__version__", "unknown")
        except ImportError as exc:
            pkg_versions[opt_mod] = f"missing:{exc}"
    print("NATIVE_GLUE4_PACKAGES:", json.dumps(pkg_versions, sort_keys=True))

    import awsglue  # noqa: F401
    from awsglue.context import GlueContext  # noqa: F401
    print("NATIVE_AWSGLUE_IMPORT_OK path=", getattr(awsglue, "__file__", ""))

    for mod_name in PRODUCTION_GLUE_MODULES:
        mod = importlib.import_module(mod_name)
        if hasattr(mod, "HAS_PYSPARK") and not getattr(mod, "HAS_PYSPARK"):
            raise AssertionError(f"Expected HAS_PYSPARK=True in native Glue 4.0 for {mod_name}")
    print(f"NATIVE_GLUE4_MODULE_IMPORTS_OK count={len(PRODUCTION_GLUE_MODULES)}")

    res_summary = _exercise_real_spark_delta(delta_jars, "CodeBuildNativeGlue4Parity", check_dq=True)
    print(f"NATIVE_GLUE4_SPARK_DELTA_OK {res_summary}")
    return 0


def run_runtime_checks(junit_path: str) -> int:
    """Verify isolated app_venv + Glue 4.0 native parity, compileall, Delta MERGE, and full pytest suite."""
    workspace = Path("/home/glue_user/workspace")
    if not workspace.exists():
        workspace = Path.cwd()
    os.chdir(workspace)
    sys.path.insert(0, str(workspace))

    print(f"=== RUNTIME INFO cwd={workspace} exe={sys.executable} ===")
    print("python_version:", sys.version.replace("\n", " "))
    java_proc = subprocess.run(["java", "-version"], capture_output=True, text=True, check=False)
    print("java_version:", (java_proc.stderr or java_proc.stdout).strip())

    delta_jars = _discover_delta_runtime()

    import pyspark
    _assert_not_mocked("pyspark", pyspark)
    print("pyspark_version:", getattr(pyspark, "__version__", "unknown"), "path:", getattr(pyspark, "__file__", ""))

    try:
        import delta as delta_mod
        _assert_not_mocked("delta", delta_mod)
        print("delta_version:", getattr(delta_mod, "__version__", "unknown"), "path:", getattr(delta_mod, "__file__", ""))
    except ImportError as exc:
        print("DELTA_IMPORT_WARNING:", exc)

    for jar_dir in (Path("/home/glue_user/spark/jars"), Path("/opt/spark/jars")):
        if jar_dir.exists():
            print(f"delta_jars_in_{jar_dir}:", sorted(p.name for p in jar_dir.glob("*delta*")))

    pip_proc = subprocess.run([sys.executable, "-m", "pip", "check"], capture_output=True, text=True, check=False)
    print(f"APP_VENV_PIP_CHECK_EXIT={pip_proc.returncode}")
    if pip_proc.stdout.strip():
        print("APP_VENV_PIP_CHECK_STDOUT:\n" + pip_proc.stdout.strip())
    if pip_proc.stderr.strip():
        print("APP_VENV_PIP_CHECK_STDERR:\n" + pip_proc.stderr.strip())

    compile_proc = subprocess.run(
        [sys.executable, "-m", "compileall", "-q", "glue", "ingestion", "scripts"],
        capture_output=True,
        text=True,
        check=False,
    )
    print(f"COMPILEALL_EXIT={compile_proc.returncode}")
    if compile_proc.returncode != 0:
        print(compile_proc.stdout)
        print(compile_proc.stderr)

    spark_delta_ok = False
    try:
        res_summary = _exercise_real_spark_delta(delta_jars, "CodeBuildGlue4DeltaVerify", check_dq=True)
        print(f"REAL_SPARK_DELTA_OK {res_summary}")
        spark_delta_ok = True
    except Exception as exc:
        print("REAL_SPARK_DELTA_ERROR:", repr(exc))

    # Run native AWS Glue 4.0 compatibility check outside app_venv
    native_py = Path("/usr/local/bin/python3")
    native_rc = 1
    if native_py.exists():
        native_env = os.environ.copy()
        native_env.pop("VIRTUAL_ENV", None)
        path_parts = [p for p in native_env.get("PATH", "").split(":") if "/app_venv" not in p]
        native_env["PATH"] = ":".join(path_parts)
        native_env["PYSPARK_PYTHON"] = str(native_py)
        native_env["PYSPARK_DRIVER_PYTHON"] = str(native_py)
        native_proc = subprocess.run(
            [str(native_py), "scripts/verify_glue_docker_runtime.py", "--native-check"],
            env=native_env,
            check=False,
        )
        native_rc = native_proc.returncode
    else:
        print("NATIVE_GLUE4_CHECK_SKIPPED: /usr/local/bin/python3 not found")
    print(f"NATIVE_GLUE4_COMPAT_EXIT={native_rc}")

    pytest_cmd = [
        sys.executable,
        "-m",
        "pytest",
        "tests/unit",
        "tests/integration",
        "--ignore=tests/unit/test_lambda_packaging.py",
        "-o",
        "cache_dir=/tmp/pytest_cache",
        f"--junitxml={junit_path}",
        "-v",
        "--tb=short",
    ]
    pytest_proc = subprocess.run(pytest_cmd, check=False)
    print(f"CONTAINER_PYTEST_EXIT={pytest_proc.returncode}")
    if pip_proc.returncode != 0:
        return pip_proc.returncode
    if compile_proc.returncode != 0:
        return compile_proc.returncode
    if not spark_delta_ok:
        return 1
    if native_rc != 0:
        return native_rc
    if pytest_proc.returncode != 0:
        return pytest_proc.returncode
    return 0


def summarize_trivy(report_path: str, image_name: str, app_report_path: str | None = None) -> int:
    """Separate application-layer findings from upstream Glue 4.0 base-image findings."""
    app_fs_findings: list[tuple[str, str, str, str, str, str]] = []
    if app_report_path and Path(app_report_path).exists():
        app_doc = json.loads(Path(app_report_path).read_text(encoding="utf-8"))
        for res in app_doc.get("Results", []):
            target = str(res.get("Target") or "")
            rtype = str(res.get("Type") or "unknown")
            for v in res.get("Vulnerabilities") or []:
                app_fs_findings.append((
                    rtype,
                    v.get("Severity", "UNKNOWN"),
                    v.get("VulnerabilityID", ""),
                    v.get("PkgName", ""),
                    v.get("InstalledVersion", ""),
                    v.get("PkgPath") or target,
                ))

    doc = json.loads(Path(report_path).read_text(encoding="utf-8"))
    meta = doc.get("Metadata", {})
    print(f"TRIVY_IMAGE={image_name} OS={meta.get('OS')} ImageID={meta.get('ImageID')}")

    app_img_findings: list[tuple[str, str, str, str, str, str]] = []
    upstream_tot: Counter[tuple[str, str]] = Counter()
    upstream_fixable: Counter[tuple[str, str]] = Counter()
    upstream_samples: dict[str, list[tuple[str, str, str, str, str]]] = {}
    upstream_unfixed_pkgs: Counter[tuple[str, str, str]] = Counter()

    for res in doc.get("Results", []):
        target = str(res.get("Target") or "")
        cls = str(res.get("Class") or "")
        rtype = str(res.get("Type") or "unknown")
        vulns = res.get("Vulnerabilities") or []
        print(f"  RESULT Target={target} Class={cls} Type={rtype} HighCritCount={len(vulns)}")
        for v in vulns:
            sev = v.get("Severity", "UNKNOWN")
            pkg_path = str(v.get("PkgPath") or "")
            norm_path = pkg_path.lstrip("/")
            if norm_path.startswith("home/glue_user/app_venv") or norm_path.startswith("home/glue_user/workspace"):
                app_img_findings.append((
                    rtype,
                    sev,
                    v.get("VulnerabilityID", ""),
                    v.get("PkgName", ""),
                    v.get("InstalledVersion", ""),
                    pkg_path,
                ))
                continue

            upstream_tot[(rtype, sev)] += 1
            if v.get("FixedVersion"):
                upstream_fixable[(rtype, sev)] += 1
            else:
                upstream_unfixed_pkgs[(rtype, sev, v.get("PkgName", ""))] += 1
            bucket = upstream_samples.setdefault(rtype, [])
            limit = 40 if rtype == "python-pkg" else 15
            if len(bucket) < limit:
                bucket.append((
                    sev,
                    v.get("VulnerabilityID", ""),
                    v.get("PkgName", ""),
                    v.get("InstalledVersion", ""),
                    v.get("FixedVersion") or "UNFIXED",
                ))

    app_total = len(app_fs_findings) + len(app_img_findings)
    print(f"  APP_LAYER_SUMMARY: fs_high_crit={len(app_fs_findings)} image_path_high_crit={len(app_img_findings)}")
    for item in app_fs_findings + app_img_findings:
        print(f"    APP_CVE: type={item[0]} {item[1]} {item[2]} pkg={item[3]} inst={item[4]} path={item[5]}")

    upstream_total = sum(upstream_tot.values())
    print("  UPSTREAM_BASE_SUMMARY_ALL:", {f"{k[0]}:{k[1]}": v for k, v in sorted(upstream_tot.items())})
    print("  UPSTREAM_BASE_SUMMARY_FIXABLE:", {f"{k[0]}:{k[1]}": v for k, v in sorted(upstream_fixable.items())})
    print("  UPSTREAM_BASE_UNFIXED_COUNTS:", {f"{k[0]}:{k[1]}:{k[2]}": v for k, v in sorted(upstream_unfixed_pkgs.items())})
    for rtype, rows in sorted(upstream_samples.items()):
        print(f"  UPSTREAM_SAMPLE_CVES[{rtype}] (showing {len(rows)}):")
        for s in rows:
            print(f"    {s[0]} {s[1]} pkg={s[2]} inst={s[3]} fix={s[4]}")

    print(
        f"  TRIVY_SPLIT_RESULT app_layer_rc={0 if app_total == 0 else 1} "
        f"upstream_base_rc={0 if upstream_total == 0 else 2} "
        f"(app_layer_clean={app_total == 0}, upstream_base_cves={upstream_total})"
    )
    if app_total > 0:
        print(f"  TRIVY APPLICATION GATE FAILED: {app_total} application-layer vulnerabilities detected.")
        return 1
    print(f"  TRIVY APPLICATION GATE PASSED: 0 application-layer vulnerabilities. {upstream_total} upstream AWS vendor CVEs recorded.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Glue 4.0 Docker runtime & Trivy helper")
    parser.add_argument("--junit-xml", default=os.path.join(tempfile.gettempdir(), "junit.xml"))
    parser.add_argument("--native-check", action="store_true", help="Run unmodified Glue 4.0 base Python/Spark/Delta check")
    parser.add_argument("--summarize-trivy", nargs=2, metavar=("REPORT_JSON", "IMAGE_NAME"))
    parser.add_argument("--app-report", default=None, help="Optional trivy fs report for app_venv/workspace")
    args = parser.parse_args()
    if args.summarize_trivy:
        return summarize_trivy(args.summarize_trivy[0], args.summarize_trivy[1], args.app_report)
    if args.native_check:
        return run_native_glue_check()
    return run_runtime_checks(args.junit_xml)


if __name__ == "__main__":
    sys.exit(main())
