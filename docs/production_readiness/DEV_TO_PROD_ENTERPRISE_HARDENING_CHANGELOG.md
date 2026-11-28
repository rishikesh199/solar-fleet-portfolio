# Enterprise Hardening Change Log — DEV Parity, PROD Infrastructure & Cutover Reference

**Document ID:** `SFDP-ENTERPRISE-HARDENING-001`  
**Branch / Base Commit:** `remediation/master-remediation` (HEAD `525dd60`)  
**Target AWS Account & Region:** `<AWS_ACCOUNT_ID>` (`us-east-1`)  
**Baseline Status (`2026-11-10 13:55+05:30` IST, Sections 1–6):** NOT APPLIED — Local Repository Changes Only  
**Latest Live Cutover Status (`2026-11-11 00:46+05:30` IST, Sections 7–12):** **`DEPLOYED — REDSHIFT DISABLED — NOT EXECUTED`** (Option 2 scoped apply complete; Redshift bypassed; **0** PROD executions; **0** schedule changes; Gmail SNS **CONFIRMED**)  
**Current Live Validation Status (`2026-11-12 21:00+05:30` IST, Sections 15–22):** **`SFN RUN #3 SUCCEEDED — WEATHER SNAPSHOT 100% COMPLETE (216/216) — LOCAL 09/11/LINEAGE GUARDS PATCHED & TESTED (39 PASSED; NOT DEPLOYED / NOT EXECUTED) — JULY 2020 GOLD REPAIR PENDING APPROVAL — REDSHIFT BYPASSED — 0 ACTIVE RUNS`**  
**AWS Cleanup (Step 0) Status:** **DEFERRED / SKIPPED** (No buckets, objects, logs, lifecycle rules, or stacks modified)

---

## 1. Direct Clarification: Did These Changes Happen in DEV Code or PROD Code?

**Short Answer:** **Yes — PROD infrastructure (`infra/terraform/prod/`), PROD helper scripts, and the shared ETL/SQL codebase used by PROD were all updated directly.** At the same time, **DEV/reusable Terraform templates and CI/CD workflows were kept in 1:1 parity** so DEV does not drift behind PROD, and **nothing has been pushed to GitHub or applied to live AWS (neither PROD nor DEV) yet.**

Every change in Phases 1–5 falls into one of four clear scope tiers:

| Tier | Repository Location | Runs in PROD? | Runs in DEV? | Live AWS Updated Yet? | Why Changed? |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **1. PROD-Only Infrastructure & Bootstrap** | `infra/terraform/prod/*`<br>`infra/terraform/bootstrap/*`<br>`scripts/load_prod_redshift_from_published.py` | **Yes** (`environment = "prod"`, account `<AWS_ACCOUNT_ID>`) | **No** (PROD stack only) | **No** (`terraform apply` pending approval) | Fixes PROD Redshift workgroup, Glue IAM permissions, Step Functions orchestration, execution-level failure alerts, EventBridge scheduler coverage, OIDC deployer role, and S3+DynamoDB remote state bootstrap template. |
| **2. Shared Environment-Parameterized Runtime Code & SQL** | `glue/dq/*`, `glue/utils/*`, `glue/silver/05_silver_standardize.py`, `glue/gold/{09,10,11,12}_*.py`, `sql/redshift/load_from_s3.sql` | **Yes** (when packaged & staged to `solar-fleet-data-prod-213d3bb7/scripts/glue/`) | **Yes** (same scripts accept `--environment dev`) | **No** (S3 script upload / bundle rebuild pending) | Single shared codebase parameterized by `--environment`, `--data_lake_bucket`, `--redshift_database`, `--redshift_workgroup`. PROD and DEV execute the exact same Python/SQL logic with environment-specific arguments. |
| **3. DEV-Defaulted Root Infrastructure, Reusable Modules & Reference ASL** | `infra/terraform/modules/{step_functions/main.tf,iam/oidc.tf}`<br>`orchestration/step_functions/solar_fleet_pipeline.asl.json` | **Indirectly** (if root module instantiated with `environment = "prod"`) | **Yes** (`infra/terraform/variables.tf` defaults `environment = "dev"`, ASL uses `-dev` names) | **No** (no DEV `terraform apply` executed) | Keeps reusable modules, DEV root stack (`infra/terraform/main.tf`), and reference ASL JSON synchronized with PROD orchestration and OIDC security rules, and maintains compatibility with `tests/unit/test_dq_gate_and_dag.py`. |
| **4. CI/CD Workflows & Local Test Suite** | `.github/workflows/{ci.yml,cd.yml}`<br>`tests/unit/test_phase1..5*.py` | **Yes** (`cd.yml` defaults `TARGET_ENV = "prod"` on push to `main`) | **Yes** (`workflow_dispatch` supports `prod` or `dev`; tests run offline) | **No** (no GitHub push / CD run) | Enforces blocking Trivy CRITICAL/HIGH scans, container compilation, multi-directory Terraform validation, safe OIDC CD rollouts, and 31 new offline unit/acceptance tests. |

> **Important Working Tree Note:** Branch `remediation/master-remediation` (`HEAD = 525dd60`) already contained pre-session uncommitted edits and untracked files (benchmarks, scripts, docs, and older build zips) before Phases 1–5 began. Only the files listed in Section 3 constitute the Phases 1–5 Enterprise Hardening scope, and packaged deployment bundles (`dist/lambda_bundle.zip`, `dist/glue_package.zip`) must be rebuilt from current Python sources before uploading to S3/Lambda.

---

## 2. Executive Summary: Before vs. After Architecture

| Area | Before Phases 1–5 (Baseline State) | After Phases 1–5 (Prepared Local Code) | Target Reliability / Correctness Fix |
| :--- | :--- | :--- | :--- |
| **Data Quality (Phase 1)** | Only `pvdaq` ran inside Step Functions `RunDataQuality`; `dq_runner.py` executed `1 + 2*N` full `.count()` passes per rule; NASA/NSRDB/EIA had incomplete Silver rules or schema-mismatched rules. | Single-pass `df.agg(...)` evaluator in `glue/dq/dq_runner.py` + applicability filter (`filter_applicable_rules`) across all **5 sources** (`pvdaq`, `nsrdb`, `nasa_power`, `eia`, `eia_retail`); Step Functions `RunMultiSourceDataQuality` Parallel branch runs before `RunDataQuality` & Gold. | Blocks corrupt NSRDB, NASA POWER, EIA 923/861M, or PVDAQ batches before Gold/Redshift publish while cutting Spark DQ table scans to 1 aggregation pass. |
| **Redshift Automation (Phase 2)** | PROD `secrets.tf` pointed to deleted `"default-workgroup"`; `glue_role` lacked `redshift-data:*` & `GetCredentials`; Step Functions stopped after S3 publish or skipped automated transactional load; manual load script used unbounded `while True:` polling; `PostValidation` was a `Pass` node and `PublishSuccess` succeeded unconditionally. | Transactional `TEMP TABLE` staging load + `DELETE`/`INSERT` swap + serving validation (`load_and_validate_published_tables`), bounded `describe_statement` polling (`max_polls=120`, `timeout_seconds=300.0`, `cancel_statement` on timeout), workgroup resolved to `solar-fleet-prod`, `PostValidation` `Choice` gating `NotifySuccess` vs `FailureAlert`. | Eliminates manual warehouse loading gaps, prevents infinite Data API waits, rejects empty/duplicate tables or Maui Site `2105` non-null `performance_ratio`, and prevents false-success SNS alerts. |
| **Orchestration Fault Tolerance & Monitoring (Phase 3)** | Step Functions lacked uniform `Retry`/`Catch` across several stages; execution-level `TIMEOUT`/`ABORTED`/`FAILED` state-machine events were not wired via EventBridge to SNS; SNS topic policy & KMS CMK policy lacked EventBridge/CloudWatch publish permissions. | Added exponential-backoff `Retry` (`States.TaskFailed`, `Glue.ConcurrentRunsExceededException`) and `Catch States.ALL -> FailureAlert -> PipelineFailure` across all processing stages; added EventBridge rule `sfn_execution_failure` (with SQS DLQ) + SNS/KMS resource policies. | Catches both task failures and outer Step Functions timeouts/aborts automatically and routes structured failure notifications to SNS. |
| **OIDC, Remote State & CI/CD (Phase 4)** | PROD had only local `terraform.tfstate` (no remote S3+KMS+DynamoDB backend template); `infra/terraform/modules/iam/oidc.tf` did not exist and PROD had no `oidc.tf`; live `api-preflight-prod` scheduler existed outside TF; CI Trivy scan was incomplete/non-blocking across TF stacks; CD lacked concurrency lock & Lambda readiness wait. | Added `infra/terraform/bootstrap/` (KMS-encrypted, versioned, TLS-only S3 bucket + PITR DynamoDB lock table) and `prod/backend.hcl.example`; added hardened `oidc.tf` (disabled by default with `github_repository = null`, non-wildcard regex + lifecycle `precondition`); codified `api_preflight`; tightened `ci.yml` & `cd.yml`. | Prepares zero-static-key GitHub OIDC auth without guessing any repository slug, adds locking/versioned remote state path, and gates deployments behind blocking IaC/secret/container checks. |
| **Spark Tuning, Incremental Lookback & Concurrency (Phase 5)** | Glue 05/09/10/11 did not apply unified AQE runtime tuning; blind broadcasts risked driver OOM if lookup tables grew; unpadded incremental windows risked midnight `lag()` breaks; `11_gold_daily_metrics.py` multi-day backfills needed safe Delta `MERGE` without `replaceWhere` partition-overwrite traps. | Added `glue/utils/spark_optimization.py` (`apply_aqe_runtime_config`, `conditional_broadcast`, `compute_lookback_window`, `compute_window_lag_with_boundary_seed`, `acquire_same_date_run_lock`); wired AQE, `boundary_pad_days=1` lag continuity, size-checked broadcasts, and Delta `MERGE` partition pruning across 05/09/10/11; added 5 acceptance + same-date concurrency tests. | Preserves correctness across late arrivals & midnight rollovers, accelerates joins safely with AQE, prevents concurrent same-date overwrites, and keeps parallel distinct dates non-blocking. |

---

## 3. Complete Inventory of Files Changed (Phases 1–5)

| File Path | Action | Scope Tier | Phase(s) | Summary of Change |
| :--- | :---: | :--- | :---: | :--- |
| `glue/dq/dq_rules.py` | Modified | Shared Runtime (DEV & PROD) | 1 | Added `required_columns`/`description` to `DataQualityRule`, complete Bronze/Silver catalogs for all 5 sources, `filter_applicable_rules()`, `get_applicable_dq_rules()`, `build_single_pass_rule_specs()`, `summarize_single_pass_agg_result()`, and `evaluate_records_single_pass()`. |
| `glue/dq/dq_runner.py` | Modified | Shared Runtime (DEV & PROD) | 1 | Added `evaluate_spark_dataframe_single_pass()` consolidating metrics into one `df.agg(...)` call and single-pass `F.concat_ws` quarantine failure labeling. |
| `glue/utils/redshift_loader.py` | Created | Shared Runtime (DEV & PROD) | 2 | Added `TABLE_GRAIN_SPECS`, `resolve_workgroup_name()`, bounded `poll_statement_until_done()`, `execute_statement_bounded()`, `build_staging_load_sql()`, `validate_redshift_serving_state()`, and `load_and_validate_published_tables()`. |
| `glue/gold/12_publish_redshift.py` | Modified | Shared Runtime (DEV & PROD) | 2 | Added `resolve_secret_arn()`, `_secret_has_real_credentials()`, `execute_redshift_load_and_validate()`, `--redshift_workgroup`, and `--skip_redshift_load`. |
| `scripts/load_prod_redshift_from_published.py` | Modified | PROD Helper Script | 2 | Replaced hardcoded `"default-workgroup"` with `resolve_workgroup_name("prod")` and replaced unbounded `while True:` polling with `execute_statement_bounded()`. |
| `sql/redshift/load_from_s3.sql` | Modified | Shared SQL (DEV & PROD schema) | 2 | Added transactional `TEMP TABLE` staging load + `DELETE`/`INSERT` swap for `fact_utility_rates_monthly` (zero `TRUNCATE`). |
| `glue/utils/spark_optimization.py` | Created | Shared Runtime (DEV & PROD) | 5 | Added `apply_aqe_runtime_config()`, `should_broadcast_dataframe()`, `conditional_broadcast()`, `compute_lookback_window()`, `build_partition_merge_predicate()`, `compute_window_lag_with_boundary_seed()`, `measure_optimization_telemetry()`, `acquire_same_date_run_lock()`. |
| `glue/silver/05_silver_standardize.py` | Modified | Shared Runtime (DEV & PROD) | 5 | Wired `apply_aqe_runtime_config()`, incremental `--lookback_days` with `boundary_pad_days=1` lag seed protection, and `year IN (...)` Delta `MERGE` pruning. |
| `glue/gold/09_gold_generation.py` | Modified | Shared Runtime (DEV & PROD) | 5 | Wired `apply_aqe_runtime_config()`, `conditional_broadcast()` on `dim_site`/`dim_equipment`, and `lookback_days` Delta `MERGE` partition pruning on `fact_generation_interval` & `fact_weather_hourly`. |
| `glue/gold/10_gold_energy_loss.py` | Modified | Shared Runtime (DEV & PROD) | 5 | Wired `apply_aqe_runtime_config()`, `conditional_broadcast()` on `dim_site`, and multi-day `lookback_days` `date_key` Delta `MERGE` support. |
| `glue/gold/11_gold_daily_metrics.py` | Modified | Shared Runtime (DEV & PROD) | 5 | Wired `apply_aqe_runtime_config()`, `conditional_broadcast()` on `weather_daily`/`dim_site`, and `lookback_days` Delta `MERGE` support. |
| `infra/terraform/prod/secrets.tf` | Modified | PROD-Only TF | 2 | Changed Redshift secret metadata `workgroup` from `"default-workgroup"` to `"${var.project_name}-${var.environment}"` (`"solar-fleet-prod"`). |
| `infra/terraform/prod/iam.tf` | Modified | PROD-Only TF | 2 | Granted `glue_role` `secretsmanager:DescribeSecret`, `redshift-data:{ExecuteStatement,DescribeStatement,GetStatementResult,CancelStatement}`, and `redshift-serverless:GetCredentials`. |
| `infra/terraform/prod/nsrdb_annual.tf` | Modified | PROD-Only TF | 2 | Added `--redshift_database`, `--redshift_workgroup`, and transient `Retry` to `PublishRedshift` in `annual_nsrdb` SFN. |
| `infra/terraform/prod/step_functions.tf` | Modified | PROD-Only TF | 1, 2, 3 | Added `RunMultiSourceDataQuality` parallel DQ gates (`DQSilverNSRDB`, `DQSilverNASAPower`, `DQSilverEIAGeneration`, `DQSilverEIARetail`), `RedshiftLoad` args/retry, `PostValidation` `Choice` state, `NotifySuccess`, `FailureAlert`, and uniform `Retry`/`Catch` across pipeline states. |
| `infra/terraform/prod/eventbridge.tf` | Modified | PROD-Only TF | 3 | Added `aws_cloudwatch_event_rule.sfn_execution_failure` (`FAILED`, `TIMED_OUT`, `ABORTED` for `pipeline`, `annual_nsrdb`, `maintenance`) + `aws_cloudwatch_event_target.sfn_execution_failure_sns` with DLQ. |
| `infra/terraform/prod/sns.tf` | Modified | PROD-Only TF | 3 | Added `aws_sns_topic_policy.alerts_policy` permitting `events.amazonaws.com` and `cloudwatch.amazonaws.com` `sns:Publish` with `aws:SourceAccount` condition. |
| `infra/terraform/prod/kms.tf` | Modified | PROD-Only TF | 3 | Added `AllowEventBridgeAndCloudWatchSNS` CMK policy statement (`kms:Decrypt`, `kms:GenerateDataKey*`). |
| `infra/terraform/prod/eventbridge_scheduler.tf` | Modified | PROD-Only TF | 4 | Codified live 4th schedule `aws_scheduler_schedule.api_preflight` (`at(2026-12-30T06:00:00)` `Asia/Kolkata`, invoking `config-validator`). |
| `infra/terraform/prod/oidc.tf` | Created | PROD-Only TF | 4 | Added disabled-by-default (`enable_github_oidc = false`, `github_repository = null`) GitHub OIDC provider & deployer IAM role with strict `owner/repo` regex & `StringEquals` `sub` trust conditions. |
| `infra/terraform/prod/backend.hcl.example` | Created | PROD-Only TF | 4 | Added reviewed S3 remote state + DynamoDB lock backend configuration template (`solar-fleet-tfstate-<AWS_ACCOUNT_ID>`, `prod/terraform.tfstate`). |
| `infra/terraform/bootstrap/main.tf`<br>`infra/terraform/bootstrap/.terraform.lock.hcl` | Created | Account-Wide TF Bootstrap | 4 | Added KMS-encrypted, versioned, TLS-enforced S3 state bucket + PITR DynamoDB `LockID` table (`solar-fleet-terraform-locks`) + offline-initialized provider lockfile. |
| `infra/terraform/modules/step_functions/main.tf` | Modified | DEV-Defaulted Module TF | 1, 2, 3 | Synchronized module ASL with `RunMultiSourceDataQuality`, `RedshiftLoad`, `PostValidation` Choice, `NotifySuccess`, `FailureAlert`, and uniform `Retry`/`Catch`. |
| `infra/terraform/modules/iam/oidc.tf` | Created | DEV-Defaulted Module TF | 4 | Synchronized parameterized GitHub OIDC provider/role/policy template with strict non-wildcard `owner/repo` validation. |
| `orchestration/step_functions/solar_fleet_pipeline.asl.json` | Modified | DEV Reference ASL | 1, 2, 3 | Synchronized standalone `-dev` reference ASL with `RunMultiSourceDataQuality`, `PostValidation`, `NotifySuccess`, `FailureAlert`, and uniform `Retry`/`Catch`. |
| `.github/workflows/ci.yml` | Modified | Repo CI Pipeline | 4 | Upgraded `aquasecurity/trivy-action@0.28.0` to blocking `exit-code: '1'` (`CRITICAL,HIGH`), added ASL JSON syntax check, added `docker-container-tests`, and expanded Terraform lint/validate matrix (`infra/terraform`, `infra/terraform/prod`, `infra/terraform/bootstrap`). |
| `.github/workflows/cd.yml` | Created | Repo CD Pipeline | 4 | Added GitHub OIDC deployment workflow (`prod` default on push to `main`, manual `prod`/`dev` dispatch, concurrency group lock, S3 bucket lookup guard, `aws lambda wait function-updated`, post-deploy `config-validator` smoke check). |
| `tests/unit/test_phase1_multi_source_dq.py`<br>`tests/unit/test_phase2_redshift_load.py`<br>`tests/unit/test_phase3_sfn_monitoring.py`<br>`tests/unit/test_phase4_oidc_backend_ci.py`<br>`tests/unit/test_phase5_incremental_and_acceptance.py` | Created | Offline Test Suite | 1–5 | Added 31 deterministic unit, failure/timeout simulation, IaC policy/ASL validation, concurrency lock, and 5 enterprise acceptance tests. |

---

## 4. Phase-by-Phase Technical Change Log

### Phase 1 — Multi-Source Data Quality Gates & Single-Pass Evaluation
1. **Rule Catalog & Schema-Aware Filtering (`glue/dq/dq_rules.py`)**
   - Extended `DataQualityRule` dataclass (`L6-L12`) with `required_columns: Tuple[str, ...] = ()` and `description: str = ""`.
   - Normalized source/table aliases via `_normalize_dq_source(source, table_name)` (`L15-L29`) so EIA Form 923 (`eia_generation`) and EIA Form 861M (`eia_retail_rates` / `eia_retail_sales`) never collide.
   - Added complete Bronze & Silver rule catalogs covering all five datasets (`pvdaq`, `nsrdb`, `nasa_power`, `eia`, `eia_retail`).
   - Added `filter_applicable_rules()` (`L395-L406`) and `get_applicable_dq_rules()` (`L429-L436`) so rules requiring absent columns (for example `event_timestamp_utc` on monthly-grain `eia_retail_rates` or site-specific Bronze PVDAQ schemas) are excluded cleanly instead of causing false SQL errors.
   - Added `build_single_pass_rule_specs()` (`L439-L449`), `summarize_single_pass_agg_result()` (`L452-L488`), and an offline SQLite `:memory:` single-pass evaluator `evaluate_records_single_pass()` (`L491-L597`).

2. **Single-Pass PySpark DQ Runner (`glue/dq/dq_runner.py`)**
   - Added `DataQualityCriticalFailureError` (`L26-L28`) and `evaluate_spark_dataframe_single_pass()` (`L128-L211`).
   - Consolidates total row count (`__total_rows__`) and all rule violation sums (`__fail_<idx>__`) into **one `df.agg(...)` action**, replacing the old `1 + 2*N` per-rule `.count()` pattern, and annotates quarantined records with semicolon-joined `_dq_failed_rules` via a single `F.concat_ws("; ", ...)` pass.
   - Refactored `main()` (`L31-L125`) to call `evaluate_spark_dataframe_single_pass()` and raise `DataQualityCriticalFailureError` if any `Error`-severity rule fails.

3. **Orchestration Wiring Before Gold (`step_functions.tf`, `modules/step_functions/main.tf`, `solar_fleet_pipeline.asl.json`)**
   - Chained `SilverEnrich -> RunMultiSourceDataQuality -> RunDataQuality -> GoldDimensions`.
   - `RunMultiSourceDataQuality` is a Step Functions `Parallel` state launching four concurrent DQ checks against `solar-fleet-dq-runner-${environment}` (`DQSilverNSRDB`, `DQSilverNASAPower`, `DQSilverEIAGeneration`, `DQSilverEIARetail`) while preserving the existing `RunDataQuality` (`pvdaq` `silver/pv_measurements`) Task state expected by downstream tests (`test_dq_gate_and_dag.py`).

4. **Verification Tests (`tests/unit/test_phase1_multi_source_dq.py`, 8 tests)**
   - Verifies Bronze/Silver coverage across all 5 sources, exclusion of timestamp checks on monthly EIA grain, Bronze PVDAQ timestamp filtering, clean batch pass, corrupt batch failure blocking, warning-only vs. empty dataset behavior, single `.agg()` call enforcement via mock Spark DataFrame, and Step Functions DAG wiring across ASL, module TF, and PROD TF.

---

### Phase 2 — Automated Redshift Staging Load, Bounded Polling & Validation
1. **Shared Transactional Loader & Validator (`glue/utils/redshift_loader.py`)**
   - Defines explicit error taxonomy: `RedshiftLoadError`, `RedshiftStatementError`, `RedshiftPollingTimeoutError`, `RedshiftValidationError`.
   - Encodes canonical table grains for all 15 dimensions, bridge, and fact tables in `TABLE_GRAIN_SPECS` (`L34-L72`), plus `DEFAULT_SERVING_VIEWS` (`L74-L80`).
   - `resolve_workgroup_name()` (`L83-L98`) rejects stale `"default-workgroup"` strings and resolves `prod` $\to$ `"solar-fleet-prod"` (`f"solar-fleet-{env_norm}"` otherwise).
   - `poll_statement_until_done()` (`L101-L149`) and `execute_statement_bounded()` (`L152-L196`) enforce hard bounds on both iteration count (`max_polls=120`, `poll_interval_seconds=2.0`) and wall-clock duration (`timeout_seconds=300.0`), issuing best-effort `cancel_statement(Id=statement_id)` before raising `RedshiftPollingTimeoutError`.
   - `build_staging_load_sql()` (`L210-L260`) generates `CREATE TEMP TABLE staging_<tbl> (LIKE solar_analytics.<tbl>)`, `COPY ... MANIFEST`, and `BEGIN TRANSACTION; DELETE ... USING ...; INSERT INTO ...; END TRANSACTION; DROP TABLE ...;` with **zero `TRUNCATE`**.
   - `validate_redshift_serving_state()` (`L263-L353`) fails closed (`RedshiftValidationError`) if any required serving table is empty (`< min_rows`), has duplicate natural/grain keys (`HAVING COUNT(*) > 1`), fails serving view compilation (`SELECT COUNT(*) FROM solar_analytics.<view>`), or violates the Maui Site `2105` pyranometer invariant (`performance_ratio IS NOT NULL` rows `> 0`).
   - `load_and_validate_published_tables()` (`L356-L429`) orchestrates sequential staging loads and post-load validation across all published tables.

2. **Glue Publish Integration & SQL/Helper Script Updates**
   - `glue/gold/12_publish_redshift.py`: added optional `--redshift_workgroup` and `--skip_redshift_load` handling, `resolve_secret_arn()` (`L224-L228`), `_secret_has_real_credentials()` (`L231-L239`, falling back to IAM workgroup auth when Terraform placeholder secret markers `"PLACEHOLDER"` or `"PENDING_PROMOTION"` are still present), and `execute_redshift_load_and_validate()` (`L242-L279`).
   - `sql/redshift/load_from_s3.sql` (`L226-L246`): added staging swap block for `solar_analytics.fact_utility_rates_monthly` (`state_code`, `year_month`, `sector_id`).
   - `scripts/load_prod_redshift_from_published.py`: switched `WORKGROUP` to `resolve_workgroup_name("prod")` (`"solar-fleet-prod"`) and routed SQL execution/queries through `execute_statement_bounded()`. *Known caveat retained from pre-existing script (`L22`): manual script constant `SECRET_ARN` references `solar-fleet/redshift-credentials-dev-7DlsKj`; automated Step Functions runs should use Glue job `12_publish_redshift` with IAM/PROD secret resolution.*

3. **PROD & Module Infrastructure Wiring**
   - `infra/terraform/prod/secrets.tf` (`L51`): updated `workgroup` metadata in `redshift_creds_val` from `"default-workgroup"` to `"${var.project_name}-${var.environment}"`.
   - `infra/terraform/prod/iam.tf` (`L57-L87`): added `secretsmanager:DescribeSecret`, `ProdRedshiftDataApiOnly` (`ExecuteStatement`, `DescribeStatement`, `GetStatementResult`, `CancelStatement`), and `ProdRedshiftWorkgroupCredentials` (`redshift-serverless:GetCredentials`) to `glue_role`.
   - `infra/terraform/prod/nsrdb_annual.tf` (`L154-L182`): added `--redshift_database`, `--redshift_workgroup`, and transient `Retry` to `PublishRedshift`.
   - `step_functions.tf` & `solar_fleet_pipeline.asl.json`: updated `RedshiftLoad` arguments + retry/catch and converted `PostValidation` into a `Choice` state gating `$.redshift_load_result.JobRunState == "SUCCEEDED"` $\to$ `NotifySuccess` (SNS) $\to$ `PublishSuccess`, defaulting all other paths $\to$ `FailureAlert`.

4. **Verification Tests (`tests/unit/test_phase2_redshift_load.py`, 9 tests)**
   - Covers `default-workgroup` rejection, zero-`TRUNCATE` staging SQL generation, transient `RUNNING` $\to$ `FINISHED` polling, `FAILED`/`ABORTED` exception raising, timeout on `max_polls` (verifying `cancel_statement`), timeout on wall-clock deadline, post-load empty/duplicate/Maui-PR failure detection, placeholder secret IAM fallback in `12_publish_redshift.py`, and `PostValidation` Choice routing in SFN definitions.

---

### Phase 3 — Step Functions Fault Tolerance, SNS Alerts & Execution Monitoring
1. **State Machine Retry & Catch Hardening (`prod/step_functions.tf`, `modules/step_functions/main.tf`, `solar_fleet_pipeline.asl.json`)**
   - Added transient `Retry` policies (`ErrorEquals = ["States.TaskFailed", "Glue.ConcurrentRunsExceededException"]` on Glue states and `Lambda.ServiceException` / `AWSLambdaException` / `SdkClientException` on Lambda states) plus `Catch States.ALL -> FailureAlert -> PipelineFailure` across `ValidateConfig`, ingestion branches, bronze branches, `SilverStandardize`, `SilverDeduplicate`, `SilverEnrich`, `GoldDimensions`, `GoldGeneration`, `GoldDependentFacts`, and `RedshiftLoad`.

2. **Execution-Level Monitoring (`prod/eventbridge.tf`, `prod/sns.tf`, `prod/kms.tf`)**
   - `infra/terraform/prod/eventbridge.tf` (`L64-L120`): added `aws_cloudwatch_event_rule.sfn_execution_failure` matching `Step Functions Execution Status Change` for `["FAILED", "TIMED_OUT", "ABORTED"]` across `pipeline`, `annual_nsrdb`, and `maintenance` state machines, targeting `aws_sns_topic.alerts` with `retry_policy`, `eventbridge_dlq`, and `input_transformer`.
   - `infra/terraform/prod/sns.tf` (`L28-L53`) & `infra/terraform/prod/kms.tf` (`L40-L58`): authorized `events.amazonaws.com` and `cloudwatch.amazonaws.com` (constrained by `aws:SourceAccount`) to publish to the KMS-encrypted SNS `alerts` topic (`sns:Publish`, `kms:Decrypt`, `kms:GenerateDataKey*`).

3. **Verification Tests (`tests/unit/test_phase3_sfn_monitoring.py`, 3 tests)**
   - Audits all processing states in `solar_fleet_pipeline.asl.json`, checks PROD and module Step Functions TF files for `Retry`/`Catch`/`FailureAlert`, and verifies EventBridge `sfn_execution_failure` rule + SNS/KMS policies.

---

### Phase 4 — GitHub OIDC Hardening, Terraform Remote State & CI/CD Gates
1. **GitHub OIDC Without Unverified Repo Assumptions (`infra/terraform/prod/oidc.tf`, `infra/terraform/modules/iam/oidc.tf`)**
   - `git config --list` / workspace inspection confirmed **no GitHub `origin` remote or `owner/repo` string is configured locally**, so OIDC defaults strictly to `enable_github_oidc = false` and `github_repository = null`.
   - Both `prod/oidc.tf` and `modules/iam/oidc.tf` enforce regex validation rejecting wildcards (`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`), lifecycle `precondition`, optional existing-provider lookup (`create_oidc_provider`), strict `StringEquals` trust policy (`repo:<owner/repo>:ref:refs/heads/main` and `environment:production`), and least-privilege policies for S3 bucket discovery (`s3:ListAllMyBuckets`), `/scripts/*` uploads, CMK KMS, and environment-scoped Lambda deploys/preflight invocation.

2. **Terraform Remote State Bootstrap & Locking (`infra/terraform/bootstrap/main.tf`, `infra/terraform/prod/backend.hcl.example`)**
   - `bootstrap/main.tf` defines `aws_kms_key.tfstate` (rotation enabled), `aws_s3_bucket.tfstate` (`solar-fleet-tfstate-<AWS_ACCOUNT_ID>`, `prevent_destroy = true`, versioning enabled, SSE-KMS, Public Access Block, TLS-only `DenyInsecureTransport` bucket policy), and `aws_dynamodb_table.tflock` (`solar-fleet-terraform-locks`, `PAY_PER_REQUEST`, hash key `LockID`, PITR enabled, KMS SSE).
   - Generated signed provider lockfile `infra/terraform/bootstrap/.terraform.lock.hcl` (`terraform init -backend=false`).
   - Added `infra/terraform/prod/backend.hcl.example` documented for Terraform `>= 1.5.0` (verified locally with Terraform `1.9.8`) using `dynamodb_table` locking before state migration.

3. **EventBridge Scheduler Drift Codification (`infra/terraform/prod/eventbridge_scheduler.tf`)**
   - Codified the fourth live EventBridge schedule `aws_scheduler_schedule.api_preflight` (`solar-fleet-api-preflight-prod`, `at(2026-12-30T06:00:00)` `Asia/Kolkata`, targeting `config-validator`), matching `SS-03` screenshot evidence and requiring `terraform import` before applying.

4. **CI & CD Pipeline Hardening (`.github/workflows/ci.yml`, `.github/workflows/cd.yml`)**
   - `.github/workflows/ci.yml`: pins `aquasecurity/trivy-action@0.28.0` with blocking `exit-code: '1'` (`CRITICAL,HIGH`), validates `solar_fleet_pipeline.asl.json` syntax, adds `docker-container-tests` (`Dockerfile.glue` build + `compileall`), and runs `terraform fmt -check -recursive`, `init -backend=false`, and `validate` across `[infra/terraform, infra/terraform/prod, infra/terraform/bootstrap]`.
   - `.github/workflows/cd.yml`: deploys via `aws-actions/configure-aws-credentials@v4` OIDC (`TARGET_ENV` defaulting to `prod` on `main`, optional `dev` via `workflow_dispatch`), adds per-environment `concurrency`, fails if target S3 bucket lookup returns empty/`None`, waits via `aws lambda wait function-updated`, and runs a non-mutating `config-validator` `api_preflight` smoke check requiring `"status": "ALL_PASSED"`.

5. **Verification Tests (`tests/unit/test_phase4_oidc_backend_ci.py`, 4 tests)**
   - Checks OIDC non-wildcard/null guards, remote state encryption/TLS/lock configurations, all 4 schedules in `eventbridge_scheduler.tf`, and blocking CI/CD workflow gates.

---

### Phase 5 — Incremental Lookback, AQE & Size-Checked Broadcast Tuning, Concurrency & Acceptance Tests
1. **Shared Spark Optimization & Concurrency Utility (`glue/utils/spark_optimization.py`)**
   - `apply_aqe_runtime_config()` (`L12-L33`): enables `spark.sql.adaptive.enabled`, `coalescePartitions.enabled`, `skewJoin.enabled`, `localShuffleReader.enabled`, and `autoBroadcastJoinThreshold` (`64 MB` default).
   - `should_broadcast_dataframe()` (`L36-L64`) & `conditional_broadcast()` (`L67-L84`): checks Catalyst stats size or bounded `.limit(threshold_rows + 1).count()` (`50,000` rows / `64 MB` cap) before applying `F.broadcast()` so unexpected lookup growth cannot trigger driver OOM.
   - `compute_lookback_window()` (`L94-L127`): calculates `[target_start_utc, target_end_exclusive_utc)`, `[seed_start_utc, target_end_exclusive_utc)` (`boundary_pad_days=1`), `target_date_keys`, and `target_years`.
   - `compute_window_lag_with_boundary_seed()` (`L147-L201`): reference `lag()` computation reading `boundary_pad_days=1` prior seed day so midnight continuity (`23:45` $\to$ `00:00`) computes valid `delta_hours` and `meter_delta` while emitting only the target window.
   - `build_partition_merge_predicate()` (`L130-L144`): generates partition-pruned Delta `MERGE` predicates (`target.<col> IN (...)`) to replace unsafe partition overwrites (`replaceWhere`).
   - `measure_optimization_telemetry()` (`L204-L230`) & `acquire_same_date_run_lock()` (`L234-L251`): computes exact before/after % reductions and enforces fail-fast distributed DynamoDB locking keyed on `run_date#{environment}#{run_date}#{scope_name}`.

2. **ETL Pipeline Wiring (`05_silver_standardize.py`, `09_gold_generation.py`, `10_gold_energy_loss.py`, `11_gold_daily_metrics.py`)**
   - All four Glue ETL jobs initialize `apply_aqe_runtime_config(spark)` and support `--execution_mode incremental` / `--lookback_days` (`default 3` when incremental).
   - `05_silver_standardize.py`: reads `boundary_pad_days=1` seed window before PVDAQ `lag()` calculation, trims output back to `[target_start_utc, target_end_exclusive_utc)`, and prunes Delta `MERGE` using `target.year IN (...)`.
   - `09_gold_generation.py`: replaces blind lookup broadcasts with `conditional_broadcast()` (`dim_site`, `dim_equipment`) and applies `lookback_days` partition-pruned Delta `MERGE` on `fact_generation_interval` & `fact_weather_hourly`.
   - `10_gold_energy_loss.py` & `11_gold_daily_metrics.py`: apply `conditional_broadcast()` (`dim_site`, `weather_daily`) and use `target_date_keys` partition-pruned Delta `MERGE` for multi-day backfills without `replaceWhere`.

3. **Acceptance & Concurrency Tests (`tests/unit/test_phase5_incremental_and_acceptance.py`, 7 tests)**
   - Covers AQE + size-checked broadcast threshold rejection/acceptance + all 5 enterprise acceptance criteria (duplicate rerun invariance, multi-source DQ publish block, Redshift failure/timeout blocking false success, late-arrival lookback midnight `lag()` continuity, before/after telemetry & ETL wiring check) + concurrent same-date `LockAcquisitionError` exclusion alongside non-blocking parallel runs for distinct dates (`2026-11-01` vs `2026-11-02`).

---

## 5. Local Verification Status & Honest Test Scope

All syntax, workflow, Terraform validation, and Python unit/acceptance checks are executed locally against the repository:

- **Python Test Suite:** `.venv\Scripts\python.exe -m pytest tests -q --tb=short` — **250 passed** (including all **219** pre-existing unit/integration/contract tests plus all **31** new Phase 1–5 tests across `test_phase1..5*.py`).
- **Python Compilation:** `.venv\Scripts\python.exe -m compileall -q glue ingestion scripts` — **Passed (exit 0)**.
- **Step Functions ASL JSON:** `python -c "import json; json.load(open('orchestration/step_functions/solar_fleet_pipeline.asl.json', encoding='utf-8'))"` — **Valid JSON**.
- **Terraform Format & Static Validation (`terraform 1.9.8`):**
  - `infra/terraform`: `fmt -check -recursive` + `init -backend=false` + `validate` $\to$ **Valid**.
  - `infra/terraform/prod`: `fmt -check -recursive` + `init -backend=false` + `validate` $\to$ **Valid**.
  - `infra/terraform/bootstrap`: `fmt -check -recursive` + `init -backend=false` + `validate` $\to$ **Valid**.

> **Honest Verification Scope Boundaries:** Local Windows `pytest` tests validate pure-Python DQ rules/aggregations, bounded Redshift Data API polling/validation logic (via mocked `redshift-data` client), AST/regex contracts, Terraform/ASL structure, and mock DynamoDB lease contention. Live Spark JVM execution inside AWS Glue 4.0 / `Dockerfile.glue`, live AWS `terraform plan`/`apply`, and live Redshift Serverless SQL execution against `solar-fleet-prod` have **not** been executed in this phase and remain gated pending separate rollout approvals.

---

## 6. Pending Cutover & Approval Checklist (No Mutations Executed Yet)

Each step below changes live AWS state or remote Git state and **requires explicit approval before execution**:

1. **Confirm GitHub Repository & Remote (`Phase 4 Gate`):**
   - Provide verified `owner/repo` string and configure `git remote add origin ...` so `oidc.tf` can be enabled (`enable_github_oidc = true`, `github_repository = "<owner>/<repo>"`) without guessing.
2. **Rebuild Local Deployment Bundles (`dist/` & Terraform Lambda zip):**
   - Run `python scripts/package_lambdas.py` (`dist/lambda_bundle.zip` and `infra/terraform/modules/lambda/lambda_bundle.zip`) and `python scripts/package_cloud_source_bundle.py` (`dist/source_bundle.zip`).
   - Also rebuild `dist/glue_package.zip` with the updated `glue/` package (including new `glue/utils/redshift_loader.py`, `glue/utils/spark_optimization.py`, and updated `glue/dq/`), since `infra/terraform/prod/glue.tf` references `--extra-py-files = s3://<prod-bucket>/scripts/glue/glue_package.zip`.
3. **Bootstrap Terraform Remote State (Account `<AWS_ACCOUNT_ID>`):**
   - Review & apply `infra/terraform/bootstrap/` to create KMS key `alias/solar-fleet-tfstate`, versioned bucket `solar-fleet-tfstate-<AWS_ACCOUNT_ID>`, and DynamoDB lock table `solar-fleet-terraform-locks`.
4. **Import Drifted Resource & Migrate PROD State:**
   - Enable `backend "s3" {}` in `infra/terraform/prod/versions.tf`, run `terraform init -backend-config=backend.hcl.example -migrate-state`, and run `terraform import aws_scheduler_schedule.api_preflight default/solar-fleet-api-preflight-prod` before planning.
5. **Apply PROD Terraform & Stage Glue/Lambda Code:**
   - Inspect `terraform plan` in `infra/terraform/prod/`, approve diff, apply infrastructure (`step_functions`, `nsrdb_annual`, `iam`, `secrets`, `eventbridge`, `sns`, `kms`, `oidc`), stage the updated flat Glue scripts and `dist/glue_package.zip` using `scripts/stage_prod_artifacts.py` (note: `prod/glue.tf` expects flat `scripts/glue/<job>.py` paths, whereas `.github/workflows/cd.yml` currently syncs `glue/` recursively and expects `dist/glue_package.zip` to exist), update Lambda functions if changed, and seed real Redshift/API credentials into Secrets Manager before live runs.
6. **Optional DEV Parity Rollout (`infra/terraform/`):**
   - If testing in DEV first, upload updated `glue/` scripts + `glue_package.zip` to `solar-fleet-data-dev-dce2bda6/scripts/glue/` and review/apply `infra/terraform/` independently.
7. **Post-Cutover AWS Cleanup (`Step 0 — Deferred`):**
   - Only after release validation passes cleanly, obtain separate sign-off for any temporary scale-test prefix deletion, log retention changes, or unused stack cleanup.

---

## 7. Cutover Session Log (`2026-11-10 ~18:45+05:30` IST → `2026-11-11 00:46+05:30` IST): Problems → Attempted Fixes → Evidence

This section records the continuous `2026-11-10` afternoon/evening through `2026-11-11` early-morning (`Asia/Kolkata`, `UTC+05:30`) execution session across Redshift bypass configuration, Terraform secret detachment, container dependency isolation, DEV CodeBuild parity validation, pre-deploy gap resolution, Option 2 deployment, and live SNS confirmation.

### 7.1 Summary of Session Problems & Final Solutions
1. **Redshift Disabled in PROD During Cutover Validation:**
   - **Requirement:** Keep PROD Redshift loading commented/disabled in orchestration so PROD deployment updates application artifacts and Step Functions lakehouse flow without touching Redshift until separately approved.
   - **Fix:** Commented `RedshiftLoad` / `PostValidation` in [infra/terraform/prod/step_functions.tf](infra/terraform/prod/step_functions.tf) (`GoldDependentFacts.Next = "NotifySuccess"`) and `PublishRedshift` in [infra/terraform/prod/nsrdb_annual.tf](infra/terraform/prod/nsrdb_annual.tf) (`GoldWeatherHourly.Next = "AnnualSuccessAlert"`), retaining `# TODO(redshift):` restoration blocks.
2. **Terraform Placeholder Secret-Version Overwrite Risk (`SEC-09`):**
   - **Problem:** Local `infra/terraform/prod/secrets.tf` and `terraform.tfstate` (`serial = 186`) still tracked placeholder `aws_secretsmanager_secret_version` resources (`nrel_api_key_val`, `eia_api_key_val`, `redshift_creds_val`), risking live secret overwrite/mutation on `terraform apply`.
   - **Fix:** Authored [docs/infrastructure/TERRAFORM_SECRET_LIFECYCLE_TRANSITION_PLAN.md](docs/infrastructure/TERRAFORM_SECRET_LIFECYCLE_TRANSITION_PLAN.md) (`2026-11-10 19:05:57+05:30`, updated `19:51:46+05:30`), created read-only pre-detachment state backups (`2026-11-10 23:01+05:30`), ran `terraform state rm` on only those three `aws_secretsmanager_secret_version` instances, and removed only their HCL blocks from [infra/terraform/prod/secrets.tf](infra/terraform/prod/secrets.tf) (`23:02:24+05:30`) with zero `apply` in between and parent `aws_secretsmanager_secret.*` containers retained.
3. **Docker Dependency Isolation, Glue 4.0 Parity & Lockfile Hardening (`2026-11-10 21:01+05:30` → `23:40:40+05:30`):**
   - **Problem:** Installing `docker/requirements-glue.lock.txt` into system Python inside AWS Glue 4.0 base images caused `pip check` failures against AWS preinstalled packages (`sparkmagic`, `scipy`, `aiobotocore`, `aiohttp`, `cryptography`), and overriding container `--entrypoint` broke Glue's `docker-entrypoint.sh` Spark/Delta setup (`pyspark` and `delta` missing from `PYTHONPATH` / ZIP discovery). Meanwhile, 1,278 pre-existing Trivy `HIGH,CRITICAL` findings in AWS base OS (`amazon 2`), JVM JARs (`708`), and `/usr` Python packages (`129`) masked app-layer verification.
   - **Fix:** Isolated app/test Python dependencies into `/home/glue_user/app_venv` (`pip==26.3`, uninstalled `setuptools`, installed pinned [docker/requirements-glue.lock.txt](docker/requirements-glue.lock.txt) with `exceptiongroup==1.3.1`, `tomli==2.5.0`, `typing-extensions==4.16.0` added) across [Dockerfile.glue](Dockerfile.glue) and [docker/Dockerfile](docker/Dockerfile), preserved Glue's native `/usr/local/bin/python3`, Spark `3.3.0-amzn-1`, and Delta `2.1.0` runtime unmodified, added dynamic Delta ZIP/JAR discovery plus `--native-check` in [scripts/verify_glue_docker_runtime.py](scripts/verify_glue_docker_runtime.py), and split Trivy scans in [buildspec.yml](buildspec.yml) into explicit `trivy fs` application-layer checks (`app_venv` + `workspace`) vs full `trivy image` base reporting (without adding `.trivyignore`).
4. **DQ Job-Name Discrepancy Check (`2026-11-11 00:19+05:30`):**
   - **Problem:** Earlier pre-deploy review flagged a potential mismatch between `solar-fleet-dq-audit-runner-prod` vs `solar-fleet-dq_runner-prod`.
   - **Evidence:** Live paginated `glue:GetJobs` (`34` total account/region jobs) and full repo search confirmed **`solar-fleet-dq-audit-runner-prod` does NOT exist** (`0` AWS / `0` repo hits). The live PROD job **`solar-fleet-dq_runner-prod`** (`Glue 4.0`, `G.1X x 2`, role `solar-fleet-prod-glue-execution-role`, script `s3://solar-fleet-data-prod-213d3bb7/scripts/glue/dq_runner.py`, last succeeded `2026-11-06 18:05:06+05:30`) already matches Terraform (`prod/glue.tf`), Step Functions (`prod/step_functions.tf`), and IAM (`glue:StartJobRun` -> `allowed`). Live S3 `dq_runner.py` (`5,149` B) was stale relative to local (`7,384` B) and was updated during S3 sync.
5. **False Redshift Success Wording in Bypass Mode (`2026-11-11 00:24+05:30`):**
   - **Problem:** Both `NotifySuccess` (daily `step_functions.tf`) and `AnnualSuccessAlert` (annual `nsrdb_annual.tf`) still had SNS subjects/messages claiming Redshift staging load / validation / publish succeeded even when Redshift stages were bypassed.
   - **Fix:** Updated `NotifySuccess` (`"PROD Solar Fleet Pipeline SUCCEEDED (Redshift Bypassed)"`) and `AnnualSuccessAlert` (`"PROD Annual NSRDB Workflow Succeeded (Redshift Bypassed)"`) with accurate lakehouse-only messages and preserved original strings inside `# TODO(redshift):` comments.
6. **Missing KMS Permissions on Step Functions Role for Encrypted SNS (`2026-11-11 00:22+05:30` → `00:24+05:30`):**
   - **Problem:** Live `solar-fleet-alerts-prod` SNS topic uses CMK `386a0a26-e769-4663-985a-ddace33984d2`, while `iam:SimulatePrincipalPolicy` showed `solar-fleet-prod-stepfunctions-role` received **`implicitDeny`** on `kms:GenerateDataKey` and `kms:Decrypt`, which would cause every `states:::sns:publish` notification (`NotifySuccess`, `FailureAlert`, `QuarantineAlert`, `AnnualSuccessAlert`, etc.) to fail at runtime.
   - **Fix:** Added `ProdSNSKMSAccess` (`kms:GenerateDataKey*`, `kms:Decrypt`, `kms:DescribeKey` on `aws_kms_key.prod_key.arn`) to `aws_iam_role_policy.stepfunctions_prod_permissions` in [infra/terraform/prod/iam.tf](infra/terraform/prod/iam.tf#L254-L263); re-verified **`allowed`** live post-deploy.

### 7.2 Chronology of DEV CodeBuild Validation Runs (`2026-11-10`, `solar-fleet-glue4-validation-dev`)

All `7` CodeBuild validation runs on `2026-11-10` executed on `BUILD_GENERAL1_MEDIUM` (`us-east-1`), totaling **`4,400` phase-seconds (`73.33` build-minutes)**:

| Run # | Build UUID (`solar-fleet-glue4-validation-dev:...`) | Start → End (`+05:30` IST) | Phase Results & Durations | Root Cause / Outcome Observed in CloudWatch Logs |
|---:|---|---|---|---|
| 1 | `e3c16af6-285e-4bb5-9918-ec51c10e4cf1` | `21:01:11 → 21:02:58` | `PRE_BUILD FAILED` (`96s`) | `chown -R glue_user:glue_user /home/glue_user/workspace && chmod -R 755 ...` exited non-zero during `docker build` (`docker/Dockerfile`). |
| 2 | `23e36ca7-ee35-44c1-865d-86bdb1959717` | `21:05:49 → 21:15:40` | `PRE_BUILD OK` (`87s`), `BUILD FAILED` (`19s`), `POST_BUILD FAILED` (`471s`) | `/usr/local/bin/python3: cannot execute binary file`: Glue base `docker-entrypoint.sh` invoked Python via shell unless `--entrypoint ""` is passed. |
| 3 | `f0fd2fd8-e1a8-417b-9d1d-b3775d123a4e` | `21:18:42 → 21:29:42` | `PRE_BUILD OK` (`109s`), `BUILD FAILED` (`1s`), `POST_BUILD FAILED` (`536s`) | Overriding `--entrypoint ""` dropped `docker-entrypoint.sh` `SPARK_HOME`/`PYTHONPATH` setup $\to$ `ModuleNotFoundError: No module named 'pyspark'` (and Trivy `POST_BUILD` hit an image analysis error). |
| 4 | `e8848973-9b70-49bf-a737-fd3613df6dce` | `21:31:53 → 21:42:45` | `PRE_BUILD OK` (`99s`), `BUILD FAILED` (`1s`), `POST_BUILD FAILED` (`499s`) | `pyspark` imported after `PYTHONPATH` fallback, then hit `ModuleNotFoundError: No module named 'delta'` (Glue 4.0 bundles Delta Python bindings inside `delta-core_2.12-2.1.0.jar`). |
| 5 | `c454492d-63ae-4ccf-bc2a-b739adcac991` | `21:46:14 → 21:58:52` | `PRE_BUILD OK` (`109s`), `BUILD FAILED` (`83s`), `POST_BUILD FAILED` (`551s`) | `282 passed` (`10.27s`/`10.49s`) and `REAL_SPARK_DELTA_OK spark=3.3.0-amzn-1 count_after_merge=3 updated_kw=1500.0` passed, **but** `PIP_CHECK_EXIT=1` failed due to global `/usr/local` conflicts (`sparkmagic`/`pandas`, `scipy`/`numpy`, `aiobotocore`/`botocore`, `aiohttp`/`charset-normalizer`, `cryptography`/`typing-extensions`). |
| 6 | `ee2a7224-d5d5-401a-a062-df73d3046315` | `23:11:06 → 23:24:52` | `PRE_BUILD OK` (`122s`), `BUILD FAILED` (`79s`), `POST_BUILD FAILED` (`613s`) | `app_venv` isolation fixed `APP_VENV_PIP_CHECK_EXIT=0`, `282 passed`, and `TRIVY_SPLIT_RESULT app_layer_rc=0 upstream_base_rc=2`, **but** `--native-check` hit `REAL_SPARK_DELTA_ERROR: KeyError('expr')` in `verify_glue_docker_runtime.py`. |
| 7 | `f024398c-bba5-4c96-a014-794fa8d5a483` | `23:26:47 → 23:40:40` | `PRE_BUILD OK` (`102s`), **`BUILD SUCCEEDED` (`137s`)**, `POST_BUILD FAILED` (`581s`) | **`RUNTIME_VERIFY_SUMMARY dfglue_rc=0 cloud_rc=0`**: both images (`dfglue:ci` & `test:latest`) passed `282` pytest cases, `APP_VENV_PIP_CHECK_EXIT=0`, `COMPILEALL_EXIT=0`, `REAL_SPARK_DELTA_OK`, and `NATIVE_GLUE4_COMPAT_EXIT=0` (`26` modules + single-pass DQ + Delta merge in `/usr/local/bin/python3`). `POST_BUILD` failed `TRIVY_HIGH_CRIT_GATE_RC=1` strictly on un-suppressed `UPSTREAM_BASE` findings (`app_layer_rc=0`, `upstream_base_rc=2`). |

---

## 8. Final Verification, Reconciled Test Counts & Exception Risk Acceptance

### 8.1 Verification & Test-Count Reconciliation
- **Latest Full Local Suite (run after final Terraform edits at `2026-11-11 ~00:26+05:30`):**
  - `pytest tests -q --tb=short` (via `ci_locked_py311` Python `3.11.9`) $\to$ **`288 passed in 18.08s`** (`2` contract tests in `tests/contract/test_oedi_pvdaq_contract.py` + `20` integration tests across `tests/integration/` + `266` unit tests across `tests/unit/`). Reconciles cleanly with Section 5's earlier `250 passed` baseline before Phases 5/Security-Stage-1/parity additions, and also passed `288 passed in 31.41s` after the final Python edit (`verify_glue_docker_runtime.py` at `23:42:11+05:30`).
- **Terraform Static Validation & Linting (after final Terraform edits):**
  - `terraform -chdir=infra/terraform/prod validate -no-color` $\to$ `Success! The configuration is valid.`
  - `tflint --chdir=infra/terraform/prod --format json` $\to$ `{"issues":[],"errors":[]}`
  - Lockfile & Dockerfile checks (post-`app_venv` isolation at `23:06–23:10+05:30`): `pip-audit` on `docker/requirements-glue.lock.txt` (`No known vulnerabilities found`), `hadolint` (`DL3066` info only), `trivy config` (`0` HIGH/CRIT/MED, `1 LOW DS-0026` no `HEALTHCHECK`). Note: pre-existing standalone utility SQL scripts under `scripts/` still trigger Bandit `B608` MEDIUM notices (`postfix_bandit.json`).
- **Docker Parity Suite (DEV CodeBuild `f024398c`, `2026-11-10 23:26:47–23:40:40+05:30`, reused unchanged):**
  - Both `solar-fleet-glue4-dfglue:ci` (`sha256:bc2bcd99dacd3a549706469d45bf757119019df1e4477227dd22792a59eb694c`) and `solar-fleet-glue4-test:latest` (`sha256:64f11c8becae15cb7de863a1ff71fe4faedc38dad0eecade80da797eeda0e7b0`), built on `public.ecr.aws/glue/aws-glue-libs:glue_libs_4.0.0_image_01@sha256:96328b13eb3f1d1328bbc790714e0ece2360400ac791c5c5c65cd49e9e178712` (`amd64`):
    - **`282 passed`** in each image (`10.19s` and `10.27s`) = `288 - 2 (tests/contract/test_oedi_pvdaq_contract.py) - 4 (--ignore=tests/unit/test_lambda_packaging.py)`.
    - `APP_VENV_PIP_CHECK_EXIT=0`, `COMPILEALL_EXIT=0`, `REAL_SPARK_DELTA_OK spark=3.3.0-amzn-1 count_after_merge=3 updated_kw=1500.0`, **`NATIVE_GLUE4_COMPAT_EXIT=0`** (`NATIVE_GLUE4_MODULE_IMPORTS_OK count=26`, `NATIVE_GLUE4_DQ_OK rules=6 total=2 failing=[]`, Delta 2.1.0 merge under `/usr/local/bin/python3`).
- **Managed Runtime Boundary:** Actual AWS-managed Glue 4.0 PROD job execution and end-to-end PROD Step Functions pipeline execution were **`NOT RUN`**.

### 8.2 Exact Local Source & Bundle SHA-256 Manifest (Verified on Disk)

| Path | Bytes | SHA-256 |
|---|---:|---|
| `Dockerfile.glue` | `3,611` | `3c76402e240deb71b6000df6a71942c78f23de0d633ce002d62908f91b85e481` |
| `docker/Dockerfile` | `3,274` | `7f737711579c2bca8497d146555183df47fdf28df396d4f3f2140a1d11d066ba` |
| `docker/requirements-glue.txt` | `367` | `1c6858d9b16757a4820f23c08d34a693af1f6b608020cf2327d8912d4690a29e` |
| `docker/requirements-glue.lock.txt` | `869` | `ef0fa6e6bf8a4e504f070a547e17c274132ca46b23cf09119657eedddaafe4cd` |
| `requirements.txt` | `620` | `7c5f3a18bfb92ba19db4669df8fa5c0eed853ad2ac1e4ac3f0329f66b43c54d4` |
| `requirements.lock.txt` | `946` | `bb02a326235681b47913ee0229059cc81ff57047be475d02e6ac656de59c40b2` |
| `requirements-lambda.txt` | `142` | `0e41ae681b357901884c7f4681186a21844e11d41607b31560be161f64eb3bf0` |
| `requirements-lambda.lock.txt` | `257` | `0d7ce04325885ae8c042f3e81867af1f86d5960677c8cb66374ad7a8db01d5b5` |
| `buildspec.yml` | `4,287` | `19725e478b3628a36cfbce83de4aa7bfaeb7a28a1bf4c52776f174e0a5e50266` |
| `scripts/verify_glue_docker_runtime.py` | `19,136` | `e5b53f636997b5b47c0cba071c348ced41c738c7ad60b91e99767d13d3c053ce` |
| `infra/terraform/prod/secrets.tf` | `1,129` | `8f48282e2cdcc348151ff7b9d62719d1ab5f103415d05087f84f9015d0778517` |
| `infra/terraform/prod/step_functions.tf` | `23,669` | `04342c3ba0f24b5655a81c43d555cab6518c9e5b4c10e5dac9b893ac7d7c8b78` |
| `infra/terraform/prod/nsrdb_annual.tf` | `8,810` | `436d2357f952031d09b012e7286125c26da5deba3ee70d5ec04a361f73ffe835` |
| `infra/terraform/prod/iam.tf` | `23,943` | `63bed8750d183ca65c329287ee0b9efd4270cd9478133157fae2961e49b3c454` |
| `glue/silver/05_silver_standardize.py` | `30,364` | `405f7de5c2ad1186de48ccc175b31ea0839c16654443a891b19690b6f2f987ba` |
| `glue/gold/09_gold_generation.py` | `34,492` | `82b25ebb8c273d585026fd93fac64c6762a245c667bdb4481c07f6917819ed37` |
| `glue/gold/10_gold_energy_loss.py` | `12,485` | `e7063031d5f756ec0e24fe725402d58221804344a8874e6209877d6dde51cae2` |
| `glue/gold/11_gold_daily_metrics.py` | `15,563` | `9addc81611770cbdbfe292bb9784c3c1ed06463af7f27b963d48b7d035795b25` |
| `glue/gold/12_publish_redshift.py` | `11,448` | `1b2dab5e9eec6457d5659a336e45e82a3ed9af0881ddf1fea11583f17949b471` |
| `glue/dq/dq_runner.py` | `7,384` | `a9895e7dba8fac63b2cf8f49d6bc1d5887790aab3666947adb3403bc071134d7` |
| `dist/glue_package.zip` & `dist/glue_package_canary.zip` | `158,434` | `4960d312ad85d26ef8e9769270ad6a84ab292f17896679b21d874e7fcd2a2ae1` |
| `dist/lambda_bundle.zip` & `infra/terraform/modules/lambda/lambda_bundle.zip` | `526,792` | `c04d6d2cca4615fab780ec472f2d7d9c221ae9a8f4c09789d630771a88392a13` |
| `dist/source_bundle.zip` | `665,804` | `5a7c4d2d11af535a674e109953bee9cd819d05d2a6309ec10cc41e89cee62f10` |

### 8.3 Container Scan Split & Approved Risk-Acceptance Exceptions (`EX-GLUE-*`)
- **App-Layer Scan (Trivy `0.76.2`, DB `2026-11-10T13:03:09Z`, `f024398c`):** `fs_high_crit=0`, `image_path_high_crit=0` across `app_venv` and `workspace` at recorded scan time (`lambda_bundle.zip` independently ships `requests 2.34.2`, `urllib3 2.8.0`, `certifi 2026.10.23`).
- **Upstream Base Findings Remain Unresolved (`upstream_base_rc=2`, raw findings preserved; zero `.trivyignore` suppression added):**
  - CI parity image (`amazon 2 (Karoo)` EOSL): `amazon:HIGH = 441` (`441` fixable), `jar:CRITICAL = 125` (`123` fixable, `2` unfixed `jackson-mapper-asl`), `jar:HIGH = 583` (`575` fixable, `8` unfixed: `jackson-mapper-asl`, `io.netty`, `lz4-java`), `python-pkg:CRITICAL = 15 / HIGH = 114` (`129` total in AWS `/usr` & `.local`).
  - **Managed Glue vs CI Parity Distinction:** Managed AWS Glue 4.0 OS/JVM patching is AWS-controlled and not directly image-scannable beyond the `aws-glue-libs` baseline parity image. Under `/usr/local/bin/python3`, native Glue 4.0 exposes `boto3 1.24.70`, `botocore 1.27.59`, `requests 2.23.0` (`4` CVEs), `urllib3 1.25.11` (`10` CVEs), `certifi 2021.5.30` (`4` vulns), plus `Pillow 9.4.0`, `PyMySQL 1.0.2`, `aiohttp 3.8.3`. **Transitive usage fact:** `botocore` (imported by `boto3` and AWS Glue SDK calls) transitively uses `urllib3` and TLS certificate resolution; absence of direct `import` statements in `glue/**/*.py` does **not** prove non-use.
- **Explicit Risk Acceptance Status:** On **`2026-11-11 00:32:43+05:30`**, **`arn:aws:iam::<AWS_ACCOUNT_ID>:user/solar-fleet-dev-admin`** explicitly approved **`ACCEPT RELEASE RISK`** (separate from deployment approval) for the five scoped, time-bound exceptions below covering `base@sha256:96328b13eb3f1d1328bbc790714e0ece2360400ac791c5c5c65cd49e9e178712` / `dfglue:ci` (`sha256:bc2bcd99...`) / `test:latest` (`sha256:64f11c8b...`) and managed Glue 4.0 runtime. **This is explicit risk acceptance for cutover — NOT a vulnerability fix and NOT an unconditional green CI build:**
  - `EX-GLUE-AL2-OS` (`441` HIGH AL2 OS RPMs) — Owner: `user/solar-fleet-dev-admin` — Expires: **`2027-02-08`** (`90` days / Glue 5.0 upgrade)
  - `EX-GLUE-JAVA-SPARK` (`708` minus Redshift JDBC JARs) — Owner: `user/solar-fleet-dev-admin` — Expires: **`2027-02-08`** (`90` days)
  - `EX-GLUE-JAVA-REDSHIFT-JDBC` (`redshift-jdbc42` `2.1.0.16`, `4` CRIT while bypassed) — Owner: `user/solar-fleet-dev-admin` — Expires: **`2026-12-11`** (`30` days / before Redshift re-enable)
  - `EX-GLUE-PY-BOTOCORE-BASE` (base `urllib3 1.25.11`, `requests 2.23.0`, `certifi 2021.5.30` reachable transitively via `botocore`/SDK) — Owner: `user/solar-fleet-dev-admin` — Expires: **`2027-02-08`** (`90` days)
  - `EX-GLUE-PY-UNUSED` (unused `/usr`/`.local` base libs e.g. `Pillow`, `PyMySQL`, `aiohttp`) — Owner: `user/solar-fleet-dev-admin` — Expires: **`2027-02-08`** (`90` days)

---

## 9. Terraform State, Secrets & Option 2 Apply Record (`2026-11-10 23:01+05:30` → `2026-11-11 00:35:55+05:30`)

- **Protected Read-Only State Backups (`.tfstate` retained locally; remote S3/DDB backend deferred):**
  - Pre-detachment / pre-apply (`2026-11-10 23:01+05:30`): `.../scratch/state_backups/prod_terraform.tfstate.20261110_2301.bak` (`260,277` B, `sha256: 286734deea7765e54eba7627d496f6a2d9ab931e84763f94dce185b0821bd8f5`) & `prod_terraform.tfstate.backup.20261110_2301.bak` (`259,632` B, `sha256: 210bc022e0d590cef89d8ef7c2faeb76e93a00a875d6ea0c488eb817564d6a06`).
  - Post-Option-2 apply (`2026-11-11 00:35:54+05:30`): `.../scratch/state_backups/prod_terraform.tfstate.post_option2_20261111_003554.bak` (`265,636` B, `sha256: 05842b98e2f5148296c1d1de43d11c6c4642469aee02be2fcba1f1018c6ac2da`).
  - Live `infra/terraform/prod/terraform.tfstate` post-apply metadata: **`serial = 201`**, **`lineage = d1904179-b0ff-62e4-602f-d024eb66d90b`**, **`resources = 67`** (`state list` = `117` instances, `0` secret_version instances).
- **Approved Saved Plan:** `.../scratch/final_run/prod_option2_scoped.tfplan` (`77,664` bytes, `sha256: ce2c664c0b75b609f750249ec2b367c69ad81f2889c4db1b65bc53dff42d628a`), readable diff `.../prod_option2_scoped_plan.txt`.
- **Apply Result (`2026-11-11 00:33:58 → 00:35:40+05:30`):** **`Apply complete! Resources: 1 added, 12 changed, 0 destroyed.`**
  - **Pulled-in Option 2 Dependencies (beyond explicit `-target`s):**
    1. `aws_dynamodb_table.ingestion_control` (`update`): enabled online CMK `server_side_encryption` (`Status: ENABLED`, `SSEType: KMS`, `386a0a26-e769-4663-985a-ddace33984d2`).
    2. `aws_kms_key.prod_key` (`update`): added `AllowEventBridgeAndCloudWatchSNS` key policy statement (`events`, `scheduler`, `cloudwatch`, `aws:SourceAccount = <AWS_ACCOUNT_ID>`).
  - **Zero Mutations Verified On:** All 3 Secrets Manager secrets (`solar-fleet/eia-api-key-prod` `2026-11-05 17:27:04.646+05:30`, `solar-fleet/nrel-api-key-prod` `2026-11-05 17:27:03.437+05:30`, `solar-fleet/redshift-credentials-prod` `2026-11-05 18:10:24.209+05:30`), all 4 EventBridge Schedulers, and all EventBridge Rules (`DISABLED`).

---

## 10. ACTUAL FINAL LIVE STATUS (`2026-11-11 00:42+05:30` IST): `DEPLOYED — REDSHIFT DISABLED — NOT EXECUTED`

Evidence captured in `.../scratch/final_run/post_deploy_verification.json` (`2026-11-11 00:35:55+05:30`), live IAM simulation (`00:36:39+05:30`), and live SNS check (`00:42:16+05:30`):

- **State Machines (`solar-fleet-pipeline-prod` & `solar-fleet-nsrdb-annual-prod`):**
  - Daily SFN: `revisionId` `9d263997-f4c2-4661-bcde-dd05f13b1ad5` $\to$ **`2e3e7952-5972-4420-8bfa-0fbf6c138c50`**; `has_RedshiftLoad = false`, `has_PostValidation = false`, `redshift_strings_in_definition = []`, `SilverEnrich.Next = "RunMultiSourceDataQuality"` (4 branches invoking `solar-fleet-dq_runner-prod`), `GoldDependentFacts.Next = "NotifySuccess"`, `NotifySuccess.Subject = "PROD Solar Fleet Pipeline SUCCEEDED (Redshift Bypassed)"`.
  - Annual SFN: `revisionId` `7cc3231b-292c-453a-bce4-dea5bd4ad449` $\to$ **`c8e21146-659a-4337-98a1-c1065ca93511`**; `has_PublishRedshift = false`, `redshift_strings_in_definition = []`, `GoldWeatherHourly.Next = "AnnualSuccessAlert"`, `AnnualSuccessAlert.Subject = "PROD Annual NSRDB Workflow Succeeded (Redshift Bypassed)"`.
  - Trigger/Execution Isolation: `glue_triggers = []`, `glue_workflows = []`, `lambda_event_source_mappings_prod = []`, all `6` EventBridge rules `DISABLED`, all `4` Schedulers unchanged future dates (`2026-12-30T06:00:00` / `2027-01-01`), `sfn_running = 0` across all 3 PROD SFNs, `glue_active_runs_prod = 0`.
- **Lambdas (`5` PROD functions updated in-place):** `solar-fleet-config-validator-prod` (`2026-11-10T19:05:20Z`), `solar-fleet-eia-ingestion-prod` (`19:05:04Z`), `solar-fleet-nasa-power-ingestion-prod` (`19:04:57Z`), `solar-fleet-nsrdb-ingestion-prod` (`19:05:12Z`), `solar-fleet-pvdaq-ingestion-prod` (`19:05:27Z`) — all now share `CodeSha256 = wE1tLMpGFfq3gOxHLy19nCIa6aj0wJeJ1jB3Gog5KhM=`, CMK `KMSKeyArn = 386a0a26-e769-4663-985a-ddace33984d2`, `NREL_API_EMAIL = rishikeshyadav45@hotmail.com`, `ALERTS_TOPIC_ARN = arn:aws:sns:us-east-1:<AWS_ACCOUNT_ID>:solar-fleet-alerts-prod`.
- **PROD S3 Glue Artifacts (`s3://solar-fleet-data-prod-213d3bb7/`, `aws:kms`):**
  - **Updated (`8` objects):**
    - `scripts/glue/05_silver_standardize.py`: `EySiB5wSLyglRL007DlAXi61tkg7NMj2` $\to$ **`Cr2PM3gSFCulBR4RnYfzOu7gRaCALhnp`** (`30,364` B)
    - `scripts/glue/09_gold_generation.py`: `Ipl96MEWsfbYx9flElGN7AM3pmfkgF7t` $\to$ **`1oahEF1.7djzd8v1jA1xSSwbCrA3YzPJ`** (`34,492` B)
    - `scripts/glue/10_gold_energy_loss.py`: `BWs25onEFIyi.BHdbeR8J5LkuNMNFcAX` $\to$ **`xetnVzF7dQtAU6AcjEVZazCohrPJzsEi`** (`12,485` B)
    - `scripts/glue/11_gold_daily_metrics.py`: `hKdNKKzefqlZJUupkzBP.uu2ANo3KHOH` $\to$ **`FcM21qadu5Y3o2sy0fgg2km8VRUW1Fiv`** (`15,563` B)
    - `scripts/glue/12_publish_redshift.py`: `TR.D7qxlLrWoI7mqLRBsN8ItDvopZZwh` $\to$ **`ssLjVtfFbjBO5qOUq3u5.Py85XL712Ta`** (`11,448` B)
    - `scripts/glue/dq_runner.py`: `M0CkgzT1cP1KNYeMNXhZtTbZqeur7UtT` $\to$ **`JYa6tIVD7iQPqtf383kzaPZWIt9PhJpy`** (`7,384` B)
    - `scripts/glue/glue_package.zip`: `DWXeO4FN.GerQB_4rrl_XtZ7FP71pZSd` $\to$ **`OHU_xtc33XKdLnG8._60EXFMbrpQjQOo`** (`158,434` B)
    - `scripts/glue/canary/glue_package_canary.zip`: `UJvWHPdx2je179RKuwXFKSbOLwG8Wl26` $\to$ **`oZhEvn.jIp16ei_XeLeERDjvQdMndOtz`** (`158,434` B)
  - **Unchanged (`8` objects, VersionIds preserved):** `01_bronze_pvdaq.py` (`n3IgrIB8eJreOXgjJ0.HIn9A5JjdJZMU`), `02_bronze_nsrdb.py` (`U_kfBb5AinoEMTeLNk3rwP875NuELP_K`), `03_bronze_nasa_power.py` (`AibCDPOP2yXpjy7jPm6FfQSlR09WUHCr`), `04_bronze_eia.py` (`GL8goduueaVEUmc4ZNqn8aWEuvcDFVMv`), `06_silver_deduplicate.py` (`GM4iWxB.KUqbIj1V0IapXjzUD.GC7joM`), `07_silver_enrich.py` (`FMkps2pd7CuhVO4z6M4aJlqid1SFsmwq`), `08_gold_dimensions.py` (`IA_MP_pNg2jY9k8M0Ol8Kgr5RgcyKyIG`), `maintenance.py` (`g72h9Ont5DAvSpM3P7DOtNkQRp4ngDIp`).
- **IAM & Live Permissions:** `operator_role` & `readonly_role` trusts restricted strictly to `arn:aws:iam::<AWS_ACCOUNT_ID>:user/solar-fleet-dev-admin` (+ deny statements); `stepfunctions-role` now has `ProdSNSKMSAccess`, and live `iam:SimulatePrincipalPolicy` confirms **`allowed`** for `glue:StartJobRun` (`solar-fleet-dq_runner-prod`), `sns:Publish` (`solar-fleet-alerts-prod`), `kms:GenerateDataKey`, `kms:Decrypt`, `kms:DescribeKey`, and `lambda:InvokeFunction`.
- **Deferred Group C Hardening (NOT applied in Option 2):** Remote S3+DynamoDB backend bootstrap/migration (`infra/terraform/bootstrap/`), GitHub OIDC activation, `aws_glue_security_configuration` wiring onto live Glue jobs (all `14` PROD jobs currently still show `SecurityConfiguration = None`, `Connections = None`), CloudWatch 365-day KMS log group hardening, EventBridge `sfn_execution_failure` rule + SNS alerts topic policy, DynamoDB `audit_log` CMK SSE, and S3 bucket access/TLS audit backlog.

---

## 11. SNS Final Status (`CONFIRMED`)

- **Historical Pre-Confirmation State (Preserved as History Only):** Immediately following Option 2 `apply` (`2026-11-11 00:34–00:36+05:30`), `aws_sns_topic_subscription.alerts_email[0]` (`rishikeshyadav45@gmail.com`) was created in `PendingConfirmation` (`action required` in inbox).
- **Current Verified Live Status (`2026-11-11 00:42:16+05:30` IST):**
  - **Topic ARN:** `arn:aws:sns:us-east-1:<AWS_ACCOUNT_ID>:solar-fleet-alerts-prod`
  - **Confirmed Subscription ARN:** `arn:aws:sns:us-east-1:<AWS_ACCOUNT_ID>:solar-fleet-alerts-prod:3ab8dcfd-d60e-4e38-a081-2c8bc5fa33b8` (`Protocol = email`, `Endpoint = rishikeshyadav45@gmail.com`)
  - **Live Counts (`sns:GetTopicAttributes`):** **`SubscriptionsConfirmed = 1`**, **`SubscriptionsPending = 0`**.
  - **Verification Scope Note:** Email subscription confirmation in AWS SNS is verified live; **end-to-end SNS alert email delivery was NOT tested (`NOT VERIFIED`)** because zero test publishes or pipeline runs were executed.

---

## 12. Handover for Next Session (`2026-11-11` Onward)

### Completed Today
- Container dependency isolation (`app_venv`), locked deps (`pip-audit`: `0`), native Glue 4.0 runtime parity verification (`f024398c` `BUILD SUCCEEDED`, `NATIVE_GLUE4_COMPAT_EXIT=0`), protected PROD state backups, secret-version detachment, Option 2 plan & apply (`1 add, 12 change, 0 destroy`), PROD Glue S3 sync (`8` updated, `8` unchanged), live Redshift-bypass verification, Step Functions CMK SNS KMS fix + IAM verification, and Gmail SNS subscription confirmation (`SubscriptionsConfirmed = 1`).

### Pending (Requires Explicit Review/Approval Tomorrow)
- **Tomorrow's First Step:** Review the deployed checkpoint ([post_deploy_verification.json](file:///C:/Users/WNXY7915/.gemini/antigravity/brain/dcac35e7-ae6f-4931-8d52-f812505dd645/scratch/final_run/post_deploy_verification.json) + Sections 7–11 above) and agree on a **bounded, budget-approved validation plan** before triggering any managed PROD Glue job, SNS delivery smoke test, or Step Functions execution.
- Separate explicit approval is required before uncommenting / re-enabling Redshift (`RedshiftLoad` / `PostValidation` in `step_functions.tf` and `PublishRedshift` in `nsrdb_annual.tf`, plus `TODO(redshift)` notification wording).

### Deferred (Group C & Hygiene Backlog)
- Terraform remote state bootstrap/migration (`infra/terraform/bootstrap/`), `api-preflight-prod` Terraform state import (`aws_scheduler_schedule.api_preflight`), EventBridge `sfn_execution_failure` + `alerts_policy`, Glue `SecurityConfiguration` + CloudWatch KMS 365-day log groups, `audit_log` DynamoDB CMK SSE, optional VPC/VPC-endpoint network isolation for Glue/Lambda/CodeBuild, GitHub OIDC activation (`owner/repo`), DEV parity rollout, and Step 0 archival cleanup.
- Resolve or formally baseline pre-existing Bandit `B608` MEDIUM SQL construction notices in standalone `scripts/` helpers.

### Blocked / Not Verified Without Live Execution or Remediation
- Managed AWS Glue 4.0 job execution & end-to-end Step Functions execution in PROD (`NOT RUN`), live SNS email delivery (`NOT VERIFIED`), and Redshift loading (`DISABLED / BYPASSED`, `EX-GLUE-JAVA-REDSHIFT-JDBC` exception expires `2026-12-11`).
- Unresolved upstream container/base CVEs under `EX-GLUE-*` (incl. `botocore` transitive `urllib3` usage in managed Glue 4.0 and missing Glue/Lambda/CodeBuild VPC isolation).

### Active Tasks, Subagents & Cumulative DEV CodeBuild Usage
- **Background Tasks:** `0` running (`manage_task list` checked `2026-11-11 00:46+05:30`).
- **Subagents:** `20` idle historical transcript/audit subagents from earlier analysis phases (`0` running).
- **AWS Executions:** `0` active Step Functions, Glue, or CodeBuild runs.
- **Cumulative DEV CodeBuild Usage (`2026-11-10`):** `7` builds on `BUILD_GENERAL1_MEDIUM` totaling `4,400` phase-seconds (`73.33` build-minutes). Read-only AWS Cost Explorer (`ce:GetCostAndUsage` for `2026-11-01..2026-11-12`, service `AWS CodeBuild`) returned `UnblendedCost: 0 USD (Estimated: True)` — settled final invoice cost is **`NOT VERIFIED`**.

### Rollback Evidence & Important Caveat
- **Snapshots & Backups (outside repo):**
  - Pre-detachment state backup: `...\scratch\state_backups\prod_terraform.tfstate.20261110_2301.bak` (`sha256: 286734de...`)
  - Post-Option-2 state backup: `...\scratch\state_backups\prod_terraform.tfstate.post_option2_20261111_003554.bak` (`sha256: 05842b98...`)
  - Live pre-deploy AWS snapshot (ASL JSONs, `revisionId`s `9d263997...` / `7cc3231b...`, previous Lambda hashes, S3 `prev_ver` VersionIds): `...\scratch\final_run\pre_deploy_rollback_snapshot.json`
- **CRITICAL ROLLBACK WARNING:** **Restoring a local `.tfstate` backup file alone does NOT automatically roll back live AWS infrastructure** (it only reverts Terraform's tracking snapshot and causes drift). Actual rollback requires restoring the recorded S3 `prev_ver` `VersionId`s via `s3api copy-object`, restoring pre-deploy Lambda code/configuration + Step Functions ASL JSON definitions (`pre_deploy_rollback_snapshot.json`), or reverting HCL and running an approved targeted `terraform apply`.


---

## 13. Post-Cutover Read-Only Checkpoint Refresh & Bounded Lakehouse Validation Plan (`2026-11-12 10:56–11:01+05:30` IST)

> **Scope & Authorization:** Strictly **read-only** Step 1 AWS/repo verification and planning (`NOT EXECUTED`). Zero Step Functions executions, Glue job runs, Lambda test invocations, CodeBuild builds, SNS test alerts, Terraform applies, state mutations, schedule edits, or Redshift changes were performed.

### 13.1 Read-Only Live Checkpoint Refresh (`2026-11-12 10:56:11+05:30` IST)
Verified read-only against the recorded `2026-11-11 00:46+05:30` deployment manifest (evidence saved outside repo in scratch artifact `step1_readonly_refresh.json`):

- **Configuration & Code Drift:** **`DRIFT_COUNT = 0`** across all inspected components:
  - **Daily SFN (`solar-fleet-pipeline-prod`):** Live `revisionId = 2e3e7952-5972-4420-8bfa-0fbf6c138c50` (`MatchesExpected = true`). `RedshiftLoad` and `PostValidation` absent (`false`); `GoldDependentFacts -> Next: "NotifySuccess"`; `NotifySuccess` subject = `"PROD Solar Fleet Pipeline SUCCEEDED (Redshift Bypassed)"`; `redshift_refs = []`.
  - **Annual SFN (`solar-fleet-annual-nsrdb-prod`):** Live `revisionId = c8e21146-659a-4337-98a1-c1065ca93511` (`MatchesExpected = true`). `PublishRedshift` absent (`false`); `GoldWeatherHourly -> Next: "AnnualSuccessAlert"`; `AnnualSuccessAlert` subject = `"PROD Annual NSRDB Workflow Succeeded (Redshift Bypassed)"`; `redshift_refs = []`.
  - **All 5 PROD Lambdas (`config-validator`, `pvdaq`, `nasa-power`, `eia`, `nsrdb`):** Live `CodeSha256 = wE1tLMpGFfq3gOxHLy19nCIa6aj0wJeJ1jB3Gog5KhM=` (`MatchesExpected = true`), `Runtime = python3.11`, KMS key `arn:aws:kms:us-east-1:<AWS_ACCOUNT_ID>:key/386a0a26-e769-4663-985a-ddace33984d2`, `NREL_API_EMAIL = rishikeshyadav45@hotmail.com`, `ALERTS_TOPIC_ARN`, `CONTROL_TABLE_NAME`, and `DATA_LAKE_BUCKET` intact. Secret values were not fetched or printed.
  - **All 16 PROD S3 Glue Scripts & Packages:** Exact `VersionId`, `ETag`, and `SSE = aws:kms` match for all 8 Nov 11 updated objects and 8 unchanged objects.
  - **All 15 PROD Glue Jobs:** Configured on `GlueVersion = "4.0"`, `WorkerType = "G.1X"`, `NumberOfWorkers = 2`, `Timeout = 60` min (`15` min `02_bronze_nsrdb-canary`, `120` min `maintenance`), `MaxRetries = 1` (`0` on `02_bronze_nsrdb-canary` & `maintenance`), `MaxConcurrentRuns = 5` (`1` on `02_bronze_nsrdb-canary` & `maintenance`), `SecurityConfiguration = null`.
- **Active Executions:** **`ACTIVE_EXEC_COUNT = 0`**:
  - `running_counts = 0` across `solar-fleet-pipeline-prod`, `solar-fleet-annual-nsrdb-prod`, and `solar-fleet-maintenance-prod`. Latest completed `pipeline` run remains `prod-run-20261106-recovery-02` (`SUCCEEDED`, `2026-11-06 17:49:15 -> 18:35:24+05:30`).
  - `ActiveCount = 0` across all 15 PROD Glue jobs (`02_bronze_nsrdb-prod` and `solar-fleet-maintenance-prod` still show `LatestRun: null`).
  - `IN_PROGRESS = 0` in CodeBuild.
- **Schedules & SNS Confirmation:**
  - All 4 EventBridge Scheduler schedules remain `ENABLED` with deferred future dates (`2026-12-30T06:00:00` / `2027-01-01`); all 6 EventBridge rules remain `DISABLED`.
  - SNS topic `arn:aws:sns:us-east-1:<AWS_ACCOUNT_ID>:solar-fleet-alerts-prod`: `SubscriptionsConfirmed = 1`, `SubscriptionsPending = 0`, Gmail subscription ARN `arn:aws:sns:us-east-1:<AWS_ACCOUNT_ID>:solar-fleet-alerts-prod:3ab8dcfd-d60e-4e38-a081-2c8bc5fa33b8` confirmed. End-to-end SNS alert delivery via a live run remains `NOT TESTED`.
- **Live Data Lake, Control Table & Budget Findings (Anomalies Flagged Before Any Execution):**
  1. **Control Table (`solar-fleet-ingestion-control-prod`):**
     - `pvdaq/pv_performance`: **`status = "RUNNING"`** (stale since `2026-11-06T12:19:17+00:00`, `last_run_id = "run-84e67a3c28a9"`, `attempt_count = "3"`, `watermark_date = "2023-06-15"`, `records_processed = "1666"`). S3 `raw/pvdaq/` only contains `metadata/` and `site_id=2105/`.
     - `eia/electricity_data`: `status = "SUCCESS"`, legacy attribute `environment = "dev"`, `watermark_date = "2026-10"`, `records_processed = "0"` (`2026-11-06T12:19:18+00:00`). S3 `raw/eia/` contains `retail_sales/` and `year=2021..2026`.
     - `nasa_power/meteorology`: `status = "SUCCESS"`, legacy attribute `environment = "dev"`, `watermark_date = "2026-11-05"`, `records_processed = "96"` (`2026-11-06T12:19:22+00:00`). S3 `raw/nasa_power/` contains `year={2023,2026}`.
     - `quarantine/` and `temp/` prefixes are empty; `bronze/`, `silver/`, `gold/`, and `audit/` contain the `2026-11-06` lakehouse datasets (`30` recent audit items checked).
  2. **AWS Monthly Budget Already Exceeded:** Account budget `'My Monthly Cost Budget'` (`Limit = $50.00 USD / MONTHLY`) already shows **`ActualSpend = $84.179 USD`** and **`ForecastedSpend = $103.91 USD`**.

---

### 13.2 Proposed Bounded Lakehouse Validation Run (`NOT APPROVED / NOT EXECUTED`)

1. **Exact Workflow, Input JSON & Representative Scope:**
   - **Workflow:** `arn:aws:states:us-east-1:<AWS_ACCOUNT_ID>:stateMachine:solar-fleet-pipeline-prod` (`revisionId: 2e3e7952-5972-4420-8bfa-0fbf6c138c50`, Redshift-bypassed daily workflow).
   - **Input JSON:**
     ```json
     {
       "run_date": "2026-11-11",
       "execution_mode": "incremental"
     }
     ```
   - **Data/Date Scope & Why Chosen:** Uses yesterday's completed UTC date (`2026-11-11`) in `"incremental"` mode (`3`-day Silver/Gold lookback `2026-11-09`..`2026-11-11` plus `1`-day PVDAQ lag seed `2026-11-08` via `compute_lookback_window`). Selecting `2026-11-11` instead of a historical `2023` date avoids regressing existing DDB watermarks (`2026-11-05`, `2026-10`).
   - **Explicit Validation Boundary:** **A subset incremental run is NOT full end-to-end validation:**
     - Redshift load (`12_publish_redshift-prod`) and Redshift post-load checks are bypassed (`NOT TESTED`).
     - Annual NSRDB workflow (`solar-fleet-annual-nsrdb-prod` / `02_bronze_nsrdb-prod`) is out of scope (`NOT TESTED`).
     - PROD `raw/pvdaq/` (`site_id=2105`) stops at `2023-06-15`, so incremental Gold filtering (`10_gold_energy_loss-prod` & `11_gold_daily_metrics-prod` on `20261109..20261111`) exercises Spark startup, Delta filtering, and idempotent `MERGE` execution with `0` matched generation rows (not newly ingested 2026 PVDAQ intervals).

2. **Ingestion / API Calls, Glue Jobs & Data Writes Triggered:**
   - **Lambdas (`4` total):**
     - `solar-fleet-config-validator-prod`: normalizes `"daily"` workflow parameters and source windows.
     - `APIIngestion` (parallel):
       - `solar-fleet-ingest-nasa-power-prod`: calls NASA POWER API forward from `2026-11-05` through `2026-11-11`, writes raw JSON under `s3://solar-fleet-data-prod-213d3bb7/raw/nasa_power/year=2026/...`, advances DDB `nasa_power/meteorology` watermark.
       - `solar-fleet-ingest-eia-prod`: queries EIA API v2 for prior completed month (`2026-10`), updates `raw/eia/year=2026/...` and DDB `eia/electricity_data` (`watermark_date="2026-10"`).
       - `solar-fleet-ingest-pvdaq-prod`: queries OpenEDI PVDAQ metadata/partitions for registered sites (`10`, `1202`, `1275`, `2105`), syncs `raw/pvdaq/`, and updates DDB `pvdaq/pv_performance` (clearing/updating the stale `RUNNING` status if Lambda completes).
   - **Glue Jobs (`11` distinct jobs, `15` job invocations):**
     - `BronzeProcessing` (parallel): `01_bronze_pvdaq-prod` (`raw/pvdaq/` -> Delta `MERGE` `bronze/pvdaq/`), `03_bronze_nasa_power-prod` (`raw/nasa_power/` -> Delta `MERGE` `bronze/nasa_power/`), `04_bronze_eia-prod` (full `raw/eia/` -> Delta overwrite `bronze/eia/` & `bronze/eia_retail_sales/`).
     - Silver sequential: `05_silver_standardize-prod` (incremental `3`-day `MERGE` into `silver/pv_measurements/`, `silver/nsrdb_hourly/`, `silver/nasa_power_hourly/`, `silver/standardized/`, plus full overwrite of `silver/eia_generation/` & `silver/eia_retail_rates/`), `06_silver_deduplicate-prod` (reads `silver/standardized/` -> Delta `MERGE` `silver/deduplicated/`), `07_silver_enrich-prod` (reads `silver/deduplicated/` -> Delta overwrite `silver/enriched/`).
     - Silver DQ (`5x` `solar-fleet-dq_runner-prod`): `4` parallel branches in `RunMultiSourceDataQuality` (`nsrdb_hourly`, `nasa_power_hourly`, `eia_generation`, `eia_retail_rates`) followed by sequential `RunDataQuality` (`pv_measurements`); writes results to `audit/dq_results/` (and `quarantine/` on Error violations).
     - Gold: `08_gold_dimensions-prod` (overwrites static dimensions + SCD2 `MERGE` `dim_site`), `09_gold_generation-prod` (Delta `MERGE`s 3-day window into `gold/facts/fact_generation_interval/` & `fact_weather_hourly/` + overwrites `fact_eia_state_monthly/` & `fact_utility_rates_monthly/`; **known side-effect in `09_gold_generation.py:485-489`:** overwrites `gold/published/fact_weather_hourly/latest/data/` Parquet export with only the 3-day slice, which does not impact Redshift while bypassed, but requires a full `standard` `09` refresh before Redshift re-enablement), then parallel `10_gold_energy_loss-prod` & `11_gold_daily_metrics-prod` (Delta `MERGE` into `fact_energy_loss`, `fact_plant_daily`, `fact_equipment_performance`, and `gold/lineage/`).
   - **Audit & Alert Writes:** Every Glue job writes DynamoDB (`solar-fleet-audit-log-prod`) and Delta (`audit/pipeline_runs/`) metrics. `NotifySuccess` sends 1 SNS email to `solar-fleet-alerts-prod`.

3. **Required DQ Checks & Objective Pass/Fail Criteria:**
   - **Enforced Silver Rules (`glue/dq/dq_rules.py` `_SILVER_RULES`):** Zero `severity == "Error"` failures across all `5` tables (`nsrdb_hourly`: `utc_timestamp_valid`, `source_system_valid`, `nsrdb_lat_lon_valid`, `nsrdb_ghi_physical_bounds`; `nasa_power_hourly`: `utc_timestamp_valid`, `source_system_valid`, `nasa_lat_lon_valid`, `nasa_no_unsanitized_sentinels`; `eia_generation`: `eia_period_valid`, `eia_state_code_valid`, `source_system_valid`, `eia_generation_consistent`; `eia_retail_rates`: `eia_retail_period_valid`, `eia_retail_state_code_valid`, `eia_retail_price_non_negative`, `source_system_valid`; `pv_measurements`: `utc_timestamp_valid`, `source_system_valid`, `site_id_not_null`, `pvdaq_power_non_negative`, `pvdaq_energy_non_negative`), plus `Warning` checks (`nsrdb_dni_dhi_non_negative`, `nasa_pressure_hpa_bounds`, `pvdaq_poa_irradiance_bounds`).
   - **PASS Criteria:** (a) `solar-fleet-pipeline-prod` finishes `SUCCEEDED` at `PublishSuccess`; (b) all `4` Lambdas and `15` Glue runs finish `SUCCEEDED`; (c) `failing_error_rules == []` across all 5 DQ audit outputs; (d) `NotifySuccess` delivers `"PROD Solar Fleet Pipeline SUCCEEDED (Redshift Bypassed)"` to Gmail; (e) `2018-2026` historical Delta tables remain intact, DDB watermarks do not regress, and `pvdaq/pv_performance` exits stale `RUNNING` state.
   - **FAIL Criteria:** Any transition to `FailureAlert`, any `Error`-severity DQ failure, any repeated/hanging job retry beyond stop threshold, unresolved DDB `RUNNING` failure on `pvdaq`, or unintended loss/corruption of existing multi-year Delta data.

4. **Worker Counts, Concurrency, Retries & Timeouts:**
   - **Glue Sizing & Limits (all 11 jobs):** `GlueVersion = "4.0"`, `WorkerType = "G.1X"` (`1 DPU/worker`), `NumberOfWorkers = 2` (`2 DPU/job`), `MaxConcurrentRuns = 5`, `MaxRetries = 1`, `Timeout = 60 min`.
   - **Peak Concurrent DPU Inside Run:** `BronzeProcessing` (`3 x 2 = 6 DPU`), `RunMultiSourceDataQuality` (`4 x 2 = 8 DPU`, within `MaxConcurrentRuns = 5`), `GoldDependentFacts` (`2 x 2 = 4 DPU`).
   - **Lambda Config:** `config-validator` (`30s / 256 MB`), `nasa-power` (`300s / 512 MB`), `eia` (`300s / 512 MB`), `pvdaq` (`600s / 1024 MB`).
   - **Retries:** Bronze `01/03/04`, Silver `05/06/07`, and Gold `08/09/10/11` combine SFN `Retry MaxAttempts = 2` (`15s` interval, `2.0x` backoff -> up to `3` SFN attempts) with Glue `MaxRetries = 1` (`2` Glue attempts per SFN attempt = **up to `6` Glue runs per failing step**). DQ steps use `0` SFN retries (`1` Glue retry).

5. **Estimated AWS Cost, Assumptions & Overrun Exposure:**
   - **Nominal Estimate:** Using Nov 6 observed PROD runtimes (`1,274` Bronze + `1,010` Silver + `5 * 180 = 900` DQ + `1,648` Gold = **`4,832` DPU-seconds = `1.342` DPU-hours**, noting `05`/`09` may be lower under incremental pruning while `04`/`06`/`07`/`dq_runner` still read full datasets) and assuming standard public `us-east-1` Glue Spark pricing of **`$0.44 / DPU-hour`** `[ASSUMPTION]`, Glue ETL is **`~$0.59`**, plus **`< $0.05`** for 4 Lambdas, ~25 SFN state transitions, S3/KMS requests, DynamoDB, CloudWatch Logs, and 1 SNS message = **`~$0.65` nominal** (`~$0.50–$1.50` expected clean range).
   - **Budget & Cutoff Warning:** **Neither this cost estimate nor AWS Budget alerts act as a hard spending cutoff.** `'My Monthly Cost Budget'` (`$50.00/mo`) is alert-only and is **already breached at `$84.18` actual (`$103.91` forecast)**. Worst-case retry/timeout exposure (`3` SFN x `2` Glue retries at `60`-min timeout = `2.0 DPU-hr` x `$0.44` = `$0.88` per timed-out run, up to **`~$5.28`** for one retrying step or **`~$15–$40+`** if multiple parallel/sequential stages timed out at `60` min) must be guarded by active human/agent monitoring and explicit stop thresholds.

6. **Monitoring, Stop Procedure & Partial-Output / Retry Handling:**
   - **Monitoring & Hard Stop Triggers:** Poll `stepfunctions describe-execution` / `get-execution-history` and `glue get-job-runs` every `60-90s`. Immediately abort if: (a) total elapsed wall-clock runtime exceeds **`45 minutes`** (`prod-run-20261106-recovery-02` completed in `46m 09s` *including* the `678s` Redshift job), (b) any Glue job fails and repeats the same error on retry, or (c) cumulative run DPU-hours approach the user-approved dollar cap.
   - **Two-Step Stop Procedure:** Run `aws stepfunctions stop-execution` on the running execution ARN, **and immediately verify/terminate** any still-`RUNNING`/`STARTING`/`WAITING` Glue child jobs with `aws glue batch-stop-job-run` so no Glue worker continues billing.
   - **Partial-Output & Retry Handling:** Because Delta `MERGE` / SCD2 / table overwrites isolate or preserve `2018-2026` history, partial execution leaves core historical Delta data recoverable. Upon any failure or abort: capture execution history, inspect `audit/pipeline_runs/`, `solar-fleet-ingestion-control-prod`, and `gold/published/fact_weather_hourly/latest/data/` state, and obtain explicit user approval before any retry (never auto-reset watermarks).

---

## 14. Incremental Publication Patch, Affected Regression Verification & Execution-Ready Controlled Run Proposal (`2026-11-12 11:08–11:15+05:30` IST)

> **Status:** Local code fix and targeted regression tests completed. **NOT DEPLOYED and NOT EXECUTED.** Redshift remains bypassed; Secrets Manager and EventBridge schedules remain unchanged; no full Docker rebuild, CodeBuild run, or broad audit performed.

### 14.1 Minimal Patch Closing `09_gold_generation.py` Incremental Publication Issue
- **Root Cause (`glue/gold/09_gold_generation.py`):** In `execution_mode = "incremental"`, `fact_weather_hourly` was filtered to the 3-day `lookback_win`, Delta-`MERGE`d into `s3://<bucket>/gold/facts/fact_weather_hourly/`, and then the filtered 3-day `fact_weather` DataFrame was written directly to `gold/published/fact_weather_hourly/run_{run_id}/data/` and `gold/published/fact_weather_hourly/latest/data/`, which would overwrite the shared `latest/data/` snapshot with a partial 3-day slice.
- **Smallest Correct Fix ([`resolve_weather_publish_dataframe`](glue/gold/09_gold_generation.py#L27-L44) + [`09_gold_generation.py`](glue/gold/09_gold_generation.py#L488-L523)):**
  - Tracks `incremental_merged = True` when the Delta `MERGE` path executes on an existing `fact_weather_hourly` Delta table.
  - Reloads the complete merged Delta table (`spark.read.format("delta").load(weather_path)`) via `resolve_weather_publish_dataframe(...)` before writing both `gold/published/fact_weather_hourly/run_{run_id}/data/` and `gold/published/fact_weather_hourly/latest/data/`.
  - Preserves a complete multi-year Parquet snapshot immediately on every incremental run (no downstream consumer URI change and no reliance on a later `standard` run). Audit metrics still record the incremental batch row count (`fact_weather.count()`).
- **Affected Local Artifact Check:** `glue/gold/09_gold_generation.py` (`35,640` bytes, `sha256: 359b02247df55f9eeba96761611eaebe27041a9aca1c8921204b7bde7aff1da3`) vs deployed `dist/glue_scripts/09_gold_generation.py` (`34,492` bytes). `dist/glue_package.zip` and `dist/glue_package_canary.zip` also bundle `glue/gold/09_gold_generation.py`.
- **Affected Local Regression Test Result (Run After Final Edit):**
  - Command: `.venv\Scripts\python.exe -m pytest tests/unit/test_phase5_incremental_and_acceptance.py tests/unit/test_glue_imports.py tests/unit/test_orc01_safety_contracts.py tests/unit/test_gold_delta_partition_merge.py tests/unit/test_prod_execution_safeguards.py tests/unit/test_lambda_handlers.py -v --tb=short`
  - Result: **`46 passed in 2.51s`** (including new unit test `test_incremental_weather_publish_preserves_complete_snapshot` in [`tests/unit/test_phase5_incremental_and_acceptance.py`](tests/unit/test_phase5_incremental_and_acceptance.py#L335-L374)).

### 14.2 Limited Deployment Scope Requiring Approval Before Upload (`NOT UPLOADED`)
1. Run `python scripts/package_glue.py` locally (`dist/glue_scripts/` + `dist/glue_package.zip` + `dist/glue_package_canary.zip`; no Docker, CodeBuild, or Lambda bundle rebuild).
2. Upload **only** the affected KMS-encrypted Glue assets to `s3://solar-fleet-data-prod-213d3bb7/` (`--sse aws:kms --sse-kms-key-id arn:aws:kms:us-east-1:<AWS_ACCOUNT_ID>:key/386a0a26-e769-4663-985a-ddace33984d2`):
   - `scripts/glue/09_gold_generation.py` (used by `solar-fleet-09_gold_generation-prod`)
   - `scripts/glue/glue_package.zip` (shared `--extra-py-files` zip containing `glue/gold/09_gold_generation.py`)
   - `scripts/glue/canary/glue_package_canary.zip` (optional bundle parity matching `scripts/package_glue.py`)
3. **Excluded:** Zero changes to any other S3 scripts, Lambda functions, Step Functions ASL revisions, Secrets Manager, IAM, Terraform state, EventBridge schedules, or Redshift.

### 14.3 Execution-Ready Proposal (Daily SFN With Redshift Bypassed)
- **Exact Daily SFN & Input JSON:**
  - State machine: `arn:aws:states:us-east-1:<AWS_ACCOUNT_ID>:stateMachine:solar-fleet-pipeline-prod` (`revisionId: 2e3e7952-5972-4420-8bfa-0fbf6c138c50`).
  - Input JSON:
    ```json
    {
      "run_date": "2026-11-11",
      "execution_mode": "incremental"
    }
    ```
  - Verified `ValidateConfig` (`solar-fleet-config-validator-prod`) dry-run output: `run_date = "2026-11-11"`, `date_key = 20261111`, `execution_mode = "incremental"`, `is_canary = false`, `target_site_id = null`; `nasa_power` (`20261111`..`20261111`), `eia` (`2026-10`..`2026-10`), `pvdaq` (`2026-11-11` partition sync).
- **Actual Data Scope & Explicit Limitation:**
  - **NASA POWER (`solar-fleet-nasa-power-ingestion-prod`):** Fetches single UTC day `20261111` (`start_date = end_date = 20261111`) across 4 fleet sites (`96` expected hourly records) -> `raw/nasa_power/year=2026/month=11/day=11/`, advancing `nasa_power/meteorology` watermark to `2026-11-11`.
  - **EIA (`solar-fleet-eia-ingestion-prod`):** Queries prior completed month `2026-10` -> `raw/eia/year=2026/month=10/`, updating `eia/electricity_data` watermark (`2026-10`).
  - **PVDAQ (`solar-fleet-pvdaq-ingestion-prod`):** Queries OEDI S3 (`oedi-data-lake/pvdaq/`) metadata/partitions for registered sites (`10`, `1202`, `1275`, `2105`). Because PROD `raw/pvdaq/` (`site_id=2105`) stops at `2023-06-15`, **fresh PVDAQ Gold calculations (`fact_generation_interval`, `fact_energy_loss`, `fact_plant_daily`, `fact_equipment_performance`) are NOT validated by the proposed `2026-11-11` incremental window (`0` matched `20261109..20261111` PVDAQ rows in `10`/`11`).** Redshift (`12_publish_redshift-prod`) and annual NSRDB (`solar-fleet-annual-nsrdb-prod`) remain bypassed/out of scope.
- **Stale PVDAQ Control Record Behavior Under Normal Code:**
  - `solar-fleet-ingestion-control-prod` currently holds `pvdaq/pv_performance` at `status = "RUNNING"` (`last_run_id = "run-84e67a3c28a9"`, `watermark_date = "2023-06-15"`, `attempt_count = "3"`).
  - Under [`ingestion/pvdaq/lambda_handler.py`](ingestion/pvdaq/lambda_handler.py#L47-L185): `record_run_start` does **not** check or block on existing `status == "RUNNING"` — it overwrites `status = "RUNNING"`, updates `last_run_id` / `start_time`, and increments `attempt_count`. If `committed_count == 0 and failed_count == 0` (when `0` OEDI partitions change), the handler logs `"No partition changes detected; current checkpoints remain intact."` and returns `status: "SUCCESS"` **without clearing `status = "RUNNING"`** (only `committed_count > 0` calls `update_watermark` -> `SUCCESS`, and only exceptions call `record_run_end(..., status="FAILED")`). **We do NOT manually reset DDB and do NOT assume the run clears `RUNNING`.**
- **Expected Writes, Retries, Runtime & Cost:**
  - **Writes:** `4` Lambdas (`raw/` + `ingestion_control`) -> `3` Bronze (`01`/`03` Delta `MERGE`, `04` EIA Delta overwrite) -> `3` Silver (`05` `3`-day incremental `MERGE` + EIA refresh, `06` Delta `MERGE`, `07` Delta overwrite) -> `5` `dq_runner-prod` (`audit/dq_results/`) -> `4` Gold (`08` dimensions + SCD2, `09` Delta `MERGE` `fact_generation_interval` & `fact_weather_hourly` + **full** Delta reload to `gold/published/fact_weather_hourly/{run_<id>,latest}/data/` + EIA Gold tables, `10`/`11` Delta `MERGE` on `20261109..20261111`) -> `NotifySuccess` (1 SNS email to confirmed Gmail).
  - **Retries & Workers:** `15` Glue runs (`11` distinct jobs), all `GlueVersion 4.0`, `2 x G.1X` (`2` DPU each), `MaxConcurrentRuns = 5`, `MaxRetries = 1`, `Timeout = 60 min`; Bronze/Silver/Gold SFN steps add `MaxAttempts = 2` (up to `6` Glue attempts per retrying step; DQ has `0` SFN retries).
  - **Runtime & Cost:** Expected clean runtime **`~25–40 minutes`** (Nov 6 full run with Redshift took `46m 09s`). Nominal baseline cost **`~$0.65` (`$0.50–$1.50` clean range)** based on Nov 6 observed non-Redshift DPU-seconds (`4,832 DPU-s = 1.342 DPU-hrs`, including `5x` `dq_runner`) at assumed `us-east-1` `$0.44 / DPU-hr`, plus `< $0.05` Lambda/SFN/DDB/S3/KMS/Logs/SNS. **Cutoff Warning:** Live AWS `'My Monthly Cost Budget'` (`$50.00` alert limit) is already at **`$84.18` actual (`$103.91` forecast)** and does not stop runs; worst-case retry/timeout exposure could reach `~$5.28` per hung retrying step (`~$15–$40+` across simultaneous timeouts).
- **Practical Two-Step Stop Procedure:**
  1. Monitor `aws stepfunctions describe-execution` / `get-execution-history` and `aws glue get-job-runs` every `60-90s`.
  2. Immediately stop if runtime exceeds **`45 minutes`**, any Glue job fails and repeats the same error on retry, or estimated spend approaches your approved cap:
     - First stop SFN: `aws stepfunctions stop-execution --execution-arn <execution-arn> --cause "Manual cap/abort triggered"`
     - Second check & stop any remaining active Glue child runs (`RUNNING` / `STARTING` / `WAITING`): list run IDs via `aws glue get-job-runs` for active pipeline jobs and call `aws glue batch-stop-job-run --job-name <job> --job-run-ids <id>...` until all child jobs report `STOPPED` / `FAILED` / `SUCCEEDED`.
  3. On stop/failure: preserve evidence, inspect `audit/pipeline_runs/` and `ingestion_control`, and await user approval before any retry.

---

## 15. Limited Patch Deployment, Single Bounded PROD Run & Failure Forensics (`2026-11-12 11:53–12:19+05:30` IST)

> **Final Execution Status:** **`FAILED`** in `RunMultiSourceDataQuality` (`DQSilverNASAPower`) after `19m 50.6s` (`1190.6s`) due to a concurrent Delta write conflict (`MetadataChangedException`) on shared `s3://solar-fleet-data-prod-213d3bb7/audit/dq_results/`. **No automatic retry, rollback, cleanup, manual control-table reset, or additional patch was performed.** Redshift remained **`BYPASSED / NOT EXECUTED`**; fresh PVDAQ Gold calculations remain **`NOT VALIDATED`**.

### 15.1 Limited Patch Deployment & Hash Verification (`11:53:23+05:30` IST)
Packaged locally via `scripts/package_glue.py`, verified `0` active PROD SFN executions beforehand, and uploaded **only** the 3 approved Glue objects to `s3://solar-fleet-data-prod-213d3bb7/` (`--sse aws:kms --sse-kms-key-id arn:aws:kms:us-east-1:<AWS_ACCOUNT_ID>:key/386a0a26-e769-4663-985a-ddace33984d2`; evidence in scratch `patch_deploy_and_prerun.json`):

| S3 Key | Size (bytes) | Verified SHA-256 | Rollback `prev_version_id` | Deployed `new_version_id` |
|---|---:|---|---|---|
| `scripts/glue/09_gold_generation.py` | `35,640` | `359b02247df55f9eeba96761611eaebe27041a9aca1c8921204b7bde7aff1da3` | `1oahEF1.7djzd8v1jA1xSSwbCrA3YzPJ` | `427_07UfetPkCFbNj31oDexedkvAQR0q` |
| `scripts/glue/glue_package.zip` | `158,775` | `eb39a71bcbf9b702c7d820d3fd94de7d9c1bb059ad7c21e8f2d15701c387c92e` | `OHU_xtc33XKdLnG8._60EXFMbrpQjQOo` | `bboDIfJNCmLPXDtdypjOqjmhPfLlvQFp` |
| `scripts/glue/canary/glue_package_canary.zip` | `158,775` | `eb39a71bcbf9b702c7d820d3fd94de7d9c1bb059ad7c21e8f2d15701c387c92e` | `oZhEvn.jIp16ei_XeLeERDjvQdMndOtz` | `kQ.y.8ZmCorkM0vbrRKMyzW5XPLndb8m` |

- Byte-for-byte S3 read-back matched local SHA-256 (`verified_sha256_match = true`) on all 3 objects. Zero Terraform, Lambda, IAM, SFN, secret, or schedule changes were made.

### 15.2 Single Execution & Monitoring Summary
- **Execution ARN:** `arn:aws:states:us-east-1:<AWS_ACCOUNT_ID>:execution:solar-fleet-pipeline-prod:prod-val-20261112-115442`
- **Input:** `{"run_date": "2026-11-11", "execution_mode": "incremental"}` (`revisionId: 2e3e7952-5972-4420-8bfa-0fbf6c138c50`).
- **Timing & Cost:** Started `2026-11-12 11:54:31.342+05:30`, entered `PipelineFailure` / `FAILED` at `12:14:21.923+05:30` (`1190.6s`). Monitored every ~`75s`. Total Glue compute across all `11` child runs: **`3,178.0 DPU-seconds` (`0.883 DPU-hours`) = `~$0.3884` estimated Glue compute** (at assumed `$0.44 / DPU-hr`, plus `< $0.05` Lambda/SFN/DDB/S3/KMS/SNS).
- **Orphaned Child Cleanup Verification:** When SFN transitioned directly to `QuarantineAlert` -> `PipelineFailure` on attempt 0 failure, Glue had already spawned `jr_8b2db168..._attempt_1` (`06:43:57Z`). Monitor immediately invoked `batch_stop_job_run` at `12:15:06+05:30` and verified `attempt_1` reached `STOPPED` (`12:15:12.656+05:30`, `0` active child runs remaining).

### 15.3 Results Breakdown
- **SFN & Lambda Results:**
  - `ValidateConfig` (`solar-fleet-config-validator-prod`): `SUCCEEDED` (`run_id = "run-538271969860"`, `run_date = "2026-11-11"`, `date_key = 20261111`).
  - `IngestEIA` (`solar-fleet-eia-ingestion-prod`): `SUCCEEDED` (`start_period = "2026-10"`, `end_period = "2026-10"`, `records_ingested = 0`, `uploaded_files = []`).
  - `IngestPVDAQ` (`solar-fleet-pvdaq-ingestion-prod`): `SUCCEEDED` (`partitions_discovered = 0`, `partitions_committed = 0`, `partitions_failed = 0`, wrote `raw/pvdaq/metadata/metric_definitions_20261112.json` & `systems_20261112.json`).
  - `IngestNASA` (`solar-fleet-nasa-power-ingestion-prod`): `SUCCEEDED` (`start_date = end_date = "20261111"`, `records_ingested = 96`, wrote 4 site JSONs under `raw/nasa_power/year=2026/month=11/day=11/`).
- **Glue Child Run Results (`11` child runs, all `2 x G.1X`):**
  - `01_bronze_pvdaq-prod`: `SUCCEEDED` (`187s`, `374 DPU-s`, read/wrote `3,934,097`).
  - `03_bronze_nasa_power-prod`: `SUCCEEDED` (`94s`, `188 DPU-s`, read/wrote `216`).
  - `04_bronze_eia-prod`: `SUCCEEDED` (`336s`, `672 DPU-s`, read/wrote `96,330`).
  - `05_silver_standardize-prod`: `SUCCEEDED` (`187s`, `374 DPU-s`, incremental 3-day lookback + EIA, `records_written = 32,206`).
  - `06_silver_deduplicate-prod`: `SUCCEEDED` (`172s`, `344 DPU-s`, `records_read = 3,934,313`, `records_written = 3,934,313`, `quarantined = 0`).
  - `07_silver_enrich-prod`: `SUCCEEDED` (`131s`, `262 DPU-s`, `records_read = 3,934,313`, `records_written = 3,934,313`, `quarantined = 0`).
  - `RunMultiSourceDataQuality` (`4` parallel `solar-fleet-dq_runner-prod` jobs):
    - `nsrdb_hourly`: `SUCCEEDED` (`74s`, `148 DPU-s`, `records_read = 0`, `failed = 0`, `quarantined = 0`).
    - `eia_generation`: `SUCCEEDED` (`122s`, `244 DPU-s`, `records_read = 32,110`, `failed = 0`, `quarantined = 0`).
    - `eia_retail_rates`: `SUCCEEDED` (`112s`, `224 DPU-s`, `records_read = 22,320`, `failed = 0`, `quarantined = 0`).
    - `nasa_power_hourly` (attempt 0): **`FAILED`** (`120s`, `240 DPU-s`, `records_read = 216`, `records_failed = 0`, `records_quarantined = 0`): `MetadataChangedException: The metadata of the Delta table has been changed by a concurrent update. Please try the operation again.` on shared Delta log `s3://solar-fleet-data-prod-213d3bb7/audit/dq_results/` (`readVersion = 2` vs concurrent `WRITE` commit).
    - `nasa_power_hourly` (attempt 1): **`STOPPED`** (`54s`, `108 DPU-s`) via two-step `batch_stop_job_run` after SFN aborted (left one `RUNNING` entry in `solar-fleet-audit-log-prod` from interrupted `attempt_1`).
  - `RunDataQuality` (`pv_measurements`), `08_gold_dimensions-prod`, `09_gold_generation-prod`, `10_gold_energy_loss-prod`, `11_gold_daily_metrics-prod`: **NOT EXECUTED** (`SFN stopped prior to these states`).
- **DQ Results:** All evaluated datasets (`nsrdb_hourly`, `eia_generation`, `eia_retail_rates`, `nasa_power_hourly`) had **`0` DQ rule failures and `0` quarantined rows**; failure was purely the concurrent Delta append collision on `audit/dq_results/` across parallel `dq_runner` branches. `pv_measurements` DQ was not reached.
- **Complete Weather Publication vs Merged Delta Table:** **`NOT EXERCISED`** (`09_gold_generation-prod` did not run; `gold/` had `0` modified objects; `gold/published/fact_weather_hourly/latest/data/` remains intact at its `2026-11-06T12:57:45Z` `11.8 KB` 3-part Parquet snapshot).
- **Historical Data Preservation & Watermark Non-Regression:**
  - Partial writes occurred in `raw/` (`6` new files: 4 `2026-11-11` NASA JSONs + 2 PVDAQ metadata JSONs), `bronze/` (`212` objects), `silver/` (`66` objects), and `audit/` (`50` objects); `quarantine/` had `0` writes and `gold/` had `0` writes. `silver/deduplicated` and `silver/enriched` preserved all historical rows plus the `96` new `2026-11-11` NASA rows (`3,934,217` -> `3,934,313`).
  - Watermarks in `solar-fleet-ingestion-control-prod` did not regress: `nasa_power/meteorology` advanced `2026-11-05 -> 2026-11-11` (`SUCCESS`, `records_processed = 96`), `eia/electricity_data` stayed `2026-10` (`SUCCESS`).
- **Known PVDAQ Stale `RUNNING` Defect (Confirmed Unchanged):** `pvdaq/pv_performance` remains `status = "RUNNING"` (`attempt_count: 3 -> 4`, `last_run_id = "run-538271969860"`, `watermark_date = "2023-06-15"`, `start_time = "2026-11-12T06:24:33.092114+00:00"`), confirming normal code does not clear `RUNNING` when `committed_count == 0 and failed_count == 0`.
- **SNS Delivery:** `QuarantineAlert` (`12:14:21.878+05:30`) successfully invoked `sns:publish` (`HttpStatusCode = 200`, `MessageId = 07fc00e5-97b7-539f-a07f-638af532a5b3`) to `solar-fleet-alerts-prod` (`"Data Quality Threshold Alert: Critical defects detected in PROD pipeline. Records quarantined."` — generic `RunMultiSourceDataQuality` catch message triggered by the Spark `MetadataChangedException`). Actual Gmail inbox receipt cannot be independently read by AWS CLI (`UNCONFIRMED IN MAILBOX / SNS PUBLISH SUCCEEDED`).
- **Fresh PVDAQ Gold Calculations:** **`NOT VALIDATED`** (both due to the `2026-11-11` window and because execution stopped before Gold).
- **Redshift:** **`BYPASSED / NOT EXECUTED`**.

---

## 16. Minimal DQ Serialization & Failure-Notification Fix, Scoped Plan & Next Execution Proposal (`2026-11-12 13:00–13:06+05:30` IST)

> **Live Checkpoint Banner:** `PROD VALIDATION ATTEMPTED — FAILED AT DQ RESULT COMMIT — GOLD NOT EXECUTED — REDSHIFT BYPASSED — NO ACTIVE CHILD RUNS` *(verified at `2026-11-12 12:16+05:30` IST)*.  
> **Pending Local Fix Status:** **PREPARED & VALIDATED LOCALLY ONLY — NOT APPLIED, NOT UPLOADED, NOT EXECUTED.** No container build, CodeBuild run, manual control-table reset, rollback of the `09_gold_generation.py` weather patch, or unrelated hardening was performed.

### 16.1 Minimal Local Fix (`infra/terraform/prod/step_functions.tf`)
1. **Serialize 4 Multi-Source DQ Tasks (`RunMultiSourceDataQuality`):**
   - Converted `Branches` from `4` parallel branches into **`1` single sequential branch** (`StartAt = "DQSilverNSRDB"` -> `DQSilverNASAPower` -> `DQSilverEIAGeneration` -> `DQSilverEIARetail`, `End = true`), preventing concurrent `audit/dq_results/` Delta commits without reducing `solar-fleet-dq_runner-prod`'s `max_concurrent_runs = 5` in `glue.tf`.
   - Preserved `RunMultiSourceDataQuality` effective input (`$`) and output path (`ResultPath = "$.multi_source_dq_result"`), preserved all Glue `--source`, `--layer`, `--table_name`, `--run_date.$`, `--execution_mode.$`, `--environment`, and `--data_lake_bucket` arguments, and isolated each inner task's output via distinct `ResultPath`s (`$.dq_nsrdb_result`, `$.dq_nasa_power_result`, `$.dq_eia_generation_result`, `$.dq_eia_retail_result`) so no Glue job output clobbers `$` inputs for the next task.
   - Downstream transitions `RunMultiSourceDataQuality -> RunDataQuality (pv_measurements) -> GoldDimensions -> GoldGeneration -> GoldDependentFacts -> NotifySuccess` and Redshift bypass remain intact.
2. **Accurate DQ Failure Classification & Alert Wording (`ClassifyDQFailure`, `QuarantineAlert`, `DQTechnicalFailureAlert`):**
   - Routed `Catch` (`States.ALL`, `ResultPath = "$.error"`) on both `RunMultiSourceDataQuality` and `RunDataQuality` to `Choice` state `ClassifyDQFailure`.
   - When `$.error.Cause` is present, string, and matches `*DataQualityCriticalFailureError*` or `*Data Quality Gate Failed*`, routes to `QuarantineAlert` (`"PROD Solar Fleet DQ Threshold FAILED (Records Quarantined)"` with `run_date`, `execution_mode`, and `$.error`).
   - Otherwise (missing/non-string `Cause` or technical/runtime errors such as `MetadataChangedException`), `Default` routes to `DQTechnicalFailureAlert` (`"PROD Solar Fleet Pipeline FAILED (DQ Stage Technical Error)"`), reporting the Silver DQ stage + `$.run_date` + `$.execution_mode` + actual `$.error` while explicitly stating no DQ rule violation or quarantine was reported by this failure.

### 16.2 Targeted Regression Tests & Saved Plan Validation
- **Targeted Tests (Run After Final Edit):**
  - Added [`test_prod_sfn_serialized_dq_chain_notifications_and_redshift_bypass`](tests/unit/test_phase1_multi_source_dq.py#L375-L469) in [test_phase1_multi_source_dq.py](tests/unit/test_phase1_multi_source_dq.py).
  - Command: `.venv\Scripts\python.exe -m pytest tests/unit/test_phase1_multi_source_dq.py tests/unit/test_phase3_sfn_monitoring.py tests/unit/test_dq_gate_and_dag.py tests/unit/test_phase5_incremental_and_acceptance.py -v --tb=short`
  - Observed result: **`25 passed in 2.07s`**.
- **Saved Plan & Dependency Inspection (`infra/terraform/prod/`):**
  - `terraform validate` -> `Success! The configuration is valid.`
  - `terraform plan "-target=aws_sfn_state_machine.pipeline" "-out=tfplan_dq_serialize_scoped" -no-color` -> **`Plan: 0 to add, 1 to change, 0 to destroy.`**
  - **Saved Plan File & Hash:** `infra/terraform/prod/tfplan_dq_serialize_scoped` (`72,715` bytes, `sha256: 33c9a006ad8c9da8dac00ec4fd872076274687defda6f76f41cdf8df1eb0c47b`).
  - **Actual `resource_changes` Inspected (`tfplan_dq_serialize_scoped.json`):** Only `aws_sfn_state_machine.pipeline` (`["update"]`); all referenced dependencies (`aws_iam_role.stepfunctions_role`, `aws_kms_key.prod_key`, `aws_s3_bucket.prod_bucket`, `aws_sns_topic.alerts`, `random_id.prod_suffix`) are `["no-op"]`.
  - **AWS Step Functions ASL Definition Validation:** `aws stepfunctions validate-state-machine-definition` on rendered `definition` returned exit code `0`, `result: "OK"`, `diagnostics: []`.

### 16.3 Follow-Up Execution Proposal (`NOT APPROVED / NOT EXECUTED`)
- **Why Fresh `start-execution` Is Required (Not SFN Redrive):** Step Functions Redrive (`redrive-execution`) replays the **original** immutable ASL revision attached to `prod-val-20261112-115442` (which still runs the 4 DQ branches in parallel). After applying `tfplan_dq_serialize_scoped`, a **brand-new** `aws stepfunctions start-execution` on `solar-fleet-pipeline-prod` is required so the new serialized definition runs.
- **Rerun Idempotency & Pre-Existing Artifacts (No Manual Cleanup Needed):**
  - `09_gold_generation.py`, `glue_package.zip`, and `canary/glue_package_canary.zip` remain deployed in S3 (`Section 15.1`).
  - Stale `pvdaq/pv_performance` `status = "RUNNING"` (`attempt_count = 4`, `watermark_date = "2023-06-15"`) and the interrupted `attempt_1` `RUNNING` row (`run_id = 14c040f3-28a8-4a9c-9046-9473b273c337`) in `solar-fleet-audit-log-prod` remain documented and untouched; neither blocks rerun (`record_run_start` increments `attempt_count` cleanly; `AuditLogger` creates a fresh UUID `run_id`).
  - With `{"run_date": "2026-11-11", "execution_mode": "incremental"}`: `IngestNASA` idempotently overwrites `2026-11-11` raw JSONs keeping `watermark_date = "2026-11-11"`; `IngestEIA` checks `2026-10`; Bronze (`01`/`03`) and Silver (`05` `3`-day lookback `2026-11-09..11`, `06` deduplication) execute idempotent Delta `MERGE` preserving all `3,934,313` rows with `0` duplicates; serialized `RunMultiSourceDataQuality` eliminates concurrent `audit/dq_results/` commits; Gold (`08` -> `09` -> `10`/`11`) exercises the deployed weather-publication fix for the first time while leaving Redshift bypassed (`10`/`11` process `0` matched `20261109..11` PVDAQ rows, so fresh PVDAQ Gold calculations remain `NOT VALIDATED`).
- **Prior Spend vs Follow-Up Runtime & Incremental Cost:**
  - **Prior Today's Validation Spend (Run #1, failed at `19m 50.6s`):** **`~$0.39`** Glue compute (`3,178.0` DPU-s / `0.883` DPU-hrs at assumed `$0.44 / DPU-hr`, plus `< $0.05` Lambda/SFN/DDB/S3/KMS/SNS). *(Account MTD budget alert was already `$84.18` prior to today's run.)*
  - **Next Follow-Up Run Incremental Estimate:** Clean wall-clock runtime **`~30–40 minutes`** (`~5` minutes longer than parallel DQ because the 4 sequential DQ tasks took `74s + 120s + 122s + 112s = 428s` vs `~128s` parallel, plus `RunDataQuality` and Gold `08`–`11`); estimated incremental Glue compute **`~4,400–5,200` DPU-s (`1.22–1.44` DPU-hrs) = `~$0.54–$0.65` (`~$0.55–$1.50` realistic clean range)** including Lambda/SFN/DDB/S3/KMS/SNS (`45`-min + two-step SFN/Glue child stop guardrails remain active; estimates are not a spending cutoff).

---

## 17. Scoped SFN Apply & Follow-Up Bounded Validation Run #2 (`2026-11-12 13:25–14:04+05:30` IST)

> **Checkpoint Status:** `SFN DQ-SERIALIZATION APPLIED (rev 54e3efcd) — MULTI-SOURCE DQ PASSED — HALTED ON REAL PVDAQ DQ GATE (2 QUARANTINED) — GOLD NOT EXECUTED — REDSHIFT BYPASSED — 0 ACTIVE CHILD RUNS`  
> Stopped cleanly after this single follow-up attempt. **No automatic relaunch, recovery, manual control reset, Redshift enablement, or additional patch was executed.**

### 17.1 Verified Scoped Plan Apply & Definition Check (`13:25–13:26+05:30` IST)
- Pre-apply checks verified exact saved plan SHA-256 (`33c9a006ad8c9da8dac00ec4fd872076274687defda6f76f41cdf8df1eb0c47b`), planned scope (`[{"address": "aws_sfn_state_machine.pipeline", "actions": ["update"]}]`), `0` active SFN executions, and `0` active PROD Glue child runs. State backups saved in scratch (`prod_terraform.tfstate.pre_dq_serialize_20261112.bak` and `post_dq_serialize_20261112.bak`, post-apply `sha256: 4e9b2c0f9ff351a74bd14d74561ae4c979cfb488980a28370ef5c98dfbd27b2a`).
- `terraform apply "tfplan_dq_serialize_scoped"` -> **`Apply complete! Resources: 0 added, 1 changed, 0 destroyed.`**
- Post-apply live `describe-state-machine` verified new `revisionId = 54e3efcd-1ced-4a76-a74f-f0ed24acdad2`, `1` sequential multi-source DQ branch (`DQSilverNSRDB -> DQSilverNASAPower -> DQSilverEIAGeneration -> DQSilverEIARetail`), `ClassifyDQFailure` alert router, and Redshift bypassed.

### 17.2 Fresh Execution (`start-execution`) & Outcomes
- **Execution ARN:** `arn:aws:states:us-east-1:<AWS_ACCOUNT_ID>:execution:solar-fleet-pipeline-prod:prod-val-20261112-132625` (fresh `start-execution`, NOT redrive of Run #1).
- **Input:** `{"run_date": "2026-11-11", "execution_mode": "incremental"}`.
- **Timing:** Started `13:26:14.824+05:30`, entered `PipelineFailure` / `FAILED` at `13:56:24.633+05:30` (`1809.8s` = `30m 09.8s`). Stopped well below the `45`-min and `$3.00` limits.
- **Stage Outcomes:**
  - **Lambdas (`4/4` `SUCCEEDED`):** `ValidateConfig`, `IngestNASA`, `IngestEIA`, `IngestPVDAQ`.
  - **Bronze & Silver (`6/6` `SUCCEEDED`):** `01_bronze_pvdaq` (`190s` / `380 DPU-s`), `03_bronze_nasa_power` (`96s` / `192 DPU-s`), `04_bronze_eia` (`305s` / `610 DPU-s`), `05_silver_standardize` (`254s` / `508 DPU-s`), `06_silver_deduplicate` (`198s` / `396 DPU-s`), `07_silver_enrich` (`132s` / `264 DPU-s`, `3,934,313` rows).
  - **Multi-Source Sequential DQ (`4/4` `SUCCEEDED` — Concurrency Bug Resolved):**
    1. `DQSilverNSRDB` (`nsrdb_hourly`): `SUCCEEDED` (`68s`, `136 DPU-s`, `0` rows, `0` quarantined).
    2. `DQSilverNASAPower` (`nasa_power_hourly`): `SUCCEEDED` (`114s`, `228 DPU-s`, `216` rows, `0` quarantined).
    3. `DQSilverEIAGeneration` (`eia_generation`): `SUCCEEDED` (`101s`, `202 DPU-s`, `32,110` rows, `0` quarantined).
    4. `DQSilverEIARetail` (`eia_retail_rates`): `SUCCEEDED` (`73s`, `146 DPU-s`, `22,320` rows, `0` quarantined).
    - Zero `MetadataChangedException` conflicts on `audit/dq_results/`.
  - **PVDAQ Silver DQ Gate (`RunDataQuality` -> `pvdaq/silver/pv_measurements`) — REAL DATA DEFECT CAUGHT:**
    - Attempt 0 (`121s`, `242 DPU-s`): **`FAILED`** after scanning `3,934,097` rows and quarantining **`2` critical rule violations** under `(pvdaq_power_non_negative, pvdaq_energy_non_negative)` into `s3://solar-fleet-data-prod-213d3bb7/quarantine/pvdaq/`, raising `DataQualityCriticalFailureError`.
    - Attempt 1 (`72s`, `144 DPU-s`): Glue auto-retry started at `13:55:51+05:30` after SFN already halted; monitor invoked `batch_stop_job_run` (`13:57:17+05:30`) and verified terminal `STOPPED` (`13:57:51+05:30`; `0` remaining active Glue runs in PROD). *(Note: both attempts logged `2` quarantined rows to `quarantine/pvdaq/`.)*
  - **Gold (`08`–`11`):** **NOT EXECUTED** (`0` modified objects in `gold/`).

### 17.3 Verification Checklist
- **Complete Weather Snapshot Publication:** **`NOT EXERCISED`** (execution halted cleanly at `RunDataQuality` before Gold; `gold/published/fact_weather_hourly/latest/data/` remains intact at its `2026-11-06T12:57:45Z` `11.8 KB` Parquet snapshot).
- **Historical Preservation & Watermark Non-Regression:** `silver/deduplicated` & `silver/enriched` preserved all `3,934,313` rows (`3,934,217` historical + `96` `2026-11-11` NASA rows). `nasa_power/meteorology` = `2026-11-11` (`SUCCESS`, `96` rows); `eia/electricity_data` = `2026-10` (`SUCCESS`).
- **SNS Publish Result:** `ClassifyDQFailure` accurately routed `DataQualityCriticalFailureError` to `QuarantineAlert`, which invoked `sns:publish` (`HttpStatusCode = 200`, `MessageId = b7586d09-853e-5efa-a997-0e66ff4e87d2`, Subject: `"PROD Solar Fleet DQ Threshold FAILED (Records Quarantined)"`). Actual inbox delivery to Gmail cannot be confirmed via AWS CLI (`SNS PUBLISH SUCCEEDED / INBOX RECEIPT NOT CONFIRMED FROM CLI`).
- **Known PVDAQ Limitations:**
  1. `pvdaq/pv_performance` remains `status = "RUNNING"` in `solar-fleet-ingestion-control-prod` (`attempt_count: 4 -> 5`, `last_run_id = "run-cbeb61509ebe"`, `watermark_date = "2023-06-15"`).
  2. PROD `raw/pvdaq/` stops at `2023-06-15` (`site_id=2105`); legacy negative power/energy readings (`2` rows across `3,934,097`) in `silver/pv_measurements/` now trip the Nov 11 hardened `dq_rules.py` `Error` rules.
  3. Fresh PVDAQ Gold calculations remain **`NOT VALIDATED`**; Redshift remains **`BYPASSED / NOT EXECUTED`**.
- **Estimated Spend & Active Children:** Run #2 Glue compute = **`3,448.0` DPU-seconds (`0.958` DPU-hrs) = `~$0.4214`** (at assumed `$0.44 / DPU-hr`, plus `< $0.05` Lambda/SFN/DDB/S3/KMS/SNS) — well inside the `$3.00` follow-up allowance (`Run #1` earlier was `~$0.3884`). Verified **`0` active child Glue runs** across all PROD jobs (`active_prod_glue_runs = []`).

---

## 18. Quarantine Forensics, Local PVDAQ Sanitization Fix & Historical Repair Plan (`2026-11-12 14:45–17:20+05:30` IST)

> **Status:** **LOCAL IMPLEMENTATION & TARGETED TESTING COMPLETE — NOT DEPLOYED TO AWS — NOT EXECUTED**  
> **Live AWS Environment Unchanged:** No S3 upload, Glue/SFN execution, S3/quarantine deletion, DDB reset, DQ rule relaxation, or Redshift change occurred.

### 18.1 Forensic Separation & Read-Only Quarantine Root Cause (`14:45+05:30` IST)
- **Run #1 vs Run #2 Distinction:**
  - **Run #1 (`prod-val-20261112-115442`, `11:54–12:14` IST):** Executed *before* `tfplan_dq_serialize_scoped` apply; failed technically on parallel `audit/dq_results/` Delta commit collision (`MetadataChangedException` on `DQSilverNASAPower`, `0` DQ rule failures).
  - **Run #2 (`prod-val-20261112-132625`, `13:26–13:56` IST):** Executed *after* `tfplan_dq_serialize_scoped` apply (`revisionId = 54e3efcd-1ced-4a76-a74f-f0ed24acdad2`); all 4 serialized multi-source DQ checks **`SUCCEEDED`**, and `RunDataQuality` (`pvdaq/silver/pv_measurements`, `3,934,097` rows) halted cleanly on a pre-existing historical PVDAQ defect.
- **Quarantine Inspection (`s3://solar-fleet-data-prod-213d3bb7/quarantine/pvdaq/`):**
  - Read-only inspection of `_delta_log/00000000000000000000.json` and Parquet files confirmed **`1` physical bad row** (logged twice across `attempt 0` and pre-stop `attempt 1`):
    - `site_id="2105"`, `system_id="2105"`, `equipment_id="2105_inv05"`, `event_timestamp_utc="2020-07-23T16:38:08Z"`, `year=2020`, `month=7`
    - `ac_power_kw = -3.29637e+25`, `dc_power_kw = None`, `energy_kwh = -9.156583333333333e+21` (`energy_derivation_method = "POWER_INTEGRATION"`), `module_temp_c = 49.9055`
    - `data_quality_flag = "METER_RESET"`, `quarantine_reason = "pvdaq_power_non_negative; pvdaq_energy_non_negative"`
  - Root cause in [`glue/silver/05_silver_standardize.py`](../../glue/silver/05_silver_standardize.py): `standardize_pvdaq` passed negative/non-finite `raw_ac_power` straight into `ac_power_kw`, and on a `METER_RESET` interval (`meter_delta < 0`) computed `integrated_energy = coalesce(ac_power_kw, 0.0) * delta_hours = -3.29637e+25 * (1/3600) = -9.156583333333333e+21` kWh.

### 18.2 Local Source-Correct Sanitization Fix & Targeted Regression Coverage
- **Modified Runtime File:** [`glue/silver/05_silver_standardize.py`](../../glue/silver/05_silver_standardize.py) (`standardize_pvdaq`, `32,054` bytes, `sha256: 1fca648df90c9e0c9a7e6acee9da81fa66d92758b35bed0a6791bc7c857eefd4`):
  - **Source & DQ Contract Respect:** `bronze/pvdaq` raw values and `glue/dq/dq_rules.py` `Error` rules (`pvdaq_power_non_negative`, `pvdaq_energy_non_negative`) remain **unchanged** (no rule relaxation to `Warning`). Negative and non-finite (`NaN`, `+/-Inf`) `raw_ac_power` readings sanitize to `ac_power_kw = NULL` in Silver (never coerced to `0.0`).
  - **Valid Readings & Meter-Derived Energy Preserved:** Valid `0.0` / positive power (`> 5000 W -> kW`) and valid cumulative meter progression (`meter_delta >= 0`, `METER_DELTA`) remain intact even when instantaneous power is invalid.
  - **No Invalid Integrated Energy:** When power is invalid and no valid `meter_delta >= 0` exists, `integrated_energy = NULL`, `energy_kwh = NULL` (never negative or silently `0.0`), and `energy_derivation_method = "INVALID_POWER"`.
  - **Anomaly & Reset Preservation:** Legitimately missing (`NULL`) power and valid-power `METER_RESET` behavior remain unchanged; `data_quality_flag` appends `"|NEGATIVE_AC_POWER"` / `"|NON_FINITE_AC_POWER"` onto non-`VALID` base flags (yielding `"METER_RESET|NEGATIVE_AC_POWER"` on the `2020-07-23T16:38:08Z` row so `"METER_RESET"` is preserved).
- **Added Regression Tests:** [`tests/unit/test_pvdaq_sanitization.py`](../../tests/unit/test_pvdaq_sanitization.py) (executes real `standardize_pvdaq` using an **in-memory Python PySpark/Window shim** + SQLite `evaluate_records_single_pass` + Python Delta `MERGE` key simulator; **NOT real PySpark/JVM or Delta Engine**, which are absent in `.venv`).
- **Observed Targeted Test Run (`17:18+05:30` IST):** `76 passed in 1.51s` across `test_pvdaq_sanitization.py`, `test_eav_preservation.py`, `test_business_rules.py`, `test_unit_utils.py`, `test_phase1_multi_source_dq.py`, `test_phase5_incremental_and_acceptance.py`, and `test_glue_imports.py`.

### 18.3 Limited Patch Scope & Bounded Historical Repair Plan (`NOT DEPLOYED / NOT EXECUTED`)
- **Required Patch Deployment Scope (Requires Explicit Approval):** Rebuild `dist/glue_package.zip` and upload only `scripts/glue/05_silver_standardize.py`, `scripts/glue/glue_package.zip`, and `scripts/glue/canary/glue_package_canary.zip` with S3 VersionId backup & SHA-256 verification (no Terraform/SFN/Lambda/IAM/secret/schedule changes).
- **Smallest Historical Silver Repair (`2020-07-23`):**
  - Run `solar-fleet-silver-standardize-prod` with `--environment prod --run_date 2020-07-23 --data_lake_bucket solar-fleet-data-prod-213d3bb7 --source_target pvdaq_only --execution_mode incremental --lookback_days 1` -> reads `bronze/pvdaq/` from `seed_start_utc=2020-07-22T00:00:00Z` (`boundary_pad_days=1`) for `Window.lag()`, filters target output to `2020-07-23`, Delta-`MERGE`s (`year IN (2020)`) into `silver/pv_measurements/` and `silver/standardized/` (leaving `solar-fleet-ingestion-control-prod` watermarks untouched), then validate with `solar-fleet-data-quality-prod` (`source=pvdaq, table_name=silver/pv_measurements`).
- **Downstream Silver & Historical Gold Impact:**
  - `06_silver_deduplicate` (full `MERGE`) and `07_silver_enrich` (full overwrite) automatically propagate repaired `2020-07-23` Silver rows into `silver/deduplicated/` and `silver/enriched/`.
  - **CRITICAL:** A `run_date="2026-11-11", execution_mode="incremental"` Gold run filters strictly to `target_date_keys = [20261109, 20261110, 20261111]` and **does NOT repair July `2020` (`date_key = 20200723`) rows** in `fact_generation_interval`, `fact_energy_loss`, `fact_plant_daily`, `fact_equipment_performance`, or `gold/lineage_bridge/`. Historical Gold repair for `2020-07-23` requires separate targeted runs (`09_gold_generation-prod` with `--table_target generation_only --run_date 2020-07-24 --execution_mode incremental --lookback_days 2` to cover the full `Pacific/Honolulu` `UTC-10` local day, followed by `10_gold_energy_loss-prod` and `11_gold_daily_metrics-prod` with `--target_date_key 20200723 --lookback_days 1`).

---

## 19. Approved Limited Patch Deployment, `2020-07-23` Silver Repair & PVDAQ Silver DQ Pass (`2026-11-12 17:28–17:40+05:30` IST)

> **Approved Batch Scope:** Limited Glue patch deployment (`3` S3 keys) + `solar-fleet-05_silver_standardize-prod` (`2020-07-23` `pvdaq_only` incremental `lookback_days=1`) + `solar-fleet-dq_runner-prod` (`pvdaq/silver/pv_measurements`) inside **`$1.00`** monitored allowance.  
> **Not Approved / Not Executed:** Full SFN validation run, `06`/`07` manual trigger, historical Gold repair (`09`/`10`/`11`), quarantine deletion, DDB control/audit reset, DQ relaxation, or Redshift enablement.

### 19.1 Pre-Execution Verification & Limited S3 Deployment (`17:29–17:30+05:30` IST)
- Confirmed `0` active Glue runs across all 13 PROD jobs and `0` active SFN executions (`solar-fleet-pipeline-prod`, `solar-fleet-nsrdb-annual-prod`); resolved live job names `solar-fleet-05_silver_standardize-prod` and `solar-fleet-dq_runner-prod` (`G.1X`, `2` workers, `MaxRetries=1`).
- Rebuilt bundles locally via `scripts/package_glue.py`, confirming `glue_package.zip` retains the Nov 12 [`09_gold_generation.py`](../../glue/gold/09_gold_generation.py) weather-publication fix (`sha256: 359b02247df55f9eeba96761611eaebe27041a9aca1c8921204b7bde7aff1da3`), and uploaded only 3 SSE-KMS objects (`Verified SHA-256 Match = true` on S3 readback):
  - `scripts/glue/05_silver_standardize.py`: `32,054` bytes, `sha256: 1fca648df90c9e0c9a7e6acee9da81fa66d92758b35bed0a6791bc7c857eefd4`, prev `Cr2PM3gSFCulBR4RnYfzOu7gRaCALhnp` -> new `RqeSJFdEjPMTlxOYpuP8BglvwWfrMeae`
  - `scripts/glue/glue_package.zip`: `159,211` bytes, `sha256: 285e8038378f5f086a530b1991ab76742044f530087cd0337e36085ee00b7242`, prev `bboDIfJNCmLPXDtdypjOqjmhPfLlvQFp` -> new `TwdKwGaCR4gtLxWrArFJ3gmy6NQTAz7z`
  - `scripts/glue/canary/glue_package_canary.zip`: `159,211` bytes, `sha256: 285e8038378f5f086a530b1991ab76742044f530087cd0337e36085ee00b7242`, prev `kQ.y.8ZmCorkM0vbrRKMyzW5XPLndb8m` -> new `62DscdbxTFG86JwhqshoVM7RZosCMIB2`

### 19.2 `solar-fleet-05_silver_standardize-prod` Bounded Repair (`17:30–17:35+05:30` IST)
- **Run ID:** `jr_5bc00ed5b77716d6985f133683c449e43185e444fdc2edfc382c4e67aea443f7` (`Attempt = 0`, `G.1X`, `2` workers)
- **Arguments:** `--environment prod --run_date 2020-07-23 --data_lake_bucket solar-fleet-data-prod-213d3bb7 --source_target pvdaq_only --execution_mode incremental --lookback_days 1`
- **Outcome:** **`SUCCEEDED`** in `176s` (`352.0` DPU-s = **`~$0.0430`** estimated Glue compute).
- **Post-Repair Delta & Watermark Verification:**
  - `silver/pv_measurements/`: Delta commit `6 -> 7` (`00000000000000000006.json`), modifying **only** `year=2020/month=7`.
  - Exact row counts preserved: `76,448` rows in `year=2020/month=7` (`2,466` on `2020-07-23`, `73,982` other July days), `0` duplicate keys, `0` remaining negative power/energy rows.
  - Repaired target row (`site_id="2105", equipment_id="2105_inv05", event_timestamp_utc="2020-07-23T16:38:08"`): `ac_power_kw = None`, `dc_power_kw = None`, `energy_kwh = None`, `energy_derivation_method = "INVALID_POWER"`, `data_quality_flag = "METER_RESET|NEGATIVE_AC_POWER"`, `module_temp_c = 49.9055`, `is_daytime = false`.
  - Sample outside-scope partitions (`year=2020/month=8`, `year=2023/month=6`) verified byte/timestamp unchanged; `silver/standardized/` latest commit touched only `source_system=pvdaq/year=2020`; `solar-fleet-ingestion-control-prod` watermarks (`pvdaq=2023-06-15`, `nasa_power=2026-11-11`, `eia=2026-10`) remained **unchanged**.

### 19.3 `solar-fleet-dq_runner-prod` Verification (`17:35–17:39+05:30` IST)
- **Run ID:** `jr_34be4697b5be182c6fb85928c6e5a6cfb9f953c9498d262f75ef32a25c645dd0` (`Attempt = 0`, `G.1X`, `2` workers)
- **Arguments:** `--source pvdaq --layer silver --table_name pv_measurements --run_date 2020-07-23 --execution_mode incremental --environment prod --data_lake_bucket solar-fleet-data-prod-213d3bb7`
- **Outcome:** **`SUCCEEDED`** in `153s` (`306.0` DPU-s = **`~$0.0374`** estimated Glue compute).
- **Full-Table DQ Result (`3,934,097` rows scanned in `silver/pv_measurements/`):** All `6` applicable rules passed **`3,934,097 / 3,934,097` (`pass_rate = 1.0`, `fail_count = 0`)**, including `Error` rules `pvdaq_power_non_negative` and `pvdaq_energy_non_negative`. Historical `quarantine/pvdaq/` stayed untouched (`2` Delta commits).
- **Batch Spend & Remaining Active Runs:** Total estimated Glue compute = `658.0` DPU-s (`0.183` DPU-hrs) = **`~$0.0804`** (`$0.0430 + $0.0374` at `$0.44 / DPU-hr`, well inside `$1.00` limit) + negligible S3/DDB/CW overhead. Remaining active PROD Glue runs = **`[]` (`0`)**.

### 19.4 Remaining Downstream Repair Status (Pending Next Decision)
- **`silver/pv_measurements/` & `silver/standardized/`:** **REPAIRED & DQ-VERIFIED (`2020-07-23`)**.
- **Downstream Silver (`silver/deduplicated/`, `silver/enriched/`):** **PENDING PROPAGATION** (`06`/`07` not run in this batch; will propagate `2020-07-23` automatically during the next `06`/`07` or `2026-11-11` SFN run).
- **Downstream Gold (`fact_generation_interval/`, `fact_energy_loss/`, `fact_plant_daily/`, `fact_equipment_performance/`, `gold/lineage_bridge/`):** **NOT REPAIRED FOR `2020-07-23`** (historical July `2020` Gold partitions remain untouched unless targeted `2020-07-23` Gold repair runs `09`/`10`/`11` are approved; a `2026-11-11` incremental SFN run will only validate `20261109..20261111` + `09` weather publication). Redshift remains **`BYPASSED`**.

---

## 20. Bounded SFN Validation Run #3 (`prod-val-20261112-174801`) — `SUCCEEDED` (`2026-11-12 17:47–18:40+05:30` IST)

> **Execution Outcome:** **`SUCCEEDED`** (Fresh `start-execution` on deployed sequential-DQ definition `revisionId = 54e3efcd-1ced-4a76-a74f-f0ed24acdad2`, NOT a redrive).  
> **Approved Scope:** `{"run_date": "2026-11-11", "execution_mode": "incremental"}` inside `$3.00` monitored allowance, Redshift bypassed.

### 20.1 Execution Summary, All 5 DQ Gates & Gold Job Outcomes
- **Execution ARN:** `arn:aws:states:us-east-1:<AWS_ACCOUNT_ID>:execution:solar-fleet-pipeline-prod:prod-val-20261112-174801`
- **Timing:** `17:47:51.319+05:30` -> `18:25:49.035+05:30` (`2,277.7s` = **`37m 57.7s`**, under `45m` guardrail).
- **Child Jobs (`15/15` `SUCCEEDED`, `Attempt = 0` across all jobs):**
  - **Bronze (`3/3`):** `01_bronze_pvdaq` (`215s`, `430 DPU-s`), `03_bronze_nasa_power` (`122s`, `244 DPU-s`), `04_bronze_eia` (`336s`, `672 DPU-s`).
  - **Silver (`3/3`):** `05_silver_standardize` (`184s`, `368 DPU-s`), `06_silver_deduplicate` (`194s`, `388 DPU-s`), `07_silver_enrich` (`125s`, `250 DPU-s`).
  - **Sequential Multi-Source DQ (`4/4`):**
    1. `DQSilverNSRDB` (`nsrdb/silver/nsrdb_hourly`): `72s` (`144 DPU-s`), **`SUCCEEDED`** (empty `nsrdb_hourly` table early return; `0` audit rows written).
    2. `DQSilverNASAPower` (`nasa_power/silver/nasa_power_hourly`): `121s` (`242 DPU-s`), **`SUCCEEDED`**, `5/5` rules passed **`216 / 216`** (`fail_count=0`).
    3. `DQSilverEIAGeneration` (`eia/silver/eia_generation`): `99s` (`198 DPU-s`), **`SUCCEEDED`**, `4/4` rules passed **`32,110 / 32,110`** (`fail_count=0`).
    4. `DQSilverEIARetail` (`eia_retail/silver/eia_retail_rates`): `99s` (`198 DPU-s`), **`SUCCEEDED`**, `4/4` rules passed **`22,320 / 22,320`** (`fail_count=0`).
  - **PVDAQ Silver DQ Gate (`RunDataQuality` -> `pvdaq/silver/pv_measurements`):** `88s` (`176 DPU-s`), **`SUCCEEDED`**, `6/6` rules passed **`3,934,097 / 3,934,097`** (`fail_count=0`, including `Error` rules `pvdaq_power_non_negative` & `pvdaq_energy_non_negative`).
  - **Gold (`4/4`):** `08_gold_dimensions` (`117s`, `234 DPU-s`), `09_gold_generation` (`179s`, `358 DPU-s`), `10_gold_energy_loss` (`130s`, `260 DPU-s`, `--target_date_key 20261111`), `11_gold_daily_metrics` (`139s`, `278 DPU-s`, `--target_date_key 20261111`).
  - **Redshift (`12_publish_redshift`):** **`BYPASSED / NOT EXECUTED`**.

### 20.2 Verified Post-Run Integrity Checks
- **Repaired `2020-07-23T16:38:08Z` (`2105_inv05`) Propagation Through `06`/`07`:**
  - `silver/pv_measurements/` (`05`): retains `ac_power_kw = None`, `energy_kwh = None`, `energy_derivation_method = "INVALID_POWER"`, **`data_quality_flag = "METER_RESET|NEGATIVE_AC_POWER"`**, `is_daytime = False`.
  - `silver/deduplicated/` (`06`) & `silver/enriched/` (`07`): scanned matching row in full `3,934,313`-row tables -> confirmed `ac_power_kw = None`, `dc_power_kw = None`, `energy_kwh = None` (`is_daytime = False` in `enriched`). *(Note: `05`'s 11-column unified `silver/standardized/` contract omits `data_quality_flag` & `energy_derivation_method`, so those flag columns reside on primary `silver/pv_measurements/` while corrected `NULL`s and `is_daytime=False` propagate through `06`/`07`.)*
- **Published Weather Snapshot Completeness (Whole-Table Delta vs Published):**
  - `gold/facts/fact_weather_hourly/` (`_delta_log/00000000000000000004.json`): `216` rows, `216` unique `(weather_location_key, event_timestamp_utc, source_system)` keys, `0` duplicates, `5` `date_key`s (`20230615..20261111`), locations `{1: 48, 2: 48, 3: 48, 4: 72}`, `nasa_power=216`.
  - `gold/published/fact_weather_hourly/latest/data/` (`5` Parquet files written `2026-11-12T12:50:28Z`): **`216` rows**, identical `216` unique keys (`keys_in_delta_missing_from_published = 0`, `keys_in_published_missing_from_delta = 0`), identical `5` `date_key`s (`20230615..20261111`) & per-location counts. Live-verifies [`09_gold_generation.py`](../../glue/gold/09_gold_generation.py) weather-publication fix.
- **Historical Preservation (Whole-Table Stats vs Partition Sample):**
  - Whole-table Delta `numRecords` stats: `silver/pv_measurements/` = `3,934,097`; `silver/deduplicated/` = `3,934,313`; `silver/enriched/` = `3,934,313`; `gold/facts/fact_generation_interval/` = `3,419,153` (`latest_commit` stayed `2026-11-06T12:46:07.809Z`); `fact_energy_loss/` = `1,798`; `fact_plant_daily/` = `1,798`; `fact_equipment_performance/` = `20,471`.
  - Sampled `date_key=20200723` Gold partition files retained original `2026-11-04`/`2026-11-06` modification timestamps across all 4 PVDAQ Gold tables.
- **Ingestion Watermarks (`solar-fleet-ingestion-control-prod`):** Zero regression (`nasa_power/meteorology = 2026-11-11`, `eia/electricity_data = 2026-10`, `pvdaq/pv_performance = 2023-06-15`, `attempt_count: 5 -> 6`, `status = RUNNING`).
- **SNS Publication:** `NotifySuccess` returned `HttpStatusCode = 200`, `MessageId = ca75cd12-c56b-58b6-b6fc-ae7d7cffd946` *(actual inbox receipt not confirmable via AWS CLI)*.
- **Estimated Spend & Active Runs:** Total Glue compute = `4,440.0` DPU-s (`1.233` DPU-hrs) = **`~$0.5427`** (at `$0.44 / DPU-hr`, well below `$3.00`), plus minor Lambda/SFN/DDB/S3/KMS/SNS charges. Remaining active PROD Glue & SFN runs = **`0` (`[]`)**.

### 20.3 Explicit Exclusions / Remaining Known Gaps
- **Historical July `2020` Gold Repair (`date_key = 20200723`):** **`NOT PERFORMED`** (`fact_generation_interval`, `fact_energy_loss`, `fact_plant_daily`, `fact_equipment_performance` still hold pre-fix July `2020` aggregations).
- **Fresh PVDAQ Gold Calculations (`2026-11` window):** **`NOT VALIDATED`** (`raw/pvdaq` ends at `2023-06-15`).
- **Known PVDAQ Stale `RUNNING` Control-Table Defect (`pvdaq/pv_performance`):** **`UNRESOLVED`** (`attempt_count = 6`, `status = RUNNING`, `watermark_date = 2023-06-15`).
- **Redshift Serving Load (`12_publish_redshift`):** **`BYPASSED / NOT EXECUTED`**.

---

## 21. Targeted Historical PVDAQ Gold Repair Proposal (`date_key = 20200723` — `PROPOSAL ONLY / NOT EXECUTED`)

> **Status:** **PROPOSAL PREPARED FROM NARROW READ-ONLY FORENSICS — NO PATCH OR EXECUTION APPROVED YET**  
> **Separate Track Notice:** The [`pvdaq/pv_performance`](../../ingestion/lambda_handler.py) stale `status = "RUNNING"` (`attempt_count = 6`, `watermark_date = "2023-06-15"`) control-table defect remains intentionally separated from historical Gold data repair.

### 21.1 Observed Corrupted Historical Gold Rows & Derived Aggregates (`2020-07-23`)
Narrowly scoped reads across `date_key IN (20200722, 20200723, 20200724)` confirmed that `20200722` and `20200724` contain `0` negative rows, while `date_key = 20200723` holds the propagated `-3.29637e+25` / `-9.156583333333333e+21` defect across all 4 PVDAQ Gold fact tables:
- `gold/facts/fact_generation_interval/` (`date_key = 20200723`, `2,173` rows): `1` bad row at `site_key = 2105, equipment_key = 8 (2105_inv05), event_timestamp_utc = 2020-07-23T16:38:08` (`ac_power_kw = -3.29637e+25`, `energy_kwh = -9.156583333333333e+21`). Expected valid `date_key = 20200723` total = **`3,454.896884371129` kWh** (and `equipment_key = 8` across `160` intervals = **`160.53598216806753` kWh**).
- `gold/facts/fact_energy_loss/` (`date_key = 20200723`, `1` row): `actual_generation_kwh = -9.156583333333333e+21` (expected post-repair: **`3,454.896884371129`**, `expected_generation_kwh = None`, `energy_loss_kwh = None`).
- `gold/facts/fact_plant_daily/` (`date_key = 20200723`, `1` row): `daily_generation_kwh = -9.156583333333333e+21`, `capacity_factor = -3.4684027777777777e+18`, `specific_yield_kwh_kwp = -8.324166666666666e+19` (expected post-repair at `110.0` kWp: `daily_generation_kwh = 3454.896884371129`, `capacity_factor = 1.3087`, `specific_yield_kwh_kwp = 31.41`).
- `gold/facts/fact_equipment_performance/` (`date_key = 20200723`, `12` equipment keys): only `equipment_key = 8` is corrupted (`daily_generation_kwh = -9.156583333333333e+21`; expected post-repair: **`160.53598216806753`**).
- `gold/lineage_bridge/`: currently `0` active rows (overwritten empty by Run #3 because [`lineage.py`](../../glue/utils/lineage.py#L553) uses `.mode("overwrite")`); running `11` for `20200723` populates `20200723` lineage (`energy_kwh IS NOT NULL` filter excludes the `NULL` bad row).
- `gold/published/{fact_generation_interval,fact_energy_loss,fact_plant_daily,fact_equipment_performance}/latest/data/`: frozen legacy Parquet snapshots from `2026-11-06T12:54–13:01Z`; `09 --table_target generation_only`, `10`, and `11` do **not** update them (must be documented as out of scope unless a separate publish export is approved).

### 21.2 Exact Arguments, UTC-to-HST Timezone Alignment & Pre-Execution Code Guard Required
- **Critical Pre-Repair Finding in [`09_gold_generation.py`](../../glue/gold/09_gold_generation.py#L289-L391):**
  - `silver/pv_measurements/` is filtered on **UTC** `event_timestamp_utc`, then mapped to local `Pacific/Honolulu` (`UTC-10`) `date_key`. For `date_key = 20200723`, the `2,461` Silver rows come from UTC `2020-07-23` (`1,575` rows) **plus** UTC `2020-07-24` (`886` rows).
  - Running `09` in `standard` mode (`lookback_days = 0`) triggers `.mode("overwrite")` on the entire `fact_generation_interval/` table (**forbidden**).
  - Running `09` in `incremental` mode *as currently coded* (`L383-391`) builds `merge_pred` as `target.date_key IN (target_date_keys) AND ...` **without filtering `fact_gen` to `date_key IN (target_date_keys)`** — which would treat UTC `2020-07-23T00:00..09:59Z` (`date_key = 20200722`) rows as unmatched and **insert duplicates into `date_key = 20200722`**.
  - **Required minimal pre-repair guard in `09_gold_generation.py`:** Add `fact_gen = fact_gen.filter(F.col("date_key").isin(lookback_win["target_date_keys"]))` immediately before Delta `MERGE` when `lookback_win is not None`, test locally, and deploy ONLY `09_gold_generation.py` + `glue_package.zip` + `canary/glue_package_canary.zip` with S3 VersionId backup & SHA-256 verification.
- **Proposed Execution Sequence & Arguments (All `G.1X`, `2` workers, `MaxRetries=1`):**
  1. `solar-fleet-09_gold_generation-prod`: `--environment prod --data_lake_bucket solar-fleet-data-prod-213d3bb7 --table_target generation_only --run_date 2020-07-24 --execution_mode incremental --lookback_days 2` -> captures full `2020-07-23` HST day (`10:00Z`–`09:59Z`), prunes Delta `MERGE` to `date_key IN (20200723, 20200724)`, skips weather/published & EIA.
  2. `solar-fleet-10_gold_energy_loss-prod` & `solar-fleet-11_gold_daily_metrics-prod`: `--environment prod --data_lake_bucket solar-fleet-data-prod-213d3bb7 --run_date 2020-07-23 --execution_mode incremental --lookback_days 1 --target_date_key 20200723` (explicit `--lookback_days 1` ensures `lookback_days > 1` branch does not override `--target_date_key`, scoping read + Delta `MERGE` strictly to `date_key = 20200723`).

### 21.3 Post-Repair Verification Plan, Expected Cost & Guardrails (`Requires Separate Approval`)
- **Explicit Value Verification (not inferred from job success):** Inspect `date_key = 20200723` across all 4 Gold tables confirming `2105_inv05` (`equipment_key=8`) at `2020-07-23T16:38:08` has `ac_power_kw=None`, `energy_kwh=None` while genuine zero-power rows stay `0.0`; zero negative/non-finite outputs; exact reconciled totals (`3,454.8969` kWh in `fact_generation_interval`/`fact_energy_loss`/`fact_plant_daily`, `160.5360` kWh for `equipment_key=8`); `0` duplicate keys in `20200722`/`20200723`/`20200724`; `date_key = 20200722` & weather/Nov 2026 partitions unchanged; DDB watermarks unchanged.
- **Pre-write Readiness & Stop Conditions:** Confirm `0` active SFN/Glue runs and intact S3 VersionIds/Delta commits before starting; estimated runtime `~7–9` min across the 3 jobs (`~850–1,050` DPU-s = **`~$0.10–$0.14`** Glue compute, `< $0.25` even with single-retry contingency); monitor every `30s`; stop immediately on `Attempt > 0`, failure, timeout (`15m`), or spend threshold (`$0.80` for `$1.00` proposed allowance), leaving `0` remaining active runs and without auto-relaunch or cleanup.

---

## 22. Local Gold Repair Guard Patches (`09` & `11`/`lineage`) & Silver-to-Gold Reconciliation (`2026-11-12 20:50–21:00+05:30` IST)

> **Status:** **LOCAL PATCHES & TARGETED TESTS COMPLETE — NOT DEPLOYED TO AWS — NOT EXECUTED**  
> **Live AWS Environment Unchanged:** Zero S3 uploads, Glue/SFN executions, cleanup, DDB resets, or Redshift changes performed.

### 22.1 Local Correctness Patches
- **[`glue/gold/09_gold_generation.py`](../../glue/gold/09_gold_generation.py):** Added [`align_generation_to_target_date_keys`](../../glue/gold/09_gold_generation.py#L49-L69) and applied it immediately before `fact_generation_interval` Delta `MERGE` (`L403`), restricting `fact_gen` rows strictly to `lookback_win["target_date_keys"]` so prior-day HST rows (`2020-07-23T00:00..09:59Z` -> `date_key = 20200722`) cannot insert duplicates via `whenNotMatchedInsertAll()`. Explicitly documented that `run_date=2020-07-24, lookback_days=2` covers 100% of HST `2020-07-23` and only `00:00..13:59 HST` of `2020-07-24` (NOT a full 2-local-day refresh). Weather-publication fix (`resolve_weather_publish_dataframe`) preserved intact.
- **[`glue/utils/lineage.py`](../../glue/utils/lineage.py#L454-L598) & [`glue/gold/11_gold_daily_metrics.py`](../../glue/gold/11_gold_daily_metrics.py#L309-L317):** Added [`write_lineage_delta_partition_scoped`](../../glue/utils/lineage.py#L454-L506) and wired `target_date_keys=target_date_keys` from `11`. Replaced the separate `delete()`-then-`append()` sequence with runtime-supported atomic scoped replacement:
  - For non-empty output on existing Delta tables: executes atomic single-commit partition overwrite via `.mode("overwrite").option("replaceWhere", dk_pred).partitionBy("date_key").option("mergeSchema", "true").save(target_lineage_path)`. Because the predicate is strictly on partition column `date_key` (integer) and `scoped_df` is filtered to `clean_keys`, unrelated historical partitions are preserved untouched in a single atomic transaction.
  - For empty scoped output on existing Delta tables: executes deliberate atomic `DeltaTable.forPath(spark, target_lineage_path).delete(dk_pred)` to clean targeted partition(s) without generating empty files or schema anomalies.
  - Bootstraps new Delta tables via `.mode("append")` if non-empty, and falls back to standard `.mode("overwrite")` only when `target_date_keys is None`.
- **Added Regression Suite:** [`tests/unit/test_gold_historical_repair_guards.py`](../../tests/unit/test_gold_historical_repair_guards.py) (uses **in-memory Python DataFrame/DeltaTable mocks**, NOT real PySpark/JVM or Delta Engine, which are absent locally).
- **Observed Test Runs (`2026-11-13`):**
  - **`39 passed in 0.99s`** across targeted suites (`test_gold_historical_repair_guards.py`, `test_gold_delta_partition_merge.py`, `test_lineage_bridge.py`, `test_pvdaq_sanitization.py`, `test_phase5_incremental_and_acceptance.py`, and `test_glue_imports.py`).
  - **`277 passed in 24.57s`** across the entire project unit test suite (`tests/unit/`), zero regressions.

### 22.2 Reconciled Silver (`2,461`) -> Gold (`2,173`) & `capacity_factor = 1.3087` Caveat
- **Row-Count Reconciliation (`date_key = 20200723` HST = `2020-07-23T10:00Z..2020-07-24T09:59Z`):**
  - Corrected `silver/pv_measurements/` rows in HST `20200723` = **`2,461`** (`1,575` UTC `2020-07-23` + `886` UTC `2020-07-24`).
  - `09_gold_generation.py:297-299` excludes **`288`** environmental/irradiance rows (`2105_environment_1 = 96`, `2105_environment_2 = 96`, `2105_irradiance = 96`).
  - `2,461 - 288 = 2,173` interval rows (`0` dropped by `.dropDuplicates(...)`; exact 1:1 key match with old Gold `2,173`; `543` `NULL` power, `8` genuine `0.0` power, `1,622` positive power, `1` `NULL` energy).
- **Derived Totals & Tolerances:** Plant total = **`3,454.896884` kWh (`+/- 0.001` kWh)** (`11` inverters `3,274.4969` kWh + site meter `2105_meter_data` / `equipment_key=15` `180.4000` kWh); `equipment_key=8` (`2105_inv05`) = **`160.535982` kWh (`+/- 0.001` kWh)**; `capacity_factor = 1.3087` (`+/- 0.0002`); `specific_yield_kwh_kwp = 31.41` (`+/- 0.01`).
- **`capacity_factor = 1.3087` Explanation (Not Physically Validated):** Computed strictly from `round(3454.8969 / (110.0 * 24.0), 4)` where `dim_site` uses `nameplate_capacity_kw = 110.0` kWp (`2,640` kWh/day ceiling), `11` sums both all `11` inverters (`3,274.5` kWh) and `2105_meter_data` (`180.4` kWh), and `2105_inv04`/`inv11` carry raw unscaled `max_power_kw = 1853.9242` readings (`<= 5000.0` threshold in `05`). It is a mathematical reflection of the corrected Silver inputs and existing formula, **not** physically validated output.

### 22.3 Layer Separation & Limited Deployment Scope (Pending Approval)
- **Delta fact repair (`gold/facts/*`):** Repaired by `09 --table_target generation_only` -> `10`/`11`.
- **Lineage repair (`gold/lineage_bridge/`):** Populated/scoped to `date_key = 20200723` only by `11` using the atomic partition-scoped writer.
---

## 23. Bounded Historical Gold Repair Batch (`09` -> `10` -> `11`) & Lineage Runtime Outcome (`2026-11-13 11:03–11:18+05:30` IST)

> **Status:** **LIMITED BATCH EXECUTED & VERIFIED — DELTA FACTS REPAIRED 100% — LINEAGE REPAIR INCOMPLETE (`ClassCastException`) — STOPPED PER INSTRUCTION**  
> **AWS Environment State:** `0` active SFN runs, `0` active Glue runs. Redshift bypassed. Quarantine & DynamoDB watermarks untouched. Total batch compute cost: **`$0.1076`** (well below the `$0.80` stop threshold and `$1.00` allowance).

### 23.1 Pre-Write Gates & Limited Deployment
- **Lineage Path Discrepancy Resolved:** Audited live S3 storage and discovered that the true historical reverse-lineage table resides at `s3://solar-fleet-data-prod-213d3bb7/gold/lineage/bridge/` (`3,420,951` records, `3,596` files in commit `v0`), whereas `11_gold_daily_metrics.py:68` was pointing to `gold/lineage_bridge/` (an empty stub created during Run #3). Corrected line 68 to `lineage_bridge_path = _get_opt("lineage_bridge_path", f"s3://{bucket}/gold/lineage/bridge/")`. Schema inspection confirmed `gold/lineage/bridge/` schema matches `publish_gold_daily_lineage_spark` 100% identically across all 23 columns and partition column `date_key` (integer).
- **Uploaded Artifacts (4 keys only, verified SHA-256):**
  - `scripts/glue/09_gold_generation.py`: VersionId `enTNH8iiOhQxaJHjgR4JPbJYO68H4Xir` (36,850 bytes, SHA256: `4ee7efa0cf318e797070c97a60213a40ea23336fb72015167ffbbf56584047b4`)
  - `scripts/glue/11_gold_daily_metrics.py`: VersionId `XyB73BNKVTCOZI0Q_cxNKF1gW03wt9aC` (15,647 bytes, SHA256: `137daa72e610fed310cd625adf3a8e9e1346757d870ebf52d8343fc847a0a2f7`)
  - `scripts/glue/glue_package.zip`: VersionId `HkBN86UV3zwTsB2I7EcIyqUI.omRrp.t` (160,436 bytes, SHA256: `9f99e6c8934425f5f401b797b087dd3a565414505a9a5cbefd5c7054b0d9a9a8`)
  - `scripts/glue/canary/glue_package_canary.zip`: VersionId `K27w1VBDfQITiIvNe3xPdhc3o.eH7904` (160,436 bytes, SHA256: `9f99e6c8934425f5f401b797b087dd3a565414505a9a5cbefd5c7054b0d9a9a8`)
- **Pre-Repair Delta Commit Baselines:** `fact_generation_interval` `v3`, `fact_energy_loss` `v2`, `fact_plant_daily` `v3`, `fact_equipment_performance` `v3`, `gold/lineage/bridge/` `v1`.

### 23.2 Sequential Batch Execution Telemetry
1. **`solar-fleet-09_gold_generation-prod` (`jr_235e8bad6e1a60a65cf14d9f5b107bb09745edf9c9b2d20759eab4b937c34bdd`):**
   - Args: `--environment prod --data_lake_bucket solar-fleet-data-prod-213d3bb7 --run_date 2020-07-24 --table_target generation_only --execution_mode incremental --lookback_days 2`
   - State: **`SUCCEEDED`** in `171s` (`342.0` DPU-s = **`$0.0418`**).
2. **`solar-fleet-10_gold_energy_loss-prod` (`jr_ad6f2e48b836233457b969ae96dc7fa87f1ae4adbddf22f1b48a9f8857603973`):**
   - Args: `--environment prod --data_lake_bucket solar-fleet-data-prod-213d3bb7 --run_date 2020-07-23 --execution_mode incremental --lookback_days 1 --target_date_key 20200723`
   - State: **`SUCCEEDED`** in `141s` (`282.0` DPU-s = **`$0.0345`**).
3. **`solar-fleet-11_gold_daily_metrics-prod` (`jr_afec6fe92ae3e95e7ab055e19663f4d70637cad5b79f31b18df66fe34f1ddac2`):**
   - Args: `--environment prod --data_lake_bucket solar-fleet-data-prod-213d3bb7 --run_date 2020-07-23 --execution_mode incremental --lookback_days 1 --target_date_key 20200723`
   - State: **`SUCCEEDED`** in `128s` (`256.0` DPU-s = **`$0.0313`**).

### 23.3 Post-Repair Verification & Integrity Audit
- **Delta Facts Layer (`gold/facts/*` — 100% Verified):**
  - `fact_generation_interval` (commit `v4`): Exactly **`2,173` active rows** in `date_key = 20200723` across 1 active file; `2,173` unique business keys (**`0` duplicates**). Repaired row `2020-07-23T16:38:08Z` for `equipment_key = 8`: `ac_power_kw = None`, `energy_kwh = None` (strictly NULL). Genuine zeros = `8`, positive power = `1,622`, NULL power = `543`. Total energy = **`3,454.896884` kWh** (`diff = 0.000000`). Equipment 8 (`2105_inv05`) = **`160.535982` kWh** (`diff = 0.000000`). Adjacent `date_key = 20200722` (4 active files) untouched.
  - `fact_energy_loss` (commit `v3`): 1 row for `site_key = 2105`, `date_key = 20200723`: `actual_generation_kwh = 3,454.896884`, `expected_generation_kwh = None`, `energy_loss_kwh = None`, `loss_classification = 'Suspected: INSUFFICIENT_WEATHER_DATA'`.
  - `fact_plant_daily` (commit `v4`): 1 row for `site_key = 2105`, `date_key = 20200723`: `daily_generation_kwh = 3,454.896884`, `capacity_factor = 1.3087`, `specific_yield_kwh_kwp = 31.41`, `expected_generation_kwh = None`.
  - `fact_equipment_performance` (commit `v4`): 12 rows for `date_key = 20200723`; `equipment_key = 8` carries `daily_generation_kwh = 160.535982`, `operating_hours = 24.0`.
- **Lineage Layer Outcome (`gold/lineage/bridge/` — REPAIR INCOMPLETE):**
  - In Job 11 CloudWatch log (`jr_afec6fe9...`), lineage bridge publication failed with:
    `WARNING:__main__:Lineage bridge publication skipped or failed: An error occurred while calling o678.save. : java.lang.ClassCastException: org.apache.spark.sql.catalyst.plans.logical.DeleteFromTable cannot be cast to org.apache.spark.sql.delta.commands.DeleteCommand at org.apache.spark.sql.delta.commands.WriteIntoDelta.removeFiles(WriteIntoDelta.scala:388)`
  - The runtime exception `ClassCastException: DeleteFromTable cannot be cast to DeleteCommand` occurred during `WriteIntoDelta.removeFiles()` when executing `.mode("overwrite").option("replaceWhere", ...).save()`. Note: The proposed explanation regarding classpath / Delta SQL analyzer extensions (`io.delta.sql.DeltaSparkSessionExtension`) remains an **unconfirmed hypothesis** as runtime configuration has not been altered or independently proven.
  - The non-fatal warning catch prevented Job 11 from failing. `gold/lineage/bridge/` remains at commit `v1`; unrelated historical partitions (`date_key = 20200722`, `20200724`) and existing table metadata were completely protected and preserved.
  - Lineage repair is declared **FAILED / INCOMPLETE**.
- **Preserved Invariants:**
  - Published weather snapshot: `gold/published/fact_weather_hourly/latest/data/` untouched (216 rows).
  - Published PVDAQ snapshots: remain unchanged and stale at `2026-11-06T12:54–13:01Z`.
  - DynamoDB control table: `solar-fleet-ingestion-control-prod` untouched.
  - S3 `quarantine/`: untouched.
  - Redshift: bypassed.

---

## 24. Final Project Scope Freeze & System Status Summary (`2026-11-13`)

> **Scope Status:** **SCOPE FROZEN — REMEDIATION HALTED PER USER DIRECTIVE**  
> **AWS Environment State:** Active executions: **last recorded zero** (`0` active Step Functions executions, `0` active AWS Glue job runs at last check; not freshly checked during documentation freeze). Redshift bypassed. Ingestion control table watermarks untouched. Quarantine untouched.

### 24.1 High-Level Status Matrix
| Subsystem / Milestone | Final Status | Key Evidence / Rationale |
|---|---|---|
| **Bounded Lakehouse Validation** | **PASSED** (Redshift bypassed) | SFN execution `prod-val-20261112-174801` succeeded (timing: `17:47:51` -> `18:25:49` IST, duration `37m 57.7s` / `2,277.7s`, Glue compute `4,440.0` DPU-s = **`~$0.5427`**). Actual Silver DQ gates: 4 passed (`pvdaq/silver/pv_measurements` 6/6 rules `3,934,097 / 3,934,097`; `nasa_power/silver/nasa_power_hourly` 5/5 rules `216 / 216`; `eia/silver/eia_generation` 4/4 rules `32,110 / 32,110`; `eia_retail/silver/eia_retail_rates` 4/4 rules `22,320 / 22,320`); NSRDB (`nsrdb/silver/nsrdb_hourly`) was **skipped/empty** (early return on empty table, 0 audit rows written; **not data-validated**). Redshift ingestion deliberately bypassed. |
| **Historical Gold Corrupted-Value Repair** | **VERIFIED** | Targeted batch (`09` -> `10` -> `11`) for `date_key = 20200723` succeeded ($0.1076 spend). In `fact_generation_interval` (commit `v4`), row `2020-07-23T16:38:08Z` for `equipment_key=8` sanitized to `ac_power_kw=None` and `energy_kwh=None`. Zero key duplicates (exactly 2,173 keys). Facts `10` and `11` updated to `v3` and `v4` with exact expected totals. |
| **Historical Lineage Update** | **FAILED / INCOMPLETE** | Job 11 emitted `ClassCastException: DeleteFromTable cannot be cast to DeleteCommand` during `replaceWhere` on existing Delta table. Non-fatal catch preserved existing partition metadata and unrelated partitions, but `gold/lineage/bridge/` remains at commit `v1` (unrepaired). |
| **Published PVDAQ Snapshots** | **STALE** | Parquet files under `s3://solar-fleet-data-prod-213d3bb7/gold/published/fact_generation_interval/latest/data/` remain at timestamp `2026-11-06T12:54–13:01Z`. No publication refresh executed. |
| **Physical Units / Aggregation Correctness** | **NOT VALIDATED** | `capacity_factor = 1.3087` mathematically reconciles with formula `round(3454.896884 / (110.0 * 24.0), 4)` and Silver inputs, but site nameplate capacity (110.0 kWp), inverter summing + meter summing, and unscaled kW readings (`inv04`/`inv11`) mean this metric is NOT physically validated and must NOT be published as trusted. |
| **PVDAQ Stale RUNNING Lifecycle Defect** | **UNRESOLVED** | DynamoDB control table item `pvdaq/pv_performance` in `solar-fleet-ingestion-control-prod` remains stuck at `status="RUNNING"`, `attempt_count=6`, `watermark_date="2023-06-15"` from earlier runs. |

### 24.2 Backlog Items (Independent Backlog — Not Automatic Next Actions)
1. **Backlog Item 1 — Historical Reverse Lineage Bridge Replacement Strategy:**
   - Investigate and validate a runtime-compatible atomic partition replacement for `gold/lineage/bridge/` on Glue 4.0. The observed `ClassCastException: DeleteFromTable cannot be cast to DeleteCommand` occurred during `WriteIntoDelta.removeFiles()`; hypotheses regarding Delta Spark session extensions or alternative `DeltaTable.merge()` keying require empirical testing before any future deployment.
2. **Backlog Item 2 — PVDAQ Stale `RUNNING` Control-Table Item Lifecycle:**
   - Address the orphaned DynamoDB record in `solar-fleet-ingestion-control-prod` for `pvdaq/pv_performance` (`status="RUNNING"`, `attempt_count=6`, `watermark_date="2023-06-15"`), implementing controlled reconciliation or reset procedures.
3. **Backlog Item 3 — Physical Units & Plant Capacity Validation:**
   - Conduct a domain validation of `dim_site` nameplate capacity (110.0 kWp) versus site equipment aggregation (11 inverters totaling ~3,274.5 kWh plus site meter `2105_meter_data` adding 180.4 kWh, with high unscaled kW values on `inv04`/`inv11`), and establish physical bounds checks to prevent unphysical metrics (`capacity_factor > 1.0`) from being published as trusted data.
4. **Backlog Item 4 — PVDAQ Published Snapshot Refresh:**
   - Plan an explicit, verified snapshot generation for downstream consumers from the repaired Delta facts to `gold/published/` once physical units and lineage are resolved.
5. **Backlog Item 5 — Redshift Serving Layer Resynchronization:**
   - Resynchronize Redshift dimensional and fact tables when serving artifacts, lineage, and physical validations are completed.

### 24.3 Monitored Batches Compute Subtotal & Operational Status
- **Monitored Compute Subtotal across Three Recorded Batches:**
  - SFN Lakehouse Validation Run #3 (`prod-val-20261112-174801`): **`~$0.5427`** (4,440.0 DPU-s, duration 37m 57.7s)
  - Historical Silver Repair Batch (`2026-11-12 17:28–17:40+05:30` IST): **`~$0.0804`** (658.0 DPU-s)
  - Historical Gold Repair Batch (`2026-11-13 11:03–11:18+05:30` IST): **`$0.1076`** (880.0 DPU-s)
  - **Listed Three-Batch Compute Subtotal:** **`~$0.7307`**  
    *(Note: This figure represents only the subtotal of compute for these three specifically monitored batches, not total session or project spend).*
- **Active Job / Resource Status:**
  - Active Step Functions Executions: **`0`** (last recorded zero; not freshly checked during documentation freeze)
  - Active AWS Glue Job Runs: **`0`** (last recorded zero; not freshly checked during documentation freeze)
  - All AWS write activities remain halted and frozen.






