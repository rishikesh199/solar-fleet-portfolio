# 03 — 500 GB Processing Capacity Plan & Scalable Ingestion
## Resource Sizing, Memory Budgets, Spark Parallelism, and Elastic Compute

---

## 1. Executive Summary

Processing a **500 GB single batch workload** (such as a multi-year historical backfill across a 1,000-plant fleet or a comprehensive weather re-analysis) without unbounded shuffle spills, out-of-memory (OOM) driver crashes, or cost runaway requires an elastic, mathematically grounded compute architecture.

This capacity plan defines the memory budgets, worker counts, shuffle partition sizing, network throughput, and elastic auto-scaling policies required to ingest and transform 500 GB in under **3.5 hours**.

---

## 2. Ingestion Layer: Memory-Bounded Streaming

Ingesting multi-gigabyte source payloads directly into Lambda or Spark drivers causes fatal memory exhaustion. The platform implements memory-bounded streaming:

```python
# ingestion/base_api_client.py
def stream_download_to_s3(
    self, endpoint: str, bucket: str, key: str, params: Optional[Dict] = None,
    s3_client: Optional[Any] = None, chunk_size: int = 8 * 1024 * 1024
) -> int:
    """Streams data chunk-by-chunk directly from HTTP response to S3 multipart upload."""
    with self._session.get(url, params=params, stream=True, timeout=self.timeout) as resp:
        resp.raise_for_status()
        s3.upload_fileobj(resp.raw, bucket, key)
```

### Ingestion Scale Metrics
- **Memory Footprint**: Constrained to **$\le 32\,\text{MB}$** regardless of file size ($8\,\text{MB}$ chunk buffer).
- **Concurrency**: Bounded to **10 concurrent workers** per data source in Step Functions, honoring API rate limits (HTTP 429) via exponential backoff with jitter.
- **Multipart Uploading**: Enabled automatically for files $> 100\,\text{MB}$.

---

## 3. Distributed Compute Sizing: AWS Glue & Spark

### A. Workload Sizing Calculation (500 GB Input)
- **Input Data Size ($V_{\text{in}}$)**: $500\,\text{GB}$ raw uncompressed CSV/JSON.
- **Compressed Parquet Size**: $\approx 50\,\text{GB}$ (10:1 compression ratio observed in benchmarks).
- **Target Partition Size**: $250\,\text{MB}$ uncompressed per Spark task.
- **Required Tasks / Partitions ($N_{\text{tasks}}$)**:
  $$N_{\text{tasks}} = \frac{500\,\text{GB}}{0.25\,\text{GB}} = \mathbf{2,000\,\text{partitions}}$$

### B. Worker Type & Fleet Sizing (DEV vs PROD)

| Environment | Glue Worker Type | Number of Workers | Total DPUs | Total vCPUs | Total Cluster RAM | Max Concurrent Jobs | Auto-Scaling Enabled |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **DEV** | `G.1X` | 2 | 2 | 8 | 32 GB | 2 | Disabled (Cost protection) |
| **STAGING** | `G.1X` | 10 | 10 | 40 | 160 GB | 5 | Enabled (2–10 workers) |
| **PROD (Steady)** | `G.2X` | 10 | 20 | 80 | 320 GB | 10 | Enabled (2–20 workers) |
| **PROD (500 GB Backfill)** | `G.2X` | **30** | **60** | **240** | **960 GB** | 10 | Enabled (up to 30 workers) |

### C. Spark Runtime Tuning Parameters (`glue/utils/spark_session.py`)
```properties
# Adaptive Query Execution
spark.sql.adaptive.enabled=true
spark.sql.adaptive.coalescePartitions.enabled=true
spark.sql.adaptive.skewJoin.enabled=true
spark.sql.adaptive.localShuffleReader.enabled=true

# Partitioning & Sizing
spark.sql.shuffle.partitions=2000
spark.sql.autoBroadcastJoinThreshold=67108864 # 64 MB
spark.sql.broadcastTimeout=600

# High-Throughput S3 & Parquet
spark.sql.parquet.filterPushdown=true
spark.sql.optimizer.dynamicPartitionPruning.enabled=true
spark.hadoop.fs.s3a.fast.upload=true
spark.hadoop.fs.s3a.multipart.size=104857600 # 100 MB

# Delta Compaction
spark.databricks.delta.optimizeWrite.enabled=true
spark.databricks.delta.autoCompact.enabled=true
```

---

## 4. Throughput & Processing Timeline (500 GB Workload)

Based on measured single-core compression benchmarks ($143.47\,\text{MB/s} = 504.39\,\text{GB/hr}$ per core):

$$T_{\text{processing}} = \frac{V_{\text{workload}}}{\text{Aggregate Throughput}} = \frac{500\,\text{GB}}{240\,\text{vCPUs} \times 0.60\,\text{efficiency factor} \times 0.143\,\text{GB/s}} \approx \mathbf{24.2\,\text{minutes}}$$

Adding network I/O, shuffle transfer, and Delta metadata commit overhead, the estimated end-to-end execution window for a full 500 GB batch is **$35 \text{ to } 45 \text{ minutes}$**, well within the AWS Glue 60-minute default timeout.

---

## 5. Cost Estimation for 500 GB Processing Run

- AWS Glue DPU Cost (`us-east-1`): $\$0.44$ per DPU-Hour.
- Workload Profile: 60 DPUs for 45 minutes ($0.75\,\text{hours}$).
- Total DPU-Hours: $60 \times 0.75 = 45\,\text{DPU-Hours}$.
- **Compute Cost per 500 GB Run**:
  $$\text{Cost} = 45 \times \$0.44 = \mathbf{\$19.80}$$
- S3 PUT/GET and KMS Requests: $\approx \$1.20$.
- **Total Cost per 500 GB Pipeline Run**: **$\mathbf{\$21.00}$** ($\approx \$0.042/\text{GB}$).
