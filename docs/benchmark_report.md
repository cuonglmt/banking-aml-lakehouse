# Apache Iceberg Small Files & Compaction Benchmark Report

- **Generated at:** `2026-12-24 09:11:18 UTC`
- **Table:** `lakehouse.silver.aml_benchmark` (`iceberg.silver.aml_benchmark` in Trino)
- **Total Records:** `480,086` rows (verified lossless after compaction: `480,086` rows)
- **Storage & Engines:** Silo (S3/MinIO) + Iceberg REST Catalog + Apache Spark 3.5.3 (`zstd`) + Trino 467
- **Compaction Procedure:** `rewrite_data_files` (`strategy='sort'`, `sort_order='from_bank ASC NULLS LAST, transaction_ts ASC NULLS LAST'`, `target-file-size-bytes=67108864`) + `expire_snapshots(retain_last=1)` + `remove_orphan_files`
- **Measurement Methodology:** 1 warm-up execution + 3 measured runs per query on Trino (median latency reported).

## 1. Storage & Metadata Layout (Before vs. After Compaction)

| Metric | Before Compaction (Small Files) | After Compaction (Sorted 64 MB Target) | Impact |
| :--- | ---: | ---: | ---: |
| Total Data Files (`.files`) | 376 | 10 | **-97.3% files** |
| Average File Size (MB) | 0.0865 MB | 2.8301 MB | **32.7x larger** |
| Total Storage Size (MB) | 32.53 MB | 28.30 MB | ZSTD + sort compression |
| Active Iceberg Snapshots | 4 | 1 | Metadata compacted |

## 2. Trino Query Latency Comparison (Median of 3 Measured Runs)

| Query | Result Rows | Before (s) | After (s) | Speedup / Improvement |
| :--- | ---: | ---: | ---: | ---: |
| Q1: Cashflow Scan (Partition + Sort Pruning) | 75 | 2.3399s | 0.3641s | **-84.4% (6.43x faster)** |
| Q2: AML Fan-out Detection | 20 | 6.2401s | 4.8910s | **-21.6% (1.28x faster)** |
| Q3: Cross-currency Channel Risk | 7 | 2.0092s | 0.6298s | **-68.7% (3.19x faster)** |

## 3. Raw Measured Runs (Seconds)

| Query | Before Runs (s) | After Runs (s) |
| :--- | :--- | :--- |
| Q1: Cashflow Scan (Partition + Sort Pruning) | `[2.3399, 3.0045, 1.914]` | `[0.3641, 0.415, 0.3497]` |
| Q2: AML Fan-out Detection | `[7.2562, 6.2401, 5.4879]` | `[4.891, 4.3687, 6.4481]` |
| Q3: Cross-currency Channel Risk | `[2.0092, 1.9861, 2.322]` | `[1.0579, 0.4742, 0.6298]` |

## 4. Key Engineering Takeaways

1. **Metadata & S3 LIST/GET Overhead Reduction:** Consolidating hundreds of tiny micro-batch Parquet files into a few well-sized files dramatically cuts S3 HTTP GET requests, Parquet footer reads, and Trino split-scheduling overhead.
2. **Sort-Order Min/Max Pruning:** Sorting data by `(from_bank, transaction_ts)` during `rewrite_data_files` tightens Iceberg column-level min/max bounds inside manifest files, allowing Trino to skip irrelevant files/row-groups for bank- and date-filtered queries (Q1).
3. **Snapshot Hygiene:** Running `expire_snapshots` and `remove_orphan_files` after compaction reclaims obsolete micro-batch Parquet files on object storage and keeps catalog planning latency predictable.
