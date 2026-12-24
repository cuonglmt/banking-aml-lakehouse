"""Small Files Problem & Iceberg Compaction Benchmark (PySpark + Trino).

Reproduces a banking micro-batch ingestion workload that produces 300-500 small Parquet
files on MinIO, benchmarks 3 analytical AML queries on Trino before and after Iceberg
`rewrite_data_files` (sort + 64 MB target), `expire_snapshots`, and `remove_orphan_files`,
and writes a reproducible Markdown report to `docs/benchmark_report.md`.
"""

from __future__ import annotations

import logging
import os
import statistics
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import trino
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import configure_logging, create_spark_session

logger = logging.getLogger(__name__)

BENCHMARK_QUERIES: list[tuple[str, str, str]] = [
    (
        "Q1: Cashflow Scan (Partition + Sort Pruning)",
        "Sum `amount_paid_usd` and tx count by `from_bank`, `payment_currency` "
        "for banks `001`-`005` over a 6-day window.",
        """
        SELECT
            from_bank,
            payment_currency,
            COUNT(*) AS tx_count,
            ROUND(SUM(amount_paid_usd), 2) AS total_paid_usd
        FROM iceberg.silver.aml_benchmark
        WHERE transaction_ts >= TIMESTAMP '2022-09-02 00:00:00'
          AND transaction_ts < TIMESTAMP '2022-09-08 00:00:00'
          AND from_bank IN ('001', '002', '003', '004', '005')
        GROUP BY from_bank, payment_currency
        ORDER BY total_paid_usd DESC
        """,
    ),
    (
        "Q2: AML Fan-out Detection",
        "Top 20 `(from_bank, from_account)` pairs by USD outflow with `>= 5` distinct recipients.",
        """
        SELECT
            from_bank,
            from_account,
            COUNT(*) AS tx_count,
            COUNT(DISTINCT to_account) AS unique_recipients,
            ROUND(SUM(amount_paid_usd), 2) AS total_outflow_usd
        FROM iceberg.silver.aml_benchmark
        GROUP BY from_bank, from_account
        HAVING COUNT(DISTINCT to_account) >= 5
        ORDER BY total_outflow_usd DESC
        LIMIT 20
        """,
    ),
    (
        "Q3: Cross-currency Channel Risk",
        "Average, P95 (`approx_percentile`) of `amount_paid_usd`, and AML rate per channel "
        "for cross-currency transfers.",
        """
        SELECT
            payment_format,
            COUNT(*) AS tx_count,
            ROUND(AVG(amount_paid_usd), 2) AS avg_amount_usd,
            ROUND(approx_percentile(amount_paid_usd, 0.95), 2) AS p95_amount_usd,
            ROUND(
                SUM(CASE WHEN is_laundering THEN 1 ELSE 0 END) * 100.0
                / NULLIF(COUNT(*), 0),
                4
            ) AS aml_rate_pct
        FROM iceberg.silver.aml_benchmark
        WHERE is_cross_currency = true
        GROUP BY payment_format
        ORDER BY p95_amount_usd DESC
        """,
    ),
]


@dataclass(frozen=True)
class FileStats:
    """Iceberg table data file statistics from `<table>.files` metadata."""

    row_count: int
    file_count: int
    avg_file_size_mb: float
    total_size_mb: float
    snapshot_count: int


@dataclass(frozen=True)
class QueryBenchmarkResult:
    """Measured latency statistics for one Trino query (1 warm-up + N runs)."""

    name: str
    description: str
    median_sec: float
    runs_sec: list[float]
    result_rows: int


def collect_file_stats(spark: SparkSession, table_fqn: str) -> FileStats:
    """Collect data file count, average/total size, and snapshot count from Iceberg metadata."""
    row_count = spark.table(table_fqn).count()
    file_row = spark.sql(
        f"""
        SELECT
            COUNT(*) AS file_count,
            COALESCE(AVG(file_size_in_bytes) / 1048576.0, 0.0) AS avg_mb,
            COALESCE(SUM(file_size_in_bytes) / 1048576.0, 0.0) AS total_mb
        FROM {table_fqn}.files
        """
    ).collect()[0]
    snap_count = int(spark.sql(f"SELECT COUNT(*) FROM {table_fqn}.snapshots").collect()[0][0])

    return FileStats(
        row_count=int(row_count),
        file_count=int(file_row["file_count"]),
        avg_file_size_mb=round(float(file_row["avg_mb"]), 4),
        total_size_mb=round(float(file_row["total_mb"]), 2),
        snapshot_count=snap_count,
    )


def create_small_files_table(
    spark: SparkSession,
    catalog: str,
    num_batches: int = 4,
    target_partitions_per_batch: int = 100,
) -> str:
    """Simulate micro-batch banking ingestion to produce 300-500 small Parquet files."""
    source_table = f"{catalog}.silver.aml_transactions_clean"
    bench_table = f"{catalog}.silver.aml_benchmark"

    spark.sql(f"DROP TABLE IF EXISTS {bench_table}")

    source_df = spark.table(source_table).select(
        "transaction_id",
        "transaction_ts",
        "from_bank",
        "from_account",
        "to_bank",
        "to_account",
        "amount_received",
        "receiving_currency",
        "amount_received_usd",
        "amount_paid",
        "payment_currency",
        "amount_paid_usd",
        "payment_format",
        "is_cross_bank",
        "is_cross_currency",
        "is_laundering",
    )

    tagged = source_df.withColumn(
        "_micro_batch", F.pmod(F.abs(F.hash(F.col("transaction_id"))), F.lit(num_batches))
    ).withColumn("_file_salt", F.pmod(F.abs(F.xxhash64(F.col("transaction_id"))), F.lit(10)))

    logger.info(
        "Simulating %d micro-batch commits into %s (~%d small files total)...",
        num_batches,
        bench_table,
        num_batches * target_partitions_per_batch,
    )

    for batch_idx in range(num_batches):
        batch_df = (
            tagged.filter(F.col("_micro_batch") == F.lit(batch_idx))
            .repartition(
                target_partitions_per_batch,
                F.to_date(F.col("transaction_ts")),
                F.col("_file_salt"),
            )
            .drop("_micro_batch", "_file_salt")
        )
        if batch_idx == 0:
            (
                batch_df.writeTo(bench_table)
                .using("iceberg")
                .tableProperty("write.parquet.compression-codec", "zstd")
                .tableProperty("write.distribution-mode", "none")
                .option("fanout-enabled", "true")
                .partitionedBy(F.days("transaction_ts"))
                .createOrReplace()
            )
        else:
            batch_df.writeTo(bench_table).option("fanout-enabled", "true").append()
        logger.info("Committed micro-batch %d/%d", batch_idx + 1, num_batches)

    return bench_table


def run_trino_benchmarks(measured_runs: int = 3) -> list[QueryBenchmarkResult]:
    """Run 3 AML analytical queries on Trino (1 warm-up + N measured runs, taking median)."""
    host = os.getenv("TRINO_HOST", "trino")
    port = int(os.getenv("TRINO_PORT", "8080"))
    user = os.getenv("TRINO_USER", "lakehouse")

    results: list[QueryBenchmarkResult] = []
    with trino.dbapi.connect(
        host=host,
        port=port,
        user=user,
        catalog="iceberg",
        schema="silver",
    ) as conn:
        for name, desc, sql in BENCHMARK_QUERIES:
            # 1 warm-up run (excluded from timing)
            cur = conn.cursor()
            cur.execute(sql)
            warmup_rows = cur.fetchall()
            result_rows = len(warmup_rows)

            timings: list[float] = []
            for run_idx in range(measured_runs):
                t0 = time.perf_counter()
                cur = conn.cursor()
                cur.execute(sql)
                rows = cur.fetchall()
                elapsed = time.perf_counter() - t0
                timings.append(round(elapsed, 4))
                if len(rows) != result_rows:
                    raise AssertionError(
                        f"Non-deterministic row count for {name}: run {run_idx + 1} got {len(rows)}"
                    )

            median_sec = round(statistics.median(timings), 4)
            logger.info(
                "Trino %s | rows=%d | runs=%s | median=%.4fs",
                name,
                result_rows,
                timings,
                median_sec,
            )
            results.append(
                QueryBenchmarkResult(
                    name=name,
                    description=desc,
                    median_sec=median_sec,
                    runs_sec=timings,
                    result_rows=result_rows,
                )
            )

    return results


def compact_and_maintain_table(spark: SparkSession, catalog: str) -> None:
    """Run Iceberg sort-compaction (64 MB target), expire_snapshots, and remove_orphan_files."""
    logger.info("Running Iceberg rewrite_data_files (sort + 64 MB target)...")
    rewrite_res = spark.sql(
        f"""
        CALL {catalog}.system.rewrite_data_files(
            table => 'silver.aml_benchmark',
            strategy => 'sort',
            sort_order => 'from_bank ASC NULLS LAST, transaction_ts ASC NULLS LAST',
            options => map(
                'target-file-size-bytes', '67108864',
                'min-input-files', '2'
            )
        )
        """
    ).collect()
    logger.info("rewrite_data_files result: %s", [r.asDict() for r in rewrite_res])

    expire_ts = (datetime.now(timezone.utc) + timedelta(seconds=5)).strftime("%Y-%m-%d %H:%M:%S")
    logger.info("Running expire_snapshots (retain_last => 1)...")
    expire_res = spark.sql(
        f"""
        CALL {catalog}.system.expire_snapshots(
            table => 'silver.aml_benchmark',
            older_than => TIMESTAMP '{expire_ts}',
            retain_last => 1
        )
        """
    ).collect()
    logger.info("expire_snapshots result: %s", [r.asDict() for r in expire_res])

    orphan_cutoff = (datetime.now(timezone.utc) - timedelta(days=3)).strftime("%Y-%m-%d %H:%M:%S")
    logger.info("Running remove_orphan_files (older_than => %s)...", orphan_cutoff)
    orphan_res = spark.sql(
        f"""
        CALL {catalog}.system.remove_orphan_files(
            table => 'silver.aml_benchmark',
            older_than => TIMESTAMP '{orphan_cutoff}'
        )
        """
    ).collect()
    logger.info("remove_orphan_files removed %d orphan file(s)", len(orphan_res))


def write_markdown_report(
    report_path: Path,
    before_stats: FileStats,
    after_stats: FileStats,
    before_queries: list[QueryBenchmarkResult],
    after_queries: list[QueryBenchmarkResult],
) -> None:
    """Render a detailed Markdown benchmark report from observed measurements."""
    report_path.parent.mkdir(parents=True, exist_ok=True)
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    file_reduction_pct = (
        ((before_stats.file_count - after_stats.file_count) / before_stats.file_count) * 100.0
        if before_stats.file_count > 0
        else 0.0
    )
    avg_size_ratio = (
        after_stats.avg_file_size_mb / before_stats.avg_file_size_mb
        if before_stats.avg_file_size_mb > 0
        else 0.0
    )

    lines: list[str] = [
        "# Apache Iceberg Small Files & Compaction Benchmark Report",
        "",
        f"- **Generated at:** `{generated_at}`",
        "- **Table:** `lakehouse.silver.aml_benchmark` (`iceberg.silver.aml_benchmark` in Trino)",
        f"- **Total Records:** `{before_stats.row_count:,}` rows "
        f"(verified lossless after compaction: `{after_stats.row_count:,}` rows)",
        "- **Storage & Engines:** Silo (S3/MinIO) + Iceberg REST Catalog + "
        "Apache Spark 3.5.3 (`zstd`) + Trino 467",
        "- **Compaction Procedure:** `rewrite_data_files` (`strategy='sort'`, "
        "`sort_order='from_bank ASC NULLS LAST, transaction_ts ASC NULLS LAST'`, "
        "`target-file-size-bytes=67108864`) + `expire_snapshots(retain_last=1)` + "
        "`remove_orphan_files`",
        "- **Measurement Methodology:** 1 warm-up execution + 3 measured runs per query on Trino "
        "(median latency reported).",
        "",
        "## 1. Storage & Metadata Layout (Before vs. After Compaction)",
        "",
        "| Metric | Before Compaction (Small Files) "
        "| After Compaction (Sorted 64 MB Target) | Impact |",
        "| :--- | ---: | ---: | ---: |",
        f"| Total Data Files (`.files`) | {before_stats.file_count:,} | "
        f"{after_stats.file_count:,} | **-{file_reduction_pct:.1f}% files** |",
        f"| Average File Size (MB) | {before_stats.avg_file_size_mb:.4f} MB | "
        f"{after_stats.avg_file_size_mb:.4f} MB | **{avg_size_ratio:.1f}x larger** |",
        f"| Total Storage Size (MB) | {before_stats.total_size_mb:.2f} MB | "
        f"{after_stats.total_size_mb:.2f} MB | ZSTD + sort compression |",
        f"| Active Iceberg Snapshots | {before_stats.snapshot_count} | "
        f"{after_stats.snapshot_count} | Metadata compacted |",
        "",
        "## 2. Trino Query Latency Comparison (Median of 3 Measured Runs)",
        "",
        "| Query | Result Rows | Before (s) | After (s) | Speedup / Improvement |",
        "| :--- | ---: | ---: | ---: | ---: |",
    ]

    for idx, bq in enumerate(before_queries):
        aq = after_queries[idx]
        if bq.result_rows != aq.result_rows:
            raise AssertionError(
                f"Query result mismatch for {bq.name}: "
                f"before={bq.result_rows}, after={aq.result_rows}"
            )
        improvement_pct = (
            ((bq.median_sec - aq.median_sec) / bq.median_sec) * 100.0 if bq.median_sec > 0 else 0.0
        )
        speedup_x = bq.median_sec / aq.median_sec if aq.median_sec > 0 else 0.0
        lines.append(
            f"| {bq.name} | {bq.result_rows:,} | {bq.median_sec:.4f}s | "
            f"{aq.median_sec:.4f}s | **-{improvement_pct:.1f}% ({speedup_x:.2f}x faster)** |"
        )

    lines.extend(
        [
            "",
            "## 3. Raw Measured Runs (Seconds)",
            "",
            "| Query | Before Runs (s) | After Runs (s) |",
            "| :--- | :--- | :--- |",
        ]
    )
    for idx, bq in enumerate(before_queries):
        aq = after_queries[idx]
        lines.append(f"| {bq.name} | `{bq.runs_sec}` | `{aq.runs_sec}` |")

    lines.extend(
        [
            "",
            "## 4. Key Engineering Takeaways",
            "",
            "1. **Metadata & S3 LIST/GET Overhead Reduction:** Consolidating hundreds of tiny "
            "micro-batch Parquet files into a few well-sized files dramatically cuts S3 HTTP GET "
            "requests, Parquet footer reads, and Trino split-scheduling overhead.",
            "2. **Sort-Order Min/Max Pruning:** Sorting data by `(from_bank, transaction_ts)` "
            "during `rewrite_data_files` tightens Iceberg column-level min/max bounds inside "
            "manifest files, allowing Trino to skip irrelevant files/row-groups for bank- and "
            "date-filtered queries (Q1).",
            "3. **Snapshot Hygiene:** Running `expire_snapshots` and `remove_orphan_files` after "
            "compaction reclaims obsolete micro-batch Parquet files on object storage and keeps "
            "catalog planning latency predictable.",
            "",
        ]
    )

    report_path.write_text("\n".join(lines), encoding="utf-8")
    logger.info("Benchmark report written to %s", report_path)


def run_benchmark() -> None:
    """Execute the full Small Files vs. Compaction benchmark and generate Markdown report."""
    configure_logging()
    catalog = os.getenv("ICEBERG_CATALOG_NAME", "lakehouse")
    report_path = Path(os.getenv("BENCHMARK_REPORT_PATH", "/app/docs/benchmark_report.md"))

    spark = create_spark_session("aml-iceberg-compaction-benchmark")
    try:
        bench_table = create_small_files_table(spark=spark, catalog=catalog)
        before_stats = collect_file_stats(spark, bench_table)
        logger.info("BEFORE COMPACTION: %s", before_stats)

        if before_stats.file_count < 300:
            raise AssertionError(
                f"Expected >= 300 small files before compaction, got {before_stats.file_count}"
            )

        logger.info("Running Trino benchmarks BEFORE compaction...")
        before_queries = run_trino_benchmarks(measured_runs=3)

        compact_and_maintain_table(spark=spark, catalog=catalog)

        after_stats = collect_file_stats(spark, bench_table)
        logger.info("AFTER COMPACTION: %s", after_stats)

        if after_stats.row_count != before_stats.row_count:
            raise AssertionError(
                f"Row count changed after compaction: {before_stats.row_count} -> "
                f"{after_stats.row_count}"
            )

        logger.info("Running Trino benchmarks AFTER compaction...")
        after_queries = run_trino_benchmarks(measured_runs=3)

        write_markdown_report(
            report_path=report_path,
            before_stats=before_stats,
            after_stats=after_stats,
            before_queries=before_queries,
            after_queries=after_queries,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    run_benchmark()
