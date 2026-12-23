"""Phase 1 smoke test: verify Spark writes an Iceberg table to MinIO and Trino reads it."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone

import trino
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from spark_jobs.common.spark_session import configure_logging, create_spark_session

logger = logging.getLogger(__name__)


def run_smoke_test() -> None:
    """Write a sample Iceberg table via Spark and verify immediate visibility via Trino."""
    configure_logging()
    spark = create_spark_session("phase1-lakehouse-smoke-test")

    catalog = os.getenv("ICEBERG_CATALOG_NAME", "lakehouse")
    table_fqn = f"{catalog}.bronze.smoke_test_transactions"

    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.bronze")

        schema = StructType(
            [
                StructField("tx_id", IntegerType(), nullable=False),
                StructField("bank_code", StringType(), nullable=False),
                StructField("amount_usd", DoubleType(), nullable=False),
                StructField("created_at", TimestampType(), nullable=False),
            ]
        )

        now_utc = datetime.now(timezone.utc).replace(microsecond=0)
        sample_rows = [
            (1, "BANK_001", 1250.50, now_utc),
            (2, "BANK_002", 9800.00, now_utc),
            (3, "BANK_003", 450.25, now_utc),
        ]

        df = spark.createDataFrame(sample_rows, schema=schema)
        df.writeTo(table_fqn).using("iceberg").createOrReplace()
        spark_count = spark.table(table_fqn).count()
        logger.info("Spark wrote %d rows to %s", spark_count, table_fqn)

        trino_host = os.getenv("TRINO_HOST", "trino")
        trino_port = int(os.getenv("TRINO_PORT", "8080"))
        trino_user = os.getenv("TRINO_USER", "lakehouse")

        with trino.dbapi.connect(
            host=trino_host,
            port=trino_port,
            user=trino_user,
            catalog="iceberg",
            schema="bronze",
        ) as conn:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT COUNT(*), CAST(SUM(amount_usd) AS DECIMAL(12, 2)) "
                "FROM iceberg.bronze.smoke_test_transactions"
            )
            row = cursor.fetchone()
            if row is None:
                raise RuntimeError("Trino returned no result for smoke test table.")
            trino_count, trino_total = row
            logger.info(
                "Trino verified table iceberg.bronze.smoke_test_transactions: "
                "count=%s, sum_amount_usd=%s",
                trino_count,
                trino_total,
            )

        if int(trino_count) != spark_count:
            raise AssertionError(
                f"Row count mismatch between Spark ({spark_count}) and Trino ({trino_count})"
            )

        spark.sql(f"DROP TABLE IF EXISTS {table_fqn}")
        logger.info("Smoke test passed and cleaned up %s", table_fqn)
    finally:
        spark.stop()


if __name__ == "__main__":
    run_smoke_test()
