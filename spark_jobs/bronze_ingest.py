"""Bronze Layer Ingestion: raw IBM AML transactions and FX reference rates into Iceberg."""

from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.schemas import AML_RAW_CSV_SCHEMA, FX_RATES_SCHEMA
from spark_jobs.common.spark_session import configure_logging, create_spark_session

logger = logging.getLogger(__name__)


def add_bronze_metadata(raw_df: DataFrame, batch_id: str) -> DataFrame:
    """Attach technical ingestion metadata and parsed_ts for Iceberg hidden partitioning."""
    return (
        raw_df.withColumn("parsed_ts", F.to_timestamp(F.col("raw_timestamp"), "yyyy/MM/dd HH:mm"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_batch_id", F.lit(batch_id))
    )


def ingest_bronze(
    spark: SparkSession,
    raw_bucket: str,
    catalog: str,
    batch_id: str,
) -> tuple[int, int]:
    """Read raw AML CSVs and FX reference rates from MinIO and write Bronze Iceberg tables."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.bronze")

    aml_source_path = f"s3a://{raw_bucket}/aml/*.csv"
    fx_source_path = f"s3a://{raw_bucket}/reference/fx_rates_usd.csv"

    logger.info("Reading raw AML CSVs from %s with explicit schema", aml_source_path)
    raw_aml_df = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(AML_RAW_CSV_SCHEMA)
        .csv(aml_source_path)
    )
    bronze_aml_df = add_bronze_metadata(raw_aml_df, batch_id=batch_id)

    aml_table = f"{catalog}.bronze.aml_transactions_raw"
    (
        bronze_aml_df.writeTo(aml_table)
        .using("iceberg")
        .tableProperty("write.parquet.compression-codec", "zstd")
        .partitionedBy(F.days("parsed_ts"))
        .createOrReplace()
    )
    aml_count = spark.table(aml_table).count()
    logger.info("Wrote %d raw AML rows to %s", aml_count, aml_table)

    logger.info("Reading FX reference rates from %s", fx_source_path)
    fx_df = (
        spark.read.option("header", "true")
        .schema(FX_RATES_SCHEMA)
        .csv(fx_source_path)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_batch_id", F.lit(batch_id))
    )

    fx_table = f"{catalog}.bronze.fx_rates_raw"
    (
        fx_df.writeTo(fx_table)
        .using("iceberg")
        .tableProperty("write.parquet.compression-codec", "zstd")
        .createOrReplace()
    )
    fx_count = spark.table(fx_table).count()
    logger.info("Wrote %d FX rate rows to %s", fx_count, fx_table)

    return aml_count, fx_count


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(description="Ingest raw AML and FX data into Bronze layer.")
    parser.add_argument(
        "--batch-id",
        type=str,
        default=datetime.now(timezone.utc).strftime("batch_%Y%m%dT%H%M%SZ"),
        help="Batch identifier recorded in _batch_id metadata column.",
    )
    return parser.parse_args()


def main() -> None:
    """Entrypoint for Bronze ingestion job."""
    configure_logging()
    args = parse_args()
    raw_bucket = os.getenv("RAW_DATA_BUCKET", "raw-data")
    catalog = os.getenv("ICEBERG_CATALOG_NAME", "lakehouse")

    spark = create_spark_session("aml-bronze-ingest")
    try:
        ingest_bronze(spark=spark, raw_bucket=raw_bucket, catalog=catalog, batch_id=args.batch_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
