"""Silver Layer: DQ validation, Quarantine routing, USD FX normalization, and deduplication."""

from __future__ import annotations

import logging
import os

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark_jobs.common.schemas import VALID_PAYMENT_FORMATS
from spark_jobs.common.spark_session import configure_logging, create_spark_session

logger = logging.getLogger(__name__)


def transform_and_validate_aml(
    raw_df: DataFrame,
    fx_df: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Clean, validate, enrich, and deduplicate Bronze AML rows (pure DataFrame transformation).

    Returns:
        (clean_df, quarantine_df) where:
        - clean_df satisfies 100% of DQ rules, has USD amounts, business flags, and is deduplicated
          by deterministic SHA-256 `transaction_id` keeping the latest `_ingested_at`.
        - quarantine_df contains every record violating >= 1 DQ rule with a non-empty
          `rejection_reason` column.
    """
    fx_pay = F.broadcast(
        fx_df.select(
            F.col("currency_name").alias("_fx_pay_ccy"),
            F.col("rate_to_usd").alias("_pay_rate_to_usd"),
        )
    )
    fx_recv = F.broadcast(
        fx_df.select(
            F.col("currency_name").alias("_fx_recv_ccy"),
            F.col("rate_to_usd").alias("_recv_rate_to_usd"),
        )
    )

    enriched = (
        raw_df.withColumn(
            "transaction_ts",
            F.to_timestamp(F.col("raw_timestamp"), "yyyy/MM/dd HH:mm"),
        )
        .withColumn("from_bank", F.trim(F.col("from_bank")))
        .withColumn("from_account", F.trim(F.col("from_account")))
        .withColumn("to_bank", F.trim(F.col("to_bank")))
        .withColumn("to_account", F.trim(F.col("to_account")))
        .withColumn("payment_currency", F.trim(F.col("payment_currency")))
        .withColumn("receiving_currency", F.trim(F.col("receiving_currency")))
        .withColumn("payment_format", F.trim(F.col("payment_format")))
        .join(fx_pay, F.col("payment_currency") == F.col("_fx_pay_ccy"), how="left")
        .join(fx_recv, F.col("receiving_currency") == F.col("_fx_recv_ccy"), how="left")
    )

    dq_checks = F.array(
        F.when(F.col("transaction_ts").isNull(), F.lit("INVALID_TIMESTAMP")),
        F.when(
            F.col("amount_paid").isNull() | (F.col("amount_paid") <= F.lit(0.0)),
            F.lit("NON_POSITIVE_AMOUNT_PAID"),
        ),
        F.when(
            F.col("amount_received").isNull() | (F.col("amount_received") <= F.lit(0.0)),
            F.lit("NON_POSITIVE_AMOUNT_RECEIVED"),
        ),
        F.when(
            F.col("from_account").isNull() | (F.col("from_account") == F.lit("")),
            F.lit("MISSING_FROM_ACCOUNT"),
        ),
        F.when(
            F.col("to_account").isNull() | (F.col("to_account") == F.lit("")),
            F.lit("MISSING_TO_ACCOUNT"),
        ),
        F.when(F.col("_pay_rate_to_usd").isNull(), F.lit("INVALID_PAYMENT_CURRENCY")),
        F.when(F.col("_recv_rate_to_usd").isNull(), F.lit("INVALID_RECEIVING_CURRENCY")),
        F.when(
            F.col("payment_format").isNull()
            | (~F.col("payment_format").isin(*VALID_PAYMENT_FORMATS)),
            F.lit("INVALID_PAYMENT_FORMAT"),
        ),
    )

    evaluated = enriched.withColumn(
        "rejection_reason",
        F.concat_ws("; ", F.array_compact(dq_checks)),
    )

    quarantine_df = (
        evaluated.filter(F.col("rejection_reason") != F.lit(""))
        .select(
            "raw_timestamp",
            "from_bank",
            "from_account",
            "to_bank",
            "to_account",
            "amount_received",
            "receiving_currency",
            "amount_paid",
            "payment_currency",
            "payment_format",
            "is_laundering",
            "rejection_reason",
            "_ingested_at",
            "_source_file",
            "_batch_id",
        )
        .withColumn("_quarantined_at", F.current_timestamp())
    )

    valid_df = evaluated.filter(F.col("rejection_reason") == F.lit(""))

    tx_id_expr = F.sha2(
        F.concat_ws(
            "|",
            F.date_format(F.col("transaction_ts"), "yyyy-MM-dd HH:mm:ss"),
            F.coalesce(F.col("from_bank"), F.lit("")),
            F.col("from_account"),
            F.coalesce(F.col("to_bank"), F.lit("")),
            F.col("to_account"),
            F.format_number(F.col("amount_paid"), 4),
            F.col("payment_currency"),
            F.col("payment_format"),
        ),
        256,
    )

    dedup_window = Window.partitionBy("transaction_id").orderBy(
        F.col("_ingested_at").desc_nulls_last(),
        F.col("_source_file").desc_nulls_last(),
    )

    clean_df = (
        valid_df.withColumn("transaction_id", tx_id_expr)
        .withColumn(
            "amount_paid_usd",
            F.round(F.col("amount_paid") * F.col("_pay_rate_to_usd"), 2),
        )
        .withColumn(
            "amount_received_usd",
            F.round(F.col("amount_received") * F.col("_recv_rate_to_usd"), 2),
        )
        .withColumn("is_cross_bank", F.col("from_bank") != F.col("to_bank"))
        .withColumn("is_cross_currency", F.col("payment_currency") != F.col("receiving_currency"))
        .withColumn("is_laundering", F.coalesce(F.col("is_laundering"), F.lit(0)) == F.lit(1))
        .withColumn("_row_num", F.row_number().over(dedup_window))
        .filter(F.col("_row_num") == F.lit(1))
        .select(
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
            "_ingested_at",
            "_source_file",
            "_batch_id",
        )
    )

    return clean_df, quarantine_df


def run_silver_transform(spark: SparkSession, catalog: str) -> tuple[int, int]:
    """Execute Silver layer transformation and persist clean & quarantine Iceberg tables."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.silver")

    bronze_aml_df = spark.table(f"{catalog}.bronze.aml_transactions_raw")
    bronze_fx_df = spark.table(f"{catalog}.bronze.fx_rates_raw")

    clean_df, quarantine_df = transform_and_validate_aml(bronze_aml_df, bronze_fx_df)

    clean_table = f"{catalog}.silver.aml_transactions_clean"
    quarantine_table = f"{catalog}.silver.aml_transactions_quarantine"

    (
        clean_df.writeTo(clean_table)
        .using("iceberg")
        .tableProperty("write.parquet.compression-codec", "zstd")
        .partitionedBy(F.days("transaction_ts"))
        .createOrReplace()
    )
    clean_count = spark.table(clean_table).count()
    logger.info("Wrote %d clean deduplicated rows to %s", clean_count, clean_table)

    (
        quarantine_df.writeTo(quarantine_table)
        .using("iceberg")
        .tableProperty("write.parquet.compression-codec", "zstd")
        .createOrReplace()
    )
    quarantine_count = spark.table(quarantine_table).count()
    logger.info("Wrote %d quarantined rows to %s", quarantine_count, quarantine_table)

    return clean_count, quarantine_count


def main() -> None:
    """Entrypoint for Silver transformation job."""
    configure_logging()
    catalog = os.getenv("ICEBERG_CATALOG_NAME", "lakehouse")

    spark = create_spark_session("aml-silver-transform")
    try:
        run_silver_transform(spark=spark, catalog=catalog)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
