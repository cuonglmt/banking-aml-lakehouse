"""Gold Layer Aggregation: Banking AML cashflow, high-risk accounts, and channel risk marts."""

from __future__ import annotations

import logging
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import configure_logging, create_spark_session

logger = logging.getLogger(__name__)


def build_daily_bank_cashflow(clean_df: DataFrame) -> DataFrame:
    """Aggregate daily bank inflow, outflow, net flow, cross-bank volume, and AML rate."""
    outflow_legs = clean_df.select(
        F.to_date(F.col("transaction_ts")).alias("transaction_date"),
        F.col("from_bank").alias("bank_id"),
        F.col("payment_currency").alias("currency"),
        F.lit(0.0).alias("inflow_usd"),
        F.col("amount_paid_usd").alias("outflow_usd"),
        F.col("is_cross_bank"),
        F.col("is_laundering"),
    )

    inflow_legs = clean_df.select(
        F.to_date(F.col("transaction_ts")).alias("transaction_date"),
        F.col("to_bank").alias("bank_id"),
        F.col("receiving_currency").alias("currency"),
        F.col("amount_received_usd").alias("inflow_usd"),
        F.lit(0.0).alias("outflow_usd"),
        F.col("is_cross_bank"),
        F.col("is_laundering"),
    )

    combined = outflow_legs.unionByName(inflow_legs)

    return (
        combined.groupBy("transaction_date", "bank_id", "currency")
        .agg(
            F.round(F.sum("inflow_usd"), 2).alias("total_inflow_usd"),
            F.round(F.sum("outflow_usd"), 2).alias("total_outflow_usd"),
            F.round(F.sum("inflow_usd") - F.sum("outflow_usd"), 2).alias("net_flow_usd"),
            F.count(F.lit(1)).alias("total_tx_count"),
            F.sum(F.when(F.col("is_cross_bank"), F.lit(1)).otherwise(F.lit(0))).alias(
                "cross_bank_tx_count"
            ),
            F.sum(F.when(F.col("is_laundering"), F.lit(1)).otherwise(F.lit(0))).alias(
                "aml_tx_count"
            ),
        )
        .withColumn(
            "aml_rate_pct",
            F.round(
                F.when(
                    F.col("total_tx_count") > F.lit(0),
                    (F.col("aml_tx_count") * F.lit(100.0)) / F.col("total_tx_count"),
                ).otherwise(F.lit(0.0)),
                4,
            ),
        )
        .select(
            "transaction_date",
            "bank_id",
            "currency",
            "total_inflow_usd",
            "total_outflow_usd",
            "net_flow_usd",
            "total_tx_count",
            "cross_bank_tx_count",
            "aml_tx_count",
            "aml_rate_pct",
        )
    )


def build_high_risk_accounts(clean_df: DataFrame) -> DataFrame:
    """Build per-account AML risk profiles with fan-out indicators and risk tiering."""
    outgoing = clean_df.groupBy(
        F.col("from_bank").alias("bank_id"),
        F.col("from_account").alias("account_id"),
    ).agg(
        F.count(F.lit(1)).alias("outgoing_tx_count"),
        F.round(F.sum("amount_paid_usd"), 2).alias("total_outflow_usd"),
        F.countDistinct("to_account").alias("unique_recipients"),
        F.sum(F.when(F.col("is_cross_currency"), F.lit(1)).otherwise(F.lit(0))).alias(
            "out_cross_currency_count"
        ),
        F.sum(F.when(F.col("is_laundering"), F.lit(1)).otherwise(F.lit(0))).alias(
            "out_confirmed_aml_count"
        ),
    )

    incoming = clean_df.groupBy(
        F.col("to_bank").alias("bank_id"),
        F.col("to_account").alias("account_id"),
    ).agg(
        F.count(F.lit(1)).alias("incoming_tx_count"),
        F.round(F.sum("amount_received_usd"), 2).alias("total_inflow_usd"),
        F.sum(F.when(F.col("is_cross_currency"), F.lit(1)).otherwise(F.lit(0))).alias(
            "in_cross_currency_count"
        ),
        F.sum(F.when(F.col("is_laundering"), F.lit(1)).otherwise(F.lit(0))).alias(
            "in_confirmed_aml_count"
        ),
    )

    joined = (
        outgoing.join(incoming, on=["bank_id", "account_id"], how="full_outer")
        .withColumn("outgoing_tx_count", F.coalesce(F.col("outgoing_tx_count"), F.lit(0)))
        .withColumn("incoming_tx_count", F.coalesce(F.col("incoming_tx_count"), F.lit(0)))
        .withColumn("total_tx_count", F.col("outgoing_tx_count") + F.col("incoming_tx_count"))
        .withColumn("total_outflow_usd", F.coalesce(F.col("total_outflow_usd"), F.lit(0.0)))
        .withColumn("total_inflow_usd", F.coalesce(F.col("total_inflow_usd"), F.lit(0.0)))
        .withColumn(
            "total_volume_usd",
            F.round(F.col("total_outflow_usd") + F.col("total_inflow_usd"), 2),
        )
        .withColumn("unique_recipients", F.coalesce(F.col("unique_recipients"), F.lit(0)))
        .withColumn(
            "cross_currency_tx_count",
            F.coalesce(F.col("out_cross_currency_count"), F.lit(0))
            + F.coalesce(F.col("in_cross_currency_count"), F.lit(0)),
        )
        .withColumn(
            "confirmed_aml_count",
            F.coalesce(F.col("out_confirmed_aml_count"), F.lit(0))
            + F.coalesce(F.col("in_confirmed_aml_count"), F.lit(0)),
        )
    )

    risk_tier_expr = (
        F.when(
            (F.col("confirmed_aml_count") >= F.lit(3))
            | (
                (F.col("confirmed_aml_count") >= F.lit(1))
                & (F.col("total_outflow_usd") >= F.lit(100000.0))
            ),
            F.lit("CRITICAL"),
        )
        .when(
            (F.col("confirmed_aml_count") >= F.lit(1))
            | (
                (F.col("unique_recipients") >= F.lit(10))
                & (F.col("total_outflow_usd") >= F.lit(50000.0))
            ),
            F.lit("HIGH"),
        )
        .when(
            (F.col("unique_recipients") >= F.lit(5))
            | (F.col("cross_currency_tx_count") >= F.lit(5))
            | (F.col("total_volume_usd") >= F.lit(100000.0)),
            F.lit("MEDIUM"),
        )
        .otherwise(F.lit("LOW"))
    )

    return joined.withColumn("risk_tier", risk_tier_expr).select(
        "bank_id",
        "account_id",
        "outgoing_tx_count",
        "incoming_tx_count",
        "total_tx_count",
        "total_outflow_usd",
        "total_inflow_usd",
        "total_volume_usd",
        "unique_recipients",
        "cross_currency_tx_count",
        "confirmed_aml_count",
        "risk_tier",
    )


def build_payment_channel_risk(clean_df: DataFrame) -> DataFrame:
    """Compute volume, average ticket size, and AML rate per payment channel."""
    return (
        clean_df.groupBy("payment_format")
        .agg(
            F.count(F.lit(1)).alias("total_tx_count"),
            F.round(F.sum("amount_paid_usd"), 2).alias("total_volume_usd"),
            F.round(F.avg("amount_paid_usd"), 2).alias("avg_tx_usd"),
            F.sum(F.when(F.col("is_cross_bank"), F.lit(1)).otherwise(F.lit(0))).alias(
                "cross_bank_tx_count"
            ),
            F.sum(F.when(F.col("is_cross_currency"), F.lit(1)).otherwise(F.lit(0))).alias(
                "cross_currency_tx_count"
            ),
            F.sum(F.when(F.col("is_laundering"), F.lit(1)).otherwise(F.lit(0))).alias(
                "aml_tx_count"
            ),
        )
        .withColumn(
            "aml_rate_pct",
            F.round(
                F.when(
                    F.col("total_tx_count") > F.lit(0),
                    (F.col("aml_tx_count") * F.lit(100.0)) / F.col("total_tx_count"),
                ).otherwise(F.lit(0.0)),
                4,
            ),
        )
        .select(
            "payment_format",
            "total_tx_count",
            "total_volume_usd",
            "avg_tx_usd",
            "cross_bank_tx_count",
            "cross_currency_tx_count",
            "aml_tx_count",
            "aml_rate_pct",
        )
    )


def run_gold_aggregate(spark: SparkSession, catalog: str) -> dict[str, int]:
    """Compute and write all Gold layer analytical marts."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.gold")
    clean_df = spark.table(f"{catalog}.silver.aml_transactions_clean")

    marts: dict[str, DataFrame] = {
        f"{catalog}.gold.gold_daily_bank_cashflow": build_daily_bank_cashflow(clean_df),
        f"{catalog}.gold.gold_high_risk_accounts": build_high_risk_accounts(clean_df),
        f"{catalog}.gold.gold_payment_channel_risk": build_payment_channel_risk(clean_df),
    }

    counts: dict[str, int] = {}
    for table_name, df in marts.items():
        (
            df.writeTo(table_name)
            .using("iceberg")
            .tableProperty("write.parquet.compression-codec", "zstd")
            .createOrReplace()
        )
        row_count = spark.table(table_name).count()
        counts[table_name] = row_count
        logger.info("Wrote %d rows to %s", row_count, table_name)

    return counts


def main() -> None:
    """Entrypoint for Gold aggregation job."""
    configure_logging()
    catalog = os.getenv("ICEBERG_CATALOG_NAME", "lakehouse")

    spark = create_spark_session("aml-gold-aggregate")
    try:
        run_gold_aggregate(spark=spark, catalog=catalog)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
