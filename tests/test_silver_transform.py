"""Unit tests for IBM AML schema parsing and Silver layer PySpark transformations."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from spark_jobs.common.schemas import AML_RAW_CSV_SCHEMA, IBM_AML_RAW_HEADER
from spark_jobs.silver_transform import transform_and_validate_aml

BRONZE_TEST_SCHEMA = StructType(
    [
        StructField("raw_timestamp", StringType(), True),
        StructField("from_bank", StringType(), True),
        StructField("from_account", StringType(), True),
        StructField("to_bank", StringType(), True),
        StructField("to_account", StringType(), True),
        StructField("amount_received", DoubleType(), True),
        StructField("receiving_currency", StringType(), True),
        StructField("amount_paid", DoubleType(), True),
        StructField("payment_currency", StringType(), True),
        StructField("payment_format", StringType(), True),
        StructField("is_laundering", IntegerType(), True),
        StructField("_ingested_at", TimestampType(), True),
        StructField("_source_file", StringType(), True),
        StructField("_batch_id", StringType(), True),
    ]
)


def test_read_ibm_aml_csv_with_duplicate_account_columns(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Explicit StructType reads IBM AML CSV with two `Account` columns without ambiguity."""
    csv_file = tmp_path / "sample_aml.csv"
    header = ",".join(IBM_AML_RAW_HEADER)
    row = "2022/09/01 10:15,001,800000001,002,800000002,100.0,US Dollar,100.0,US Dollar,Wire,0"
    csv_file.write_text(f"{header}\n{row}\n", encoding="utf-8")

    df = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(AML_RAW_CSV_SCHEMA)
        .csv(str(csv_file))
    )
    records = df.collect()
    assert len(records) == 1
    assert records[0]["from_account"] == "800000001"
    assert records[0]["to_account"] == "800000002"
    assert records[0]["from_bank"] == "001"
    assert records[0]["to_bank"] == "002"


def test_fx_normalization_and_business_flags(
    spark: SparkSession,
    fx_rates_df: DataFrame,
) -> None:
    """Verify USD FX conversion and cross-bank / cross-currency / laundering flags."""
    ingested = datetime(2022, 9, 2, 0, 0, tzinfo=timezone.utc)
    rows = [
        (
            "2022/09/01 08:30",
            "001",
            "ACC_A",
            "002",
            "ACC_B",
            1000.0,
            "Euro",
            0.5,
            "Bitcoin",
            "Bitcoin",
            1,
            ingested,
            "file1.csv",
            "b1",
        ),
        (
            "2022/09/01 09:00",
            "001",
            "ACC_A",
            "001",
            "ACC_C",
            10000.0,
            "Yen",
            10000.0,
            "Yen",
            "ACH",
            0,
            ingested,
            "file1.csv",
            "b1",
        ),
    ]
    raw_df = spark.createDataFrame(rows, schema=BRONZE_TEST_SCHEMA)

    clean_df, quarantine_df = transform_and_validate_aml(raw_df, fx_rates_df)
    assert quarantine_df.count() == 0

    clean_rows = {r["to_account"]: r for r in clean_df.collect()}
    assert len(clean_rows) == 2

    btc_tx = clean_rows["ACC_B"]
    assert btc_tx["amount_paid_usd"] == 31000.0
    assert btc_tx["amount_received_usd"] == 1080.0
    assert btc_tx["is_cross_bank"] is True
    assert btc_tx["is_cross_currency"] is True
    assert btc_tx["is_laundering"] is True

    yen_tx = clean_rows["ACC_C"]
    assert yen_tx["amount_paid_usd"] == 67.0
    assert yen_tx["amount_received_usd"] == 67.0
    assert yen_tx["is_cross_bank"] is False
    assert yen_tx["is_cross_currency"] is False
    assert yen_tx["is_laundering"] is False


def test_quarantine_routing_all_dq_rules(
    spark: SparkSession,
    fx_rates_df: DataFrame,
) -> None:
    """Every DQ rule violation is routed to quarantine with explicit rejection_reason."""
    ingested = datetime(2022, 9, 2, 0, 0, tzinfo=timezone.utc)
    rows = [
        # 1. Valid record
        (
            "2022/09/01 12:00",
            "001",
            "ACC_1",
            "002",
            "ACC_2",
            500.0,
            "US Dollar",
            500.0,
            "US Dollar",
            "Wire",
            0,
            ingested,
            "f.csv",
            "b1",
        ),
        # 2. Invalid timestamp
        (
            "NOT_A_DATE",
            "001",
            "ACC_1",
            "002",
            "ACC_2",
            500.0,
            "US Dollar",
            500.0,
            "US Dollar",
            "Wire",
            0,
            ingested,
            "f.csv",
            "b1",
        ),
        # 3. Negative amount_paid & zero amount_received
        (
            "2022/09/01 12:01",
            "001",
            "ACC_1",
            "002",
            "ACC_2",
            0.0,
            "US Dollar",
            -10.0,
            "US Dollar",
            "Wire",
            0,
            ingested,
            "f.csv",
            "b1",
        ),
        # 4. Missing from_account and to_account
        (
            "2022/09/01 12:02",
            "001",
            "",
            "002",
            None,
            100.0,
            "US Dollar",
            100.0,
            "US Dollar",
            "Wire",
            0,
            ingested,
            "f.csv",
            "b1",
        ),
        # 5. Unknown currencies & invalid payment format
        (
            "2022/09/01 12:03",
            "001",
            "ACC_1",
            "002",
            "ACC_2",
            100.0,
            "Monopoly Dollar",
            100.0,
            "UNKNOWN_CCY",
            "Pigeon Post",
            0,
            ingested,
            "f.csv",
            "b1",
        ),
    ]
    raw_df = spark.createDataFrame(rows, schema=BRONZE_TEST_SCHEMA)

    clean_df, quarantine_df = transform_and_validate_aml(raw_df, fx_rates_df)
    assert clean_df.count() == 1
    assert quarantine_df.count() == 4

    reasons = [
        r["rejection_reason"]
        for r in quarantine_df.select("rejection_reason").orderBy("raw_timestamp").collect()
    ]
    all_reasons = " | ".join(reasons)
    for expected in (
        "INVALID_TIMESTAMP",
        "NON_POSITIVE_AMOUNT_PAID",
        "NON_POSITIVE_AMOUNT_RECEIVED",
        "MISSING_FROM_ACCOUNT",
        "MISSING_TO_ACCOUNT",
        "INVALID_PAYMENT_CURRENCY",
        "INVALID_RECEIVING_CURRENCY",
        "INVALID_PAYMENT_FORMAT",
    ):
        assert expected in all_reasons


def test_deduplication_keeps_latest_ingested_record(
    spark: SparkSession,
    fx_rates_df: DataFrame,
) -> None:
    """Duplicate natural keys collapse to one row keeping the latest _ingested_at."""
    earlier = datetime(2022, 9, 2, 1, 0, tzinfo=timezone.utc)
    later = datetime(2022, 9, 2, 2, 0, tzinfo=timezone.utc)
    rows = [
        (
            "2022/09/01 14:00",
            "001",
            "ACC_DUP_1",
            "002",
            "ACC_DUP_2",
            250.0,
            "US Dollar",
            250.0,
            "US Dollar",
            "Wire",
            0,
            earlier,
            "old.csv",
            "batch_old",
        ),
        (
            "2022/09/01 14:00",
            "001",
            "ACC_DUP_1",
            "002",
            "ACC_DUP_2",
            250.0,
            "US Dollar",
            250.0,
            "US Dollar",
            "Wire",
            1,
            later,
            "new.csv",
            "batch_new",
        ),
    ]
    raw_df = spark.createDataFrame(rows, schema=BRONZE_TEST_SCHEMA)

    clean_df, quarantine_df = transform_and_validate_aml(raw_df, fx_rates_df)
    assert quarantine_df.count() == 0
    assert clean_df.count() == 1

    kept = clean_df.select("is_laundering", "_batch_id", F.length("transaction_id").alias("len"))
    row = kept.collect()[0]
    assert row["_batch_id"] == "batch_new"
    assert row["is_laundering"] is True
    assert row["len"] == 64
