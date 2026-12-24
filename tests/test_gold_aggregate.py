"""Unit tests for Gold layer aggregations and synthetic data generator."""

from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from scripts.prepare_aml_data import generate_synthetic_aml_chunks
from spark_jobs.gold_aggregate import (
    build_daily_bank_cashflow,
    build_high_risk_accounts,
    build_payment_channel_risk,
)

SILVER_CLEAN_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), False),
        StructField("transaction_ts", TimestampType(), False),
        StructField("from_bank", StringType(), False),
        StructField("from_account", StringType(), False),
        StructField("to_bank", StringType(), False),
        StructField("to_account", StringType(), False),
        StructField("amount_received", DoubleType(), False),
        StructField("receiving_currency", StringType(), False),
        StructField("amount_received_usd", DoubleType(), False),
        StructField("amount_paid", DoubleType(), False),
        StructField("payment_currency", StringType(), False),
        StructField("amount_paid_usd", DoubleType(), False),
        StructField("payment_format", StringType(), False),
        StructField("is_cross_bank", BooleanType(), False),
        StructField("is_cross_currency", BooleanType(), False),
        StructField("is_laundering", BooleanType(), False),
    ]
)


def test_gold_aggregations_cashflow_risk_tiers_and_channels(spark: SparkSession) -> None:
    """Verify Gold cashflow, high-risk account tiering, and channel risk metrics."""
    ts = datetime(2022, 9, 1, 10, 0, tzinfo=timezone.utc)
    rows = [
        # High-value AML Wire -> ACC_CRIT should be CRITICAL (aml >= 1 & outflow >= 100k)
        (
            "tx1",
            ts,
            "001",
            "ACC_CRIT",
            "002",
            "ACC_RECV_1",
            120000.0,
            "US Dollar",
            120000.0,
            120000.0,
            "US Dollar",
            120000.0,
            "Wire",
            True,
            False,
            True,
        ),
        # Clean ACH -> ACC_LOW should be LOW
        (
            "tx2",
            ts,
            "002",
            "ACC_LOW",
            "002",
            "ACC_RECV_2",
            500.0,
            "US Dollar",
            500.0,
            500.0,
            "US Dollar",
            500.0,
            "ACH",
            False,
            False,
            False,
        ),
    ]
    clean_df = spark.createDataFrame(rows, schema=SILVER_CLEAN_SCHEMA)

    cashflow = {r["bank_id"]: r for r in build_daily_bank_cashflow(clean_df).collect()}
    assert cashflow["001"]["total_outflow_usd"] == 120000.0
    assert cashflow["001"]["total_inflow_usd"] == 0.0
    assert cashflow["001"]["net_flow_usd"] == -120000.0
    assert cashflow["002"]["total_inflow_usd"] == 120500.0
    assert cashflow["002"]["total_outflow_usd"] == 500.0
    assert cashflow["002"]["net_flow_usd"] == 120000.0

    accounts = {r["account_id"]: r for r in build_high_risk_accounts(clean_df).collect()}
    assert accounts["ACC_CRIT"]["risk_tier"] == "CRITICAL"
    assert accounts["ACC_CRIT"]["confirmed_aml_count"] == 1
    assert accounts["ACC_CRIT"]["unique_recipients"] == 1
    assert accounts["ACC_LOW"]["risk_tier"] == "LOW"

    channels = {r["payment_format"]: r for r in build_payment_channel_risk(clean_df).collect()}
    assert channels["Wire"]["aml_rate_pct"] == 100.0
    assert channels["ACH"]["aml_rate_pct"] == 0.0


def test_generate_synthetic_aml_chunks_produces_valid_structure() -> None:
    """Synthetic generator outputs exact 11-column rows including malformed_ts chunk."""
    chunks = generate_synthetic_aml_chunks(total_rows=5000, seed=7, num_days=3)
    total = sum(len(rows) for rows in chunks.values())
    assert total == 5000
    assert "malformed_ts" in chunks
    assert len(chunks["malformed_ts"]) > 0
    for rows in chunks.values():
        assert all(len(r) == 11 for r in rows)
