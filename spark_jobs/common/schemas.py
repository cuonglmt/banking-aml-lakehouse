"""Explicit Spark StructType schemas for IBM Transactions for AML and reference data.

IBM AML CSV files contain two identically named columns (`Account`):
    Timestamp,From Bank,Account,To Bank,Account,Amount Received,Receiving Currency,
    Amount Paid,Payment Currency,Payment Format,Is Laundering

Supplying an explicit StructType with `header=true` maps columns positionally
to unambiguous names (`from_account`, `to_account`) and avoids Spark's
`AnalysisException: Reference 'Account' is ambiguous`.
"""

from __future__ import annotations

from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

IBM_AML_RAW_HEADER: tuple[str, ...] = (
    "Timestamp",
    "From Bank",
    "Account",
    "To Bank",
    "Account",
    "Amount Received",
    "Receiving Currency",
    "Amount Paid",
    "Payment Currency",
    "Payment Format",
    "Is Laundering",
)

VALID_PAYMENT_FORMATS: tuple[str, ...] = (
    "Wire",
    "ACH",
    "Cheque",
    "Credit Card",
    "Cash",
    "Bitcoin",
    "Reinvestment",
)

AML_RAW_CSV_SCHEMA = StructType(
    [
        StructField("raw_timestamp", StringType(), nullable=True),
        StructField("from_bank", StringType(), nullable=True),
        StructField("from_account", StringType(), nullable=True),
        StructField("to_bank", StringType(), nullable=True),
        StructField("to_account", StringType(), nullable=True),
        StructField("amount_received", DoubleType(), nullable=True),
        StructField("receiving_currency", StringType(), nullable=True),
        StructField("amount_paid", DoubleType(), nullable=True),
        StructField("payment_currency", StringType(), nullable=True),
        StructField("payment_format", StringType(), nullable=True),
        StructField("is_laundering", IntegerType(), nullable=True),
    ]
)

FX_RATES_SCHEMA = StructType(
    [
        StructField("currency_name", StringType(), nullable=False),
        StructField("currency_code", StringType(), nullable=False),
        StructField("rate_to_usd", DoubleType(), nullable=False),
        StructField("effective_date", DateType(), nullable=False),
    ]
)
